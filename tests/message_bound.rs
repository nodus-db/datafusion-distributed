#[cfg(all(feature = "integration", test))]
mod tests {
    use std::fmt;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{DataFusionError, Result};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::memory_pool::{
        GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
        UnboundedMemoryPool,
    };
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::{ParquetReadOptions, SessionContext};
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;
    use datafusion_distributed::{
        DefaultSessionBuilder, DistributedConfig, WorkerQueryContext, WorkerSessionBuilder,
        display_plan_ascii,
    };
    use parquet::arrow::ArrowWriter;
    use uuid::Uuid;

    const ROWS: usize = 2000;
    const FILES: usize = 4;
    const PAYLOAD_BYTES: usize = 4096;
    const QUERY: &str = "SELECT id, max(payload) AS p FROM wide GROUP BY id";
    // The scan cells read FILES files, so the scan stage has two tasks. A stage of ONE task is
    // routed to the coordinator's own worker (`single_task_coordinator_routing`) and read through
    // the in-process client (`protocol/in_process/worker_client.rs`): its batches never reach
    // `execute_task`, so no message is split, bounded or reserved. A `Network` node in the plan
    // does not mean data crossed it (the RED run of 8c622ac6b passed a single-file scan on the old
    // product for that reason). The filter gives the scan a parent operator, and reserves nothing.
    const SCAN: &str = "SELECT id, payload FROM wide WHERE id >= 0";

    /// Batches of ~4 MB cross the shuffle and the final coalesce under a 64 KiB message bound:
    /// they are split into slices that fit, and every row arrives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wide_batches_cross_the_boundary_in_messages_under_the_bound() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        bound_messages(&ctx, 64 * 1024)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx, QUERY).await?.outcome;
        std::fs::remove_file(file)?;
        let rows: usize = result?.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS);
        Ok(())
    }

    /// A row wider than the bound cannot be split, but it is not refused: it is sent alone when
    /// the worker's pool can reserve it (here the pool is unbounded), and every row arrives. The
    /// refusal for a row the pool cannot reserve is the next cell.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_row_wider_than_the_bound_is_sent_alone_when_the_pool_can_reserve_it() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx, QUERY).await?.outcome;
        std::fs::remove_file(file)?;
        let rows: usize = result?.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS);
        Ok(())
    }

    /// What a pool saw of one exchange consumer (a name prefix): how many reservations it asked
    /// and the largest, granted or refused. On a worker the producer is `spawn_select_all`'s
    /// `NetworkBoundary`: its reservations exist only for a message that went through the gRPC
    /// `execute_task`, so they show the output crossed, and their partition shows the bound in
    /// force on the stage (a 0 bound sends whole batches, a bound splits them). On the
    /// coordinator the consumer is the receiving `WorkerConnection*`.
    #[derive(Debug, Default)]
    struct Seen {
        reservations: AtomicUsize,
        largest: AtomicUsize,
    }

    /// A pool that records into [`Seen`] what the consumers named `prefix*` ask of it.
    #[derive(Debug)]
    struct Ledger {
        inner: Arc<dyn MemoryPool>,
        seen: Arc<Seen>,
        prefix: &'static str,
    }

    impl Ledger {
        fn note(&self, reservation: &MemoryReservation, bytes: usize) {
            if reservation.consumer().name().starts_with(self.prefix) {
                self.seen.reservations.fetch_add(1, Ordering::Relaxed);
                self.seen.largest.fetch_max(bytes, Ordering::Relaxed);
            }
        }
    }

    impl fmt::Display for Ledger {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "Ledger({})", self.inner)
        }
    }

    impl MemoryPool for Ledger {
        fn name(&self) -> &str {
            "ledger"
        }
        fn register(&self, consumer: &MemoryConsumer) {
            self.inner.register(consumer);
        }
        fn unregister(&self, consumer: &MemoryConsumer) {
            self.inner.unregister(consumer);
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.note(reservation, additional);
            self.inner.grow(reservation, additional);
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink);
        }
        fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
            self.note(reservation, additional);
            self.inner.try_grow(reservation, additional)
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
        fn memory_limit(&self) -> MemoryLimit {
            self.inner.memory_limit()
        }
    }

    /// Workers whose DataFusion runtime has a memory pool of `limit` bytes (a fair-spill pool, as
    /// the engine builds), wrapped in a [`Ledger`] on the exchange's producer that records into
    /// `seen`: the pool `execute_task` reserves its exchange messages in.
    fn worker_with_pool(
        limit: usize,
        seen: Arc<Seen>,
    ) -> impl WorkerSessionBuilder + Clone + Send + Sync + 'static {
        move |ctx: WorkerQueryContext| {
            let seen = Arc::clone(&seen);
            async move {
                let base = RuntimeEnvBuilder::new()
                    .with_memory_limit(limit, 1.0)
                    .build_arc()?;
                let pool = Arc::new(Ledger {
                    inner: Arc::clone(&base.memory_pool),
                    seen,
                    prefix: "NetworkBoundary",
                });
                let runtime = RuntimeEnvBuilder::new()
                    .with_memory_pool(pool)
                    .build_arc()?;
                Ok::<_, DataFusionError>(ctx.builder.with_runtime_env(runtime).build())
            }
        }
    }

    /// The coordinator's context over a runtime whose pool is `inner` (`limit` bytes, or
    /// unbounded for 0) wrapped in a [`Ledger`] on the receiving `WorkerConnection*` consumers:
    /// the pool the consumer side of an exchange reserves in.
    fn with_coordinator_pool(
        ctx: &SessionContext,
        limit: usize,
        seen: Arc<Seen>,
    ) -> Result<SessionContext> {
        let inner: Arc<dyn MemoryPool> = if limit == 0 {
            Arc::new(UnboundedMemoryPool::default())
        } else {
            Arc::new(GreedyMemoryPool::new(limit))
        };
        let pool = Arc::new(Ledger {
            inner,
            seen,
            prefix: "WorkerConnection",
        });
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool)
            .build_arc()?;
        let state = SessionStateBuilder::new_from_existing(ctx.state())
            .with_runtime_env(runtime)
            .build();
        Ok(SessionContext::from(state))
    }

    /// The exchange carried an oversized row: the bound the plan reads is the one the cell set,
    /// the output went through `execute_task` (the producer reserved messages), and a message
    /// above the bound was reserved (or refused) at a worker's pool. A plan with a network
    /// boundary says nothing about that by itself.
    fn assert_crossed(ctx: &SessionContext, workers: &Seen, plan: &str) -> Result<()> {
        let state = ctx.state();
        let bound =
            DistributedConfig::from_config_options(state.config_options())?.max_message_bytes;
        assert_eq!(bound, PAYLOAD_BYTES / 4, "the planned message bound");
        let messages = workers.reservations.load(Ordering::Relaxed);
        let largest = workers.largest.load(Ordering::Relaxed);
        assert!(
            messages > 0,
            "the producer reserved no message at a worker's pool: the output did not go through \
             execute_task; plan:\n{plan}"
        );
        assert!(
            largest > bound,
            "no exchange message above the {bound} byte bound reached a worker's pool \
             ({messages} messages, largest {largest}); plan:\n{plan}"
        );
        Ok(())
    }

    /// The same wide rows, a bound of a quarter of a row, and workers whose pool is far smaller
    /// than one row: every row is above the bound and the pool cannot reserve it, so through the
    /// real `execute_task` (the task's own pool, the config's bound), the gRPC hop and the
    /// consumer, the query ends with the typed `ResourcesExhausted` of the producer's admission
    /// (its text, not another consumer's). A scan with no aggregate keeps every other consumer
    /// out of the pool.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_row_the_workers_pool_cannot_reserve_ends_the_query_typed() -> Result<()> {
        let workers = Arc::new(Seen::default());
        let (ctx, _workers, _) =
            start_localhost_context(2, worker_with_pool(2 * 1024, Arc::clone(&workers))).await;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let dir = register_wide_files(&ctx, noise).await?;
        let Ran { plan, outcome } = run(&ctx, SCAN).await?;
        std::fs::remove_dir_all(dir)?;
        assert!(
            outcome.is_err(),
            "a row the pool cannot reserve must fail the query; plan:\n{plan}"
        );
        let err = outcome.expect_err("checked above");
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {err:?}"
        );
        let text = err.find_root().to_string();
        assert!(
            text.contains("the memory pool cannot reserve it")
                && text.contains("an exchange message of"),
            "the refusal is not the producer's admission: {text}"
        );
        assert_crossed(&ctx, &workers, &plan)
    }

    /// The control of the cell above: the same query, bound and rows over workers whose pool is
    /// large. Every row is above the bound and every row arrives, so the refusal above is the
    /// pool's and not the bound's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_same_rows_arrive_when_the_workers_pool_can_reserve_them() -> Result<()> {
        let workers = Arc::new(Seen::default());
        let (ctx, _workers, _) =
            start_localhost_context(2, worker_with_pool(64 * 1024 * 1024, Arc::clone(&workers)))
                .await;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let dir = register_wide_files(&ctx, noise).await?;
        let Ran { plan, outcome } = run(&ctx, SCAN).await?;
        std::fs::remove_dir_all(dir)?;
        let batches = outcome.map_err(|err| err.context(format!("plan:\n{plan}")))?;
        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS, "plan:\n{plan}");
        // The bound is in force on the stage: the batches were split to single rows, each one
        // message of about one row, not a handful of whole batches.
        let messages = workers.reservations.load(Ordering::Relaxed);
        let largest = workers.largest.load(Ordering::Relaxed);
        assert!(
            messages >= ROWS / FILES && largest < 2 * PAYLOAD_BYTES,
            "the bound is not in force: {messages} messages, largest {largest}; plan:\n{plan}"
        );
        assert_crossed(&ctx, &workers, &plan)
    }

    /// The receiving side of the exchange accounts what it holds. A row of repeated bytes is
    /// 4 KiB decoded and a few dozen bytes on the wire (lz4), so the queue's reservation (the
    /// encoded size) is nowhere near the batch the consumer then holds: the decoded batch is
    /// reserved at the receiver too, in a consumer of the coordinator's pool whose reservation
    /// is at least the row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receiver_reserves_the_decoded_row() -> Result<()> {
        let workers = Arc::new(Seen::default());
        let receiver = Arc::new(Seen::default());
        let (ctx, _workers, _) =
            start_localhost_context(2, worker_with_pool(64 * 1024 * 1024, Arc::clone(&workers)))
                .await;
        let ctx = with_coordinator_pool(&ctx, 0, Arc::clone(&receiver))?;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let dir = register_wide_files(&ctx, flat).await?;
        let Ran { plan, outcome } = run(&ctx, SCAN).await?;
        std::fs::remove_dir_all(dir)?;
        let batches = outcome.map_err(|err| err.context(format!("plan:\n{plan}")))?;
        let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS, "plan:\n{plan}");
        let messages = workers.reservations.load(Ordering::Relaxed);
        assert!(
            messages > 0,
            "the output did not go through execute_task; plan:\n{plan}"
        );
        let held = receiver.largest.load(Ordering::Relaxed);
        assert!(
            held >= PAYLOAD_BYTES,
            "the receiver reserved at most {held} bytes for rows of {PAYLOAD_BYTES} bytes \
             decoded ({} receiver reservations); plan:\n{plan}",
            receiver.reservations.load(Ordering::Relaxed)
        );
        Ok(())
    }

    /// The same rows, a receiver whose pool is smaller than one decoded row: the queue's
    /// reservation (encoded, a few dozen bytes per row) is not what stops it, the decoded batch is,
    /// with the same typed `ResourcesExhausted` family as the producer's admission.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_decoded_row_the_receivers_pool_cannot_reserve_ends_the_query_typed() -> Result<()> {
        let workers = Arc::new(Seen::default());
        let receiver = Arc::new(Seen::default());
        let (ctx, _workers, _) =
            start_localhost_context(2, worker_with_pool(64 * 1024 * 1024, Arc::clone(&workers)))
                .await;
        let ctx = with_coordinator_pool(&ctx, 2 * 1024, Arc::clone(&receiver))?;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let dir = register_wide_files(&ctx, flat).await?;
        let Ran { plan, outcome } = run(&ctx, SCAN).await?;
        std::fs::remove_dir_all(dir)?;
        assert!(
            outcome.is_err(),
            "a decoded row the receiver's pool cannot reserve must fail the query; plan:\n{plan}"
        );
        let err = outcome.expect_err("checked above");
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {err:?}"
        );
        let text = err.find_root().to_string();
        assert!(
            text.contains("a decoded batch of")
                && text.contains("the memory pool cannot reserve it"),
            "the refusal is not the receiver's: {text}"
        );
        let messages = workers.reservations.load(Ordering::Relaxed);
        assert!(
            messages > 0,
            "the output did not go through execute_task; plan:\n{plan}"
        );
        Ok(())
    }

    fn bound_messages(ctx: &SessionContext, bytes: usize) -> Result<()> {
        let state = ctx.state_ref();
        let mut state = state.write();
        state
            .config_mut()
            .options_mut()
            .set("distributed.max_message_bytes", &bytes.to_string())
    }

    /// A payload of `PAYLOAD_BYTES` of pseudo-random alphanumerics: lz4 (the default wire
    /// compression) cannot shrink it under the bound, so the message that crosses the exchange
    /// is as wide as the row.
    fn noise(row: usize) -> String {
        let mut state = (row as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        (0..PAYLOAD_BYTES)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                char::from_digit((state % 36) as u32, 36).unwrap_or('0')
            })
            .collect()
    }

    /// A payload of `PAYLOAD_BYTES` of one repeated byte: a few dozen bytes on the wire (lz4).
    fn flat(_row: usize) -> String {
        "x".repeat(PAYLOAD_BYTES)
    }

    fn wide_batch(
        rows: std::ops::Range<usize>,
        payload: fn(usize) -> String,
    ) -> Result<RecordBatch> {
        let ids = Int64Array::from_iter_values(rows.clone().map(|row| row as i64));
        let payload = StringArray::from_iter_values(rows.map(payload));
        Ok(RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as _),
            ("payload", Arc::new(payload) as _),
        ])?)
    }

    /// One file of `ROWS` noise rows: the aggregate cells.
    async fn register_wide(ctx: &SessionContext) -> Result<PathBuf> {
        let batch = wide_batch(0..ROWS, noise)?;
        register_temp_parquet_table("wide", batch.schema(), vec![batch], ctx).await
    }

    /// `ROWS` rows over `FILES` parquet files of one directory: the scan has one partition per
    /// file and so more than one task, one of them on a remote worker.
    async fn register_wide_files(
        ctx: &SessionContext,
        payload: fn(usize) -> String,
    ) -> Result<PathBuf> {
        let dir = std::env::temp_dir().join(format!("message_bound_{}", Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        let per_file = ROWS / FILES;
        for file in 0..FILES {
            let batch = wide_batch(file * per_file..(file + 1) * per_file, payload)?;
            let out = std::fs::File::create(dir.join(format!("part{file}.parquet")))?;
            let mut writer = ArrowWriter::try_new(out, batch.schema(), None)?;
            writer.write(&batch)?;
            writer.close()?;
        }
        let path = format!("{}/", dir.display());
        ctx.register_parquet("wide", &path, ParquetReadOptions::default())
            .await?;
        Ok(dir)
    }

    /// The physical plan (kept for the failure messages) and the outcome of running it.
    struct Ran {
        plan: String,
        outcome: Result<Vec<RecordBatch>>,
    }

    async fn run(ctx: &SessionContext, sql: &str) -> Result<Ran> {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        // A plan with no network boundary never crosses an exchange: the cells would pass (or
        // fail) without testing the message bound at all. The boundary being in the plan is
        // necessary, not sufficient: the cells also measure the messages (`Seen`).
        let text = display_plan_ascii(plan.as_ref(), false);
        assert!(
            text.contains("Network"),
            "no network boundary in the plan:\n{text}"
        );
        let outcome = collect(plan, ctx.task_ctx()).await;
        Ok(Ran {
            plan: text,
            outcome,
        })
    }
}
