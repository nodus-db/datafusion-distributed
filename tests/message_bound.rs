#[cfg(all(feature = "integration", test))]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{DataFusionError, Result};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;
    use datafusion_distributed::{
        DefaultSessionBuilder, WorkerQueryContext, WorkerSessionBuilder, display_plan_ascii,
    };

    const ROWS: usize = 2000;
    const PAYLOAD_BYTES: usize = 4096;
    const QUERY: &str = "SELECT id, max(payload) AS p FROM wide GROUP BY id";
    // A bare scan of one file is a plan with no parent operator: dfd leaves it undistributed (the
    // RED run of 5780cefc8 printed `DataSourceExec` alone). The filter gives the scan stage a
    // parent, so the plan gets a network boundary (as `test_clickbench_19`), and it adds no
    // consumer of the worker's memory pool (a filter reserves nothing). It keeps every row.
    const SCAN: &str = "SELECT id, payload FROM wide WHERE id >= 0";

    /// Batches of ~4 MB cross the shuffle and the final coalesce under a 64 KiB message bound:
    /// they are split into slices that fit, and every row arrives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wide_batches_cross_the_boundary_in_messages_under_the_bound() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        bound_messages(&ctx, 64 * 1024)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx, QUERY).await;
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
        let result = run(&ctx, QUERY).await;
        std::fs::remove_file(file)?;
        let rows: usize = result?.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS);
        Ok(())
    }

    /// Workers whose DataFusion runtime has a memory pool of `limit` bytes (a fair-spill pool, as
    /// the engine builds): the pool `execute_task` reserves its exchange messages in.
    fn worker_with_pool(limit: usize) -> impl WorkerSessionBuilder + Clone + Send + Sync + 'static {
        move |ctx: WorkerQueryContext| async move {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_limit(limit, 1.0)
                .build_arc()?;
            Ok::<_, DataFusionError>(ctx.builder.with_runtime_env(runtime).build())
        }
    }

    /// The same wide rows, a bound of a quarter of a row, and workers whose pool is far smaller
    /// than one row: every row is above the bound and the pool cannot reserve it, so through the
    /// real `execute_task` (the task's own pool, the config's bound), the gRPC hop and the
    /// consumer, the query ends with the typed `ResourcesExhausted` of the producer's admission
    /// (its text, not another consumer's). A scan with no aggregate keeps every other consumer
    /// out of the pool.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_row_the_workers_pool_cannot_reserve_ends_the_query_typed() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, worker_with_pool(2 * 1024)).await;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx, SCAN).await;
        std::fs::remove_file(file)?;
        let err = result.expect_err("a row the pool cannot reserve must fail the query");
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {err:?}"
        );
        let text = err.find_root().to_string();
        assert!(
            text.contains("the memory pool cannot reserve it"),
            "the refusal is not the producer's admission: {text}"
        );
        Ok(())
    }

    /// The control of the cell above: the same query, bound and rows over workers whose pool is
    /// large. Every row is above the bound and every row arrives, so the refusal above is the
    /// pool's and not the bound's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_same_rows_arrive_when_the_workers_pool_can_reserve_them() -> Result<()> {
        let (ctx, _workers, _) =
            start_localhost_context(2, worker_with_pool(64 * 1024 * 1024)).await;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx, SCAN).await;
        std::fs::remove_file(file)?;
        let rows: usize = result?.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS);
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

    async fn register_wide(ctx: &SessionContext) -> Result<PathBuf> {
        let ids = Int64Array::from_iter_values(0..ROWS as i64);
        let payload = StringArray::from_iter_values((0..ROWS).map(|_| "x".repeat(PAYLOAD_BYTES)));
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as _),
            ("payload", Arc::new(payload) as _),
        ])?;
        register_temp_parquet_table("wide", batch.schema(), vec![batch], ctx).await
    }

    async fn run(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        // A plan with no network boundary never crosses an exchange: the cells would pass (or
        // fail) without testing the message bound at all.
        let text = display_plan_ascii(plan.as_ref(), false);
        assert!(
            text.contains("Network"),
            "no network boundary in the plan:\n{text}"
        );
        collect(plan, ctx.task_ctx()).await
    }
}
