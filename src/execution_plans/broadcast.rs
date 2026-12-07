use crate::common::{OnceLockResult, require_one_child};
use crossbeam_queue::SegQueue;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, SpillFile, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet, SpillMetrics};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, SpillManager,
    internal_err,
};
use futures::{Stream, StreamExt};
use std::collections::VecDeque;
use std::fmt::Formatter;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use tokio_stream::wrappers::WatchStream;

/// [ExecutionPlan] that scales up partitions for network broadcasting.
///
/// This plan takes N input partitions and exposes N*M output partitions,
/// where M is the number of consumer tasks. Each virtual partition `i`
/// returns the cached result of input partition `i % N`.
///
/// This allows each consumer task to fetch a unique set of partition numbers,
/// the virtual partitions, while all receiving the same data via the actual partitions.
/// This structure maintains the invariant that each partition is executed exactly
/// once by the framework.
///
/// Broadcast is used in a 1 to many context, like this:
/// ```text
/// ┌────────────────────────┐      ┌────────────────────────┐                         ┌────────────────────────┐     ■
/// │  NetworkBroadcastExec  │      │  NetworkBroadcastExec  │           ...           │  NetworkBroadcastExec  │     │
/// │        (task 1)        │      │        (task 2)        │                         │        (task M)        │ Stage N+1
/// └┬─┬─────┬───┬───────────┘      └───────┬─┬─────┬────┬───┘                         └─────┬──────┬─────┬────┬┘     │
///  │0│     │N-1│                          │N│     │2N-1│                                   │(M-1)N│     │MN-1│      │
///  └▲┘ ... └▲──┘                          └▲┘ ... └──▲─┘                                   └───▲──┘ ... └──▲─┘      ■
///   │       │     Populates                │         │                                         │           │
///   │       └────Cache Index ───┐     Cache Hit   Cache Hit                    ┌──Cache Hit────┘           │
///   │                N-1        │      Index 0    Index N-1                    │                           │
///   └────Populates ─────┐       │          │         │                         │            ┌───Cache Hit──┘
///      Cache Index 0    │       │          │         │                         │            │
///                      ┌┴┐ ... ┌┴──┐      ┌┴┐ ... ┌──┴─┐        ...        ┌───┴──┐ ... ┌───┴┐                      ■
///                      │0│     │N-1│      │N│     │2N-1│                   │(M-1)N│     │MN-1│                      │
///                     ┌┴─┴─────┴───┴──────┴─┴─────┴────┴───────────────────┴──────┴─────┴────┴┐                     │
///                     │                             BroadcastExec                             │                     │
///                     │                     ┌───────────────────────────┐                     │                     │
///                     │                     │        Batch Cache        │                     │                  Stage N
///                     │                     │┌─────────┐     ┌─────────┐│                     │                     │
///                     │                     ││ index 0 │ ... │index N-1││                     │                     │
///                     │                     │└─────────┘     └─────────┘│                     │                     │
///                     │                     └───────────────────────────┘                     │                     │
///                     └───────────────────────────┬─┬──────────┬───┬──────────────────────────┘                     ■
///                                                 │0│          │N-1│
///                                                 └▲┘    ...   └─▲─┘
///                                                  │             │
///                                               ┌──┘             └──┐
///                                               │                   │                                               ■
///                                              ┌┴┐       ...     ┌──┴┐                                              │
///                                              │0│               │N-1│                                          Stage N-1
///                                             ┌┴─┴───────────────┴───┴┐                                             │
///                                             │Arc<dyn ExecutionPlan> │                                             │
///                                             └───────────────────────┘                                             ■
/// ```
///
/// Notice that the first consumer task, [NetworkBroadcastExec] task 1, triggers the execution of
/// the operator below the [BroadCastExec] and populates each cache index with the respective
/// partition. Subsequent consumer tasks, rather than executing the same partitions, read the
/// data from the cache for each partition.
///
/// # Memory
///
/// Every consumer reads every batch, so a batch stays in the queue until the slowest live
/// consumer has read it, and a late consumer replays from the first batch. The queue is bounded by
/// the task's memory pool: a batch is held in memory only while the pool grants its bytes (one
/// reservation per input partition, grown per batch and shrunk as the slowest consumer moves
/// past), and a batch the pool refuses is written to one spill file (`SpillManager`) that every
/// consumer reads back. Nothing is dropped or reordered; the consumers see the same batches as
/// without the bound. Only when the batch can be neither held nor spilled (the disk manager is
/// disabled, or the temp directory limit is reached) does every consumer end with
/// `ResourcesExhausted` after the batches already queued. The spill is counted in this operator's
/// `spill_count` / `spilled_bytes` / `spilled_rows` metrics.
#[derive(Debug)]
pub struct BroadcastExec {
    input: Arc<dyn ExecutionPlan>,
    consumer_task_count: usize,
    properties: Arc<PlanProperties>,
    queues: Vec<OnceLockResult<StreamAndTask>>,
    metrics: ExecutionPlanMetricsSet,
}

type StreamAndTask = (SegQueue<SendableRecordBatchStream>, Arc<SpawnedTask<()>>);

impl BroadcastExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, consumer_task_count: usize) -> Self {
        let input_partition_count = input.properties().partitioning.partition_count();
        let output_partition_count = input_partition_count * consumer_task_count;

        let properties = <PlanProperties as Clone>::clone(&input.properties().clone())
            .with_partitioning(Partitioning::UnknownPartitioning(output_partition_count));

        let queues = (0..input_partition_count)
            .map(|_| OnceLock::new())
            .collect();

        Self {
            input,
            consumer_task_count,
            properties: Arc::new(properties),
            queues,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn input_partition_count(&self) -> usize {
        self.input.properties().partitioning.partition_count()
    }

    pub fn consumer_task_count(&self) -> usize {
        self.consumer_task_count
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for BroadcastExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let input_partition_count = self.input_partition_count();
        write!(
            f,
            "BroadcastExec: input_partitions={}, consumer_tasks={}, output_partitions={}",
            input_partition_count,
            self.consumer_task_count,
            input_partition_count * self.consumer_task_count
        )
    }
}

impl ExecutionPlan for BroadcastExec {
    fn name(&self) -> &str {
        "BroadcastExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            require_one_child(children)?,
            self.consumer_task_count,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let real_partition = partition % self.input_partition_count();

        let input = Arc::clone(&self.input);

        let queue_or_err = self.queues[real_partition].get_or_init(|| {
            let pool = Arc::clone(context.memory_pool());
            // One reservation per input partition; `can_spill` because a refused batch goes to
            // disk instead of failing, which is what a fair-share pool needs to be told.
            let reservation = MemoryConsumer::new(format!("BroadcastExec[{real_partition}]"))
                .with_can_spill(true)
                .register(&pool);
            let spill = SpillManager::new(
                context.runtime_env(),
                SpillMetrics::new(&self.metrics, real_partition),
                self.schema(),
            );
            let queue = Arc::new(BroadcastQueue::new(reservation, self.consumer_task_count));
            let consumers = SegQueue::new();
            for id in 0..self.consumer_task_count {
                consumers.push(Box::pin(RecordBatchStreamAdapter::new(
                    self.schema(),
                    queue.new_consumer(id, spill.clone()),
                )) as SendableRecordBatchStream);
            }

            let mut stream = input.execute(real_partition, context).map_err(Arc::new)?;
            let task = SpawnedTask::spawn(async move {
                // Dropped with the task: closes the queue for consumers.
                let queue = queue.closing();
                while let Some(msg) = stream.next().await {
                    let slot = match msg {
                        Ok(batch) => match queue.hold_or_spill(batch, &spill) {
                            Ok(slot) => slot,
                            Err(err) => {
                                queue.push(Slot::Err(Arc::new(err)));
                                break;
                            }
                        },
                        Err(err) => {
                            queue.push(Slot::Err(Arc::new(err)));
                            break;
                        }
                    };
                    queue.push(slot);
                }
            });

            Ok::<_, Arc<DataFusionError>>((consumers, Arc::new(task)))
        });
        let (consumer, task) = match queue_or_err {
            Ok((consumers, task)) => (consumers.pop(), Arc::clone(task)),
            Err(err) => return Err(DataFusionError::Shared(Arc::clone(err))),
        };
        let Some(consumer) = consumer else {
            return internal_err!("Too many consumers for real partition {real_partition}");
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            consumer.inspect(move |_| {
                let _ = &task;
            }),
        )))
    }

    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[derive(Debug, Clone, Copy)]
struct BroadcastState {
    len: usize,
    closed: bool,
}

/// One queued item. Cloning is cheap: a `RecordBatch` is a handful of `Arc`s.
#[derive(Clone)]
enum Slot {
    /// Held in memory; the byte count is what the queue's reservation grew by.
    Mem(RecordBatch, usize),
    /// Written to its own spill file; the file is removed when the last clone is dropped.
    Spilled(Arc<dyn SpillFile>),
    /// The input failed or the batch could be neither held nor spilled.
    Err(Arc<DataFusionError>),
}

struct QueueInner {
    slots: VecDeque<Slot>,
    /// Index of `slots[0]` in the whole sequence.
    base: usize,
    /// Next index each consumer reads; `usize::MAX` once the consumer is dropped.
    positions: Vec<usize>,
    reservation: MemoryReservation,
}

impl QueueInner {
    /// Drops every slot all live consumers are past and gives its bytes back to the pool.
    fn release_read(&mut self) {
        let low = self.positions.iter().copied().min().unwrap_or(usize::MAX);
        while self.base < low {
            match self.slots.pop_front() {
                Some(Slot::Mem(_, bytes)) => self.reservation.shrink(bytes),
                Some(_) => {}
                None => break,
            }
            self.base += 1;
        }
    }
}

struct BroadcastQueue {
    inner: Arc<Mutex<QueueInner>>,
    notify: tokio::sync::watch::Sender<BroadcastState>,
}

impl BroadcastQueue {
    fn new(reservation: MemoryReservation, consumers: usize) -> Self {
        let (notify, _rx) = tokio::sync::watch::channel(BroadcastState {
            len: 0,
            closed: false,
        });
        Self {
            inner: Arc::new(Mutex::new(QueueInner {
                slots: VecDeque::new(),
                base: 0,
                positions: vec![0; consumers],
                reservation,
            })),
            notify,
        }
    }

    fn new_consumer(&self, id: usize, spill: SpillManager) -> BroadcastConsumer {
        let rx = self.notify.subscribe();
        let state = *rx.borrow();
        BroadcastConsumer {
            id,
            index: 0,
            inner: Arc::clone(&self.inner),
            notify: WatchStream::new(rx),
            state,
            spill,
            reading: None,
        }
    }

    /// Hands the queue to the producer: it is closed when the producer drops it.
    fn closing(self: Arc<Self>) -> ClosingQueue {
        ClosingQueue(self)
    }
}

/// The producer's end of the queue; dropping it closes the queue.
struct ClosingQueue(Arc<BroadcastQueue>);

impl ClosingQueue {
    /// Holds `batch` in memory if the pool grants its bytes, otherwise spills it. An error means
    /// it was neither: the pool refused and the batch could not go to disk.
    fn hold_or_spill(&self, batch: RecordBatch, spill: &SpillManager) -> Result<Slot> {
        let bytes = batch.get_array_memory_size();
        let grown = self.0.inner.lock().unwrap().reservation.try_grow(bytes);
        let Err(pool_err) = grown else {
            return Ok(Slot::Mem(batch, bytes));
        };
        match spill.spill_record_batch_and_finish(std::slice::from_ref(&batch), "BroadcastExec") {
            Ok(Some(file)) => Ok(Slot::Spilled(file)),
            // A batch with no rows writes no file; it holds nothing worth refusing.
            Ok(None) => Ok(Slot::Mem(batch, 0)),
            Err(spill_err)
                if matches!(
                    spill_err.find_root(),
                    DataFusionError::ResourcesExhausted(_)
                ) =>
            {
                Err(pool_err.context(format!("the broadcast buffer could not spill: {spill_err}")))
            }
            Err(spill_err) => Err(spill_err),
        }
    }

    fn push(&self, slot: Slot) {
        let len = {
            let mut inner = self.0.inner.lock().unwrap();
            inner.slots.push_back(slot);
            inner.base + inner.slots.len()
        };
        let mut state = *self.0.notify.borrow();
        state.len = len;
        let _ = self.0.notify.send(state);
    }
}

impl Drop for ClosingQueue {
    fn drop(&mut self) {
        let mut state = *self.0.notify.borrow();
        state.closed = true;
        let _ = self.0.notify.send(state);
    }
}

/// A consumer stream that reads from the broadcast queue.
struct BroadcastConsumer {
    id: usize,
    index: usize,
    inner: Arc<Mutex<QueueInner>>,
    notify: WatchStream<BroadcastState>,
    state: BroadcastState,
    spill: SpillManager,
    /// The spill file being read for slot `index`; a spill file holds exactly one batch.
    reading: Option<SendableRecordBatchStream>,
}

impl BroadcastConsumer {
    /// Moves past the slot at `index` and releases what every consumer is now past.
    fn advance(&mut self) {
        self.index += 1;
        let mut inner = self.inner.lock().unwrap();
        inner.positions[self.id] = self.index;
        inner.release_read();
    }
}

impl Drop for BroadcastConsumer {
    fn drop(&mut self) {
        let mut inner = self.inner.lock().unwrap();
        inner.positions[self.id] = usize::MAX;
        inner.release_read();
    }
}

impl Stream for BroadcastConsumer {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(file) = self.reading.as_mut() {
                let batch = match file.poll_next_unpin(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(batch)) => batch,
                    Poll::Ready(None) => internal_err!("a broadcast spill file ended empty"),
                };
                self.reading = None;
                self.advance();
                return Poll::Ready(Some(batch));
            }

            if self.index < self.state.len {
                let slot = {
                    let inner = self.inner.lock().unwrap();
                    inner.slots.get(self.index - inner.base).cloned()
                };
                match slot {
                    Some(Slot::Mem(batch, _)) => {
                        self.advance();
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    Some(Slot::Err(err)) => {
                        self.advance();
                        return Poll::Ready(Some(Err(DataFusionError::Shared(err))));
                    }
                    Some(Slot::Spilled(file)) => {
                        match self.spill.read_spill_as_stream_unbuffered(file, None) {
                            Ok(stream) => self.reading = Some(stream),
                            Err(err) => {
                                self.advance();
                                return Poll::Ready(Some(Err(err)));
                            }
                        }
                        continue;
                    }
                    None => {}
                }
            }

            if self.state.closed {
                return Poll::Ready(None);
            }

            match Pin::new(&mut self.notify).poll_next(cx) {
                Poll::Ready(Some(state)) => {
                    self.state = state;
                }
                Poll::Ready(None) => {
                    self.state.closed = true;
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::mock_exec::MockExec;
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::execution::TaskContext;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionConfig;
    use datafusion::prelude::SessionContext;
    use futures::StreamExt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;
    use tokio::time::{Duration, sleep};

    fn assert_int32_batch_values(batch: &RecordBatch, expected: &[i32]) {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int32 column");
        assert_eq!(values.len(), expected.len());
        for (idx, expected_value) in expected.iter().enumerate() {
            assert_eq!(values.value(idx), *expected_value);
        }
    }

    #[tokio::test]
    async fn broadcast_exec_reuses_queue_for_virtual_partitions() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let counts = Arc::new(vec![AtomicUsize::new(0)]);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![0]))],
        )?;
        let input = Arc::new(
            MockExec::new_partitioned(vec![vec![Ok(batch)]], Arc::clone(&schema))
                .with_execute_counts(Arc::clone(&counts)),
        );
        let broadcast = Arc::new(BroadcastExec::new(input, 2));

        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();

        let batches0 =
            datafusion::physical_plan::common::collect(broadcast.execute(0, task_ctx.clone())?)
                .await?;
        let batches1 =
            datafusion::physical_plan::common::collect(broadcast.execute(1, task_ctx)?).await?;

        // Only executes the partition once, second batch is read from the queue
        assert_eq!(counts[0].load(Ordering::SeqCst), 1);
        assert_eq!(batches0.len(), 1);
        assert_eq!(batches1.len(), 1);
        assert_eq!(batches0[0].num_rows(), 1);
        assert_eq!(batches1[0].num_rows(), 1);
        assert_int32_batch_values(&batches0[0], &[0]);
        assert_int32_batch_values(&batches1[0], &[0]);

        Ok(())
    }

    #[tokio::test]
    async fn broadcast_exec_maps_partitions_by_modulo() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let counts = Arc::new(vec![AtomicUsize::new(0), AtomicUsize::new(0)]);
        let batch0 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![0]))],
        )?;
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )?;
        let input = Arc::new(
            MockExec::new_partitioned(
                vec![vec![Ok(batch0)], vec![Ok(batch1)]],
                Arc::clone(&schema),
            )
            .with_execute_counts(Arc::clone(&counts)),
        );
        let broadcast = Arc::new(BroadcastExec::new(input, 2));

        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();

        // Should map to real partition 0
        let batches0 =
            datafusion::physical_plan::common::collect(broadcast.execute(0, task_ctx.clone())?)
                .await?;
        // Should map to real partition 1
        let batches1 =
            datafusion::physical_plan::common::collect(broadcast.execute(1, task_ctx.clone())?)
                .await?;
        // Should map to real partition 0
        let batches2 =
            datafusion::physical_plan::common::collect(broadcast.execute(2, task_ctx.clone())?)
                .await?;
        // Should map to real partition 1
        let batches3 =
            datafusion::physical_plan::common::collect(broadcast.execute(3, task_ctx)?).await?;

        assert_eq!(counts[0].load(Ordering::SeqCst), 1);
        assert_eq!(counts[1].load(Ordering::SeqCst), 1);

        assert_eq!(batches0.len(), 1);
        assert_eq!(batches1.len(), 1);
        assert_eq!(batches2.len(), 1);
        assert_eq!(batches3.len(), 1);
        assert_int32_batch_values(&batches0[0], &[0]);
        assert_int32_batch_values(&batches1[0], &[1]);
        assert_int32_batch_values(&batches2[0], &[0]);
        assert_int32_batch_values(&batches3[0], &[1]);

        Ok(())
    }

    #[tokio::test]
    async fn broadcast_exec_queue_survives_cancellation() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let execute_counts = Arc::new(vec![AtomicUsize::new(0)]);
        let permit_open = Arc::new(AtomicBool::new(false));
        let permit_notify = Arc::new(Notify::new());

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        let input = Arc::new(
            MockExec::new_partitioned(vec![vec![Ok(batch)]], Arc::clone(&schema))
                .with_execute_counts(Arc::clone(&execute_counts))
                .with_gate(Arc::clone(&permit_open), Arc::clone(&permit_notify)),
        );

        // Has two consumers that will execute the same real partition
        let broadcast = Arc::new(BroadcastExec::new(input, 2));

        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();

        // Execute is called synchronously, so execute_counts should increment immediately
        let mut stream1 = broadcast.execute(0, task_ctx.clone())?;
        assert_eq!(execute_counts[0].load(Ordering::SeqCst), 1);

        #[allow(clippy::disallowed_methods)]
        let handle = tokio::spawn(async move { stream1.next().await });

        // Cancel this consumer (simulates a cancellation like a TopK)
        handle.abort();
        let _ = handle.await;

        // Execute with a different virtual partition but maps to same real partition and allow
        // full execution
        let stream2 = broadcast.execute(1, task_ctx)?;
        permit_open.store(true, Ordering::SeqCst);
        permit_notify.notify_waiters();

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(stream2).await?;
        assert_eq!(batches.len(), 1);
        assert_int32_batch_values(&batches[0], &[1, 2, 3]);

        // Partition should only be executed a single time, second stream should've pulled from
        // queue
        assert_eq!(execute_counts[0].load(Ordering::SeqCst), 1);

        Ok(())
    }

    #[tokio::test]
    async fn broadcast_exec_continues_after_consumer_cancel() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batches = vec![
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![0]))],
            )?),
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )?),
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![2]))],
            )?),
        ];
        let input = Arc::new(
            MockExec::new_partitioned(vec![batches], Arc::clone(&schema))
                .with_delay_between_batches(Duration::from_millis(10)),
        );
        let broadcast = Arc::new(BroadcastExec::new(input, 2));

        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();

        let mut stream1 = broadcast.execute(0, task_ctx.clone())?;
        let stream2 = broadcast.execute(1, task_ctx)?;

        let first = stream1.next().await.transpose()?.expect("first batch");
        assert_int32_batch_values(&first, &[0]);
        drop(stream1);

        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(stream2).await?;
        assert_eq!(batches.len(), 3);
        assert_int32_batch_values(&batches[0], &[0]);
        assert_int32_batch_values(&batches[1], &[1]);
        assert_int32_batch_values(&batches[2], &[2]);

        Ok(())
    }

    #[tokio::test]
    async fn broadcast_exec_replay_for_late_consumer() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batches = vec![
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![0]))],
            )?),
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )?),
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![2]))],
            )?),
        ];
        let input = Arc::new(
            MockExec::new_partitioned(vec![batches], Arc::clone(&schema))
                .with_delay_between_batches(Duration::from_millis(10)),
        );
        let broadcast = Arc::new(BroadcastExec::new(input, 2));

        let ctx = SessionContext::new();
        let task_ctx = ctx.task_ctx();

        let mut stream0 = broadcast.execute(0, task_ctx.clone())?;
        let batch0 = stream0.next().await.transpose()?.expect("batch 0");
        assert_int32_batch_values(&batch0, &[0]);
        let batch1 = stream0.next().await.transpose()?.expect("batch 1");
        assert_int32_batch_values(&batch1, &[1]);

        // Late consumer joins after producer has already emitted some batches.
        sleep(Duration::from_millis(5)).await;
        let stream1 = broadcast.execute(1, task_ctx)?;
        let batches: Vec<RecordBatch> = datafusion::physical_plan::common::collect(stream1).await?;
        assert_eq!(batches.len(), 3);
        assert_int32_batch_values(&batches[0], &[0]);
        assert_int32_batch_values(&batches[1], &[1]);
        assert_int32_batch_values(&batches[2], &[2]);

        Ok(())
    }

    /// `n` batches of 1024 distinct `i32`s each, partition 0 of a mock input.
    fn numbered_batches(n: usize) -> (Arc<Schema>, Vec<RecordBatch>) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batches = (0..n as i32)
            .map(|i| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from_iter_values(
                        i * 1024..(i + 1) * 1024,
                    ))],
                )
                .unwrap()
            })
            .collect();
        (schema, batches)
    }

    fn values(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn spill_files(broadcast: &BroadcastExec) -> usize {
        broadcast
            .metrics()
            .and_then(|m| m.sum_by_name("spill_count"))
            .map(|v| v.as_usize())
            .unwrap_or(0)
    }

    fn task_ctx_with(
        limit: usize,
        disk: datafusion::execution::disk_manager::DiskManagerBuilder,
    ) -> Arc<TaskContext> {
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(limit, 1.0)
            .with_disk_manager_builder(disk)
            .build_arc()
            .unwrap();
        SessionContext::new_with_config_rt(SessionConfig::new(), runtime).task_ctx()
    }

    /// The build side is eight times the pool. Both consumers (the second one starts after the
    /// first has drained everything) receive every batch, in order, while the pool is never
    /// over its limit and the excess went to spill files.
    #[tokio::test]
    async fn broadcast_exec_spills_what_the_pool_cannot_hold() -> Result<()> {
        use datafusion::execution::disk_manager::DiskManagerBuilder;

        let (schema, batches) = numbered_batches(16);
        let expected = values(&batches);
        let limit = batches[0].get_array_memory_size() * 2;
        let input = Arc::new(MockExec::new_partitioned(
            vec![batches.into_iter().map(Ok).collect()],
            Arc::clone(&schema),
        ));
        let broadcast = Arc::new(BroadcastExec::new(input, 2));
        let task_ctx = task_ctx_with(limit, DiskManagerBuilder::default());
        let pool = Arc::clone(task_ctx.memory_pool());

        for partition in [0, 1] {
            let mut stream = broadcast.execute(partition, task_ctx.clone())?;
            let mut got = vec![];
            while let Some(batch) = stream.next().await {
                assert!(pool.reserved() <= limit, "pool over its limit");
                got.push(batch?);
            }
            assert_eq!(values(&got), expected, "consumer {partition}");
        }
        assert!(
            spill_files(&broadcast) >= 14,
            "16 batches against a 2-batch pool must spill all but the first two, spilled {}",
            spill_files(&broadcast)
        );
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Consumers that keep pace with each other free what both have read, so a build side
    /// ten times the pool flows through without a spill file and without growing the pool.
    #[tokio::test]
    async fn broadcast_exec_consumers_in_step_release_memory_as_they_read() -> Result<()> {
        use datafusion::execution::disk_manager::DiskManagerBuilder;

        let (schema, batches) = numbered_batches(40);
        let expected = values(&batches);
        let limit = batches[0].get_array_memory_size() * 4;
        let input = Arc::new(
            MockExec::new_partitioned(
                vec![batches.into_iter().map(Ok).collect()],
                Arc::clone(&schema),
            )
            .with_delay_between_batches(Duration::from_millis(3)),
        );
        let broadcast = Arc::new(BroadcastExec::new(input, 2));
        let task_ctx = task_ctx_with(limit, DiskManagerBuilder::default());
        let pool = Arc::clone(task_ctx.memory_pool());

        let mut s0 = broadcast.execute(0, task_ctx.clone())?;
        let mut s1 = broadcast.execute(1, task_ctx)?;
        let (mut got0, mut got1) = (vec![], vec![]);
        loop {
            let (a, b) = (s0.next().await, s1.next().await);
            assert!(pool.reserved() <= limit);
            match (a, b) {
                (Some(a), Some(b)) => {
                    got0.push(a?);
                    got1.push(b?);
                }
                (None, None) => break,
                _ => panic!("consumers ended at different batches"),
            }
        }
        assert_eq!(values(&got0), expected);
        assert_eq!(values(&got1), expected);
        assert_eq!(spill_files(&broadcast), 0);
        Ok(())
    }

    /// A consumer that is dropped without reading must not pin the queue: the other consumer
    /// finishes and the pool is empty again.
    #[tokio::test]
    async fn broadcast_exec_a_dropped_consumer_does_not_hold_the_buffer() -> Result<()> {
        use datafusion::execution::disk_manager::DiskManagerBuilder;

        let (schema, batches) = numbered_batches(8);
        let expected = values(&batches);
        let limit = batches[0].get_array_memory_size() * 2;
        let input = Arc::new(MockExec::new_partitioned(
            vec![batches.into_iter().map(Ok).collect()],
            Arc::clone(&schema),
        ));
        let broadcast = Arc::new(BroadcastExec::new(input, 2));
        let task_ctx = task_ctx_with(limit, DiskManagerBuilder::default());
        let pool = Arc::clone(task_ctx.memory_pool());

        drop(broadcast.execute(0, task_ctx.clone())?);
        let got =
            datafusion::physical_plan::common::collect(broadcast.execute(1, task_ctx)?).await?;
        assert_eq!(values(&got), expected);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    async fn first_error(
        broadcast: &BroadcastExec,
        task_ctx: Arc<TaskContext>,
    ) -> (usize, DataFusionError) {
        let mut stream = broadcast.execute(0, task_ctx).unwrap();
        let mut rows = 0;
        loop {
            match stream.next().await {
                Some(Ok(b)) => rows += b.num_rows(),
                Some(Err(e)) => return (rows, e),
                None => panic!("a broadcast that cannot hold its input must fail, not end cleanly"),
            }
        }
    }

    /// With no disk to spill to, the pool bound still holds: a build side larger than the pool
    /// ends every consumer with ResourcesExhausted after the batches that fitted.
    #[tokio::test]
    async fn broadcast_exec_refuses_input_larger_than_the_pool_when_it_cannot_spill() -> Result<()>
    {
        use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};

        let (schema, batches) = numbered_batches(3);
        // The pool fits one batch but not two.
        let limit = batches[0].get_array_memory_size() * 3 / 2;
        let input = Arc::new(MockExec::new_partitioned(
            vec![batches.into_iter().map(Ok).collect()],
            Arc::clone(&schema),
        ));
        let broadcast = Arc::new(BroadcastExec::new(input, 2));
        let task_ctx = task_ctx_with(
            limit,
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        );

        let (rows, err) = first_error(&broadcast, task_ctx.clone()).await;
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {err}"
        );
        assert_eq!(rows, 1024);
        // A late consumer replays the same prefix and then sees the same error.
        let mut late = broadcast.execute(1, task_ctx.clone())?;
        assert_eq!(late.next().await.unwrap()?.num_rows(), 1024);
        assert!(late.next().await.unwrap().is_err());
        assert!(task_ctx.memory_pool().reserved() <= limit);
        Ok(())
    }

    /// The temp directory limit is the disk bound: past it the buffer refuses, it does not write
    /// without limit.
    #[tokio::test]
    async fn broadcast_exec_refuses_when_the_spill_directory_is_full() -> Result<()> {
        use datafusion::execution::disk_manager::DiskManagerBuilder;

        let (schema, batches) = numbered_batches(32);
        let limit = batches[0].get_array_memory_size();
        let input = Arc::new(MockExec::new_partitioned(
            vec![batches.into_iter().map(Ok).collect()],
            Arc::clone(&schema),
        ));
        let broadcast = Arc::new(BroadcastExec::new(input, 2));
        // Room for a few batches of spill, not for thirty.
        let task_ctx = task_ctx_with(
            limit,
            DiskManagerBuilder::default().with_max_temp_directory_size(3 * 4096 + 1024),
        );

        let (rows, err) = first_error(&broadcast, task_ctx).await;
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {err}"
        );
        assert!(rows < 32 * 1024, "the buffer must stop, read {rows} rows");
        Ok(())
    }
}
