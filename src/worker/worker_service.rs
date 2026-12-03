use crate::protocol::LocalWorkerContext;
use crate::worker::{SingleWriteMultiRead, WorkerSessionBuilder};
use crate::{DefaultSessionBuilder, TaskData, TaskKey};
use datafusion::common::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use moka::future::Cache;
use moka::ops::compute::Op;
use std::borrow::Cow;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use url::Url;

const TASK_CACHE_TTI: Duration = Duration::from_mins(10);

pub(crate) type ResultTaskData = Result<TaskData, Arc<DataFusionError>>;
pub(crate) type TaskDataEntries = Cache<TaskKey, Arc<SingleWriteMultiRead<ResultTaskData>>>;

/// A task's entry, held by one request handler (the coordinator setting the plan, or a reader
/// waiting for it). The last holder to let go of an entry whose plan was never set removes it from
/// the cache: its requests went away (their query failed or was cancelled) or gave up waiting, and
/// nothing else would remove the entry before the cache's idle timeout.
///
/// Taking an entry counts a holder and letting go of it uncounts one; both run as moka compute
/// operations on the entry's key, which moka serializes per key, and a removal happens only in the
/// operation that uncounts the last holder. A request that takes the entry before that operation is
/// counted, so the entry is kept; one that takes it after gets a new entry. So no request ever waits
/// on an entry that is no longer cached. A holder that is never uncounted (its guard dropped outside
/// a runtime, or its `get` cancelled mid-way) only leaves the entry to the idle timeout.
pub(crate) struct TaskEntryGuard {
    entries: Arc<TaskDataEntries>,
    key: TaskKey,
    pub(crate) entry: Arc<SingleWriteMultiRead<ResultTaskData>>,
}

impl TaskEntryGuard {
    pub(crate) async fn get(entries: &Arc<TaskDataEntries>, key: TaskKey) -> Self {
        let entry = entries
            .entry(key)
            .and_compute_with(|current| {
                ready(match current {
                    Some(current) => {
                        current.value().hold();
                        Op::Nop
                    }
                    None => {
                        let entry = Arc::<SingleWriteMultiRead<_>>::default();
                        entry.hold();
                        Op::Put(entry)
                    }
                })
            })
            .await
            .into_entry()
            .expect("a kept or put entry is returned")
            .into_value();
        Self {
            entries: Arc::clone(entries),
            key,
            entry,
        }
    }
}

impl Drop for TaskEntryGuard {
    fn drop(&mut self) {
        // A set entry stays until the coordinator's stream ends or the idle timeout.
        if self.entry.is_set() {
            return;
        }
        // Outside any runtime the worker is shutting down, and its cache with it.
        let Ok(rt) = Handle::try_current() else {
            return;
        };
        let (entries, key, entry) = (Arc::clone(&self.entries), self.key, Arc::clone(&self.entry));
        rt.spawn(async move {
            entries
                .entry(key)
                .and_compute_with(|current| {
                    // Another entry under the key (or none) means ours already left the cache.
                    let unused = current.is_some_and(|current| {
                        Arc::ptr_eq(current.value(), &entry)
                            && current.value().release() == 0
                            && !entry.is_set()
                    });
                    ready(if unused { Op::Remove } else { Op::Nop })
                })
                .await;
        });
    }
}

#[derive(Clone)]
pub struct Worker {
    pub(super) runtime: Arc<RuntimeEnv>,
    /// TTL-based cache for task execution data. Entries are automatically evicted after
    /// TASK_CACHE_TTI seconds. This prevents memory leaks from abandoned or incomplete queries
    /// while allowing concurrent access to task results across multiple partition requests.
    pub(crate) task_data_entries: Arc<TaskDataEntries>,
    pub(super) session_builder: Arc<dyn WorkerSessionBuilder + Send + Sync>,
    pub(crate) max_message_size: Option<usize>,
    pub(super) version: Cow<'static, str>,
}

impl Default for Worker {
    fn default() -> Self {
        let cache = Cache::builder().time_to_idle(TASK_CACHE_TTI).build();
        Self {
            runtime: Arc::new(RuntimeEnv::default()),
            task_data_entries: Arc::new(cache),
            session_builder: Arc::new(DefaultSessionBuilder),
            max_message_size: Some(usize::MAX),
            version: Cow::Borrowed(""),
        }
    }
}

impl Worker {
    /// Builds a [Worker] with a custom [WorkerSessionBuilder]. Use this
    /// method whenever you need to add custom stuff to the `SessionContext` that executes the query.
    pub fn from_session_builder(
        session_builder: impl WorkerSessionBuilder + Send + Sync + 'static,
    ) -> Self {
        Self {
            session_builder: Arc::new(session_builder),
            ..Default::default()
        }
    }

    /// Sets a [RuntimeEnv] to be used in all the queries this [Worker] will handle during
    /// its lifetime.
    pub fn with_runtime_env(mut self, runtime_env: Arc<RuntimeEnv>) -> Self {
        self.runtime = runtime_env;
        self
    }

    /// Set the maximum message size for FlightData chunks.
    ///
    /// Defaults to `usize::MAX` to minimize chunking overhead for internal communication.
    /// See [`FlightDataEncoderBuilder::with_max_flight_data_size`] for details.
    ///
    /// If you change this to a lower value, ensure you configure the server's
    /// max_encoding_message_size and max_decoding_message_size to at least 2x this value
    /// to allow for overhead. For most use cases, the default of `usize::MAX` is appropriate.
    ///
    /// [`FlightDataEncoderBuilder::with_max_flight_data_size`]: https://arrow.apache.org/rust/arrow_flight/encode/struct.FlightDataEncoderBuilder.html#structfield.max_flight_data_size
    pub fn with_max_message_size(mut self, size: usize) -> Self {
        self.max_message_size = Some(size);
        self
    }

    /// Sets a version string reported by the `GetWorkerInfo` gRPC endpoint.
    pub fn with_version(mut self, version: impl Into<Cow<'static, str>>) -> Self {
        self.version = version.into();
        self
    }

    /// Returns the version set by [Self::with_version].
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Builds a [LocalWorkerContext] suitable to be injecting into a coordinating [SessionContext].
    /// Having a [LocalWorkerContext] present in the coordinating [SessionContext] is not strictly
    /// necessary, but it allows the planner to better colocate small stages near it, avoiding
    /// unnecessary network hops.
    pub fn to_local_worker_context(&self, self_url: Url) -> LocalWorkerContext {
        LocalWorkerContext {
            local_worker: self.clone(),
            self_url,
        }
    }

    /// Returns the number of cached task entries currently held by this worker.
    #[cfg(any(test, feature = "integration"))]
    pub async fn tasks_running(&self) -> usize {
        // Use `run_pending_tasks()` to migigate inaccuracy from potential stale
        // `entry_count()` task data.
        self.task_data_entries.run_pending_tasks().await;
        self.task_data_entries.entry_count() as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn new_key() -> TaskKey {
        TaskKey {
            query_id: Uuid::new_v4(),
            stage_id: 0,
            task_number: 0,
        }
    }

    /// Waits until the removals spawned by dropped guards have run: on the test's current-thread
    /// runtime they are its only tasks (the test body is not one).
    async fn settle() {
        let metrics = Handle::current().metrics();
        tokio::time::timeout(Duration::from_secs(5), async {
            while metrics.num_alive_tasks() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the spawned removals finish within 5 s");
    }

    async fn is_cached(entries: &TaskDataEntries, key: TaskKey, guard: &TaskEntryGuard) -> bool {
        entries
            .get(&key)
            .await
            .is_some_and(|cached| Arc::ptr_eq(&cached, &guard.entry))
    }

    #[tokio::test]
    async fn an_unset_entry_taken_while_its_last_holder_lets_go_stays_cached() {
        let entries = Arc::new(TaskDataEntries::builder().build());
        let key = new_key();

        let first = TaskEntryGuard::get(&entries, key).await;
        // The removal `first` spawns runs once this test yields, after `second` took the entry.
        drop(first);
        let second = TaskEntryGuard::get(&entries, key).await;
        settle().await;

        assert!(
            is_cached(&entries, key, &second).await,
            "a request waits on an entry that is no longer cached"
        );
    }

    #[tokio::test]
    async fn an_unset_entry_leaves_the_cache_with_its_last_holder() {
        let entries = Arc::new(TaskDataEntries::builder().build());
        let key = new_key();

        let first = TaskEntryGuard::get(&entries, key).await;
        let second = TaskEntryGuard::get(&entries, key).await;
        drop(first);
        settle().await;
        assert!(is_cached(&entries, key, &second).await);

        drop(second);
        settle().await;
        assert!(entries.get(&key).await.is_none());
    }

    /// MF-F3 cell: the task entries of a worker stay within its task budget. A coordinator that
    /// set a task's plan and then stalled (its stream neither ends nor fails) leaves a SET entry,
    /// which the guard keeps by design until the stream ends or the idle timeout. The cache has
    /// no capacity, so the entries of any number of stalled coordinators are all held.
    /// The budget is derived, not fitted: the statements a worker serves at once times the stages
    /// one statement can place on it.
    #[tokio::test]
    async fn f3_the_entries_of_stalled_coordinators_stay_within_the_task_budget() {
        const STATEMENTS: usize = 4;
        const STAGES_PER_STATEMENT: usize = 3;
        const BUDGET: usize = STATEMENTS * STAGES_PER_STATEMENT;
        const STALLED: usize = 10 * BUDGET;
        let entries = Arc::new(TaskDataEntries::builder().build());

        for _ in 0..STALLED {
            let guard = TaskEntryGuard::get(&entries, new_key()).await;
            guard
                .entry
                .write(Err(Arc::new(DataFusionError::Internal(
                    "coordinator stalled".to_string(),
                ))))
                .unwrap();
        }
        entries.run_pending_tasks().await;

        let held = entries.entry_count() as usize;
        assert!(
            held <= BUDGET,
            "F3 RED: {STALLED} stalled coordinators set a plan each and the cache holds {held} \
             entries; the worker's task budget is {BUDGET} ({STATEMENTS} statements x \
             {STAGES_PER_STATEMENT} stages)"
        );
    }
}
