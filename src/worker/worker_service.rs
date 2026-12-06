use crate::protocol::{LocalWorkerContext, LocalWorkerRef};
use crate::worker::task_budget::{Removal, TaskEntryBudget, TaskEntryStats, TaskLimits};
use crate::worker::{SingleWriteMultiRead, WorkerSessionBuilder};
use crate::{DefaultSessionBuilder, TaskData, TaskKey};
use datafusion::common::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use http::{HeaderMap, HeaderName};
use moka::future::Cache;
use moka::ops::compute::{CompResult, Op};
use std::borrow::Cow;
use std::future::ready;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::runtime::Handle;
use url::Url;

const TASK_CACHE_TTI: Duration = Duration::from_mins(10);

pub(crate) type ResultTaskData = Result<TaskData, Arc<DataFusionError>>;
pub(crate) type TaskDataEntries = Cache<TaskKey, Arc<SingleWriteMultiRead<ResultTaskData>>>;

/// A cache for task entries whose idle expiry uncounts the entry from `budget`.
pub(crate) fn new_task_data_entries(
    budget: &Arc<TaskEntryBudget>,
    time_to_idle: Duration,
) -> TaskDataEntries {
    let budget = Arc::clone(budget);
    Cache::builder()
        .time_to_idle(time_to_idle)
        .eviction_listener(
            move |_key, entry: Arc<SingleWriteMultiRead<ResultTaskData>>, cause| {
                budget.uncount_on_expiry(&entry, cause)
            },
        )
        .build()
}

/// Removes the entry of `key` and gives its charge back, counted as `cause`. The task data the
/// entry holds (its plan's byte charge, its session and the memory pool in it) is dropped here,
/// however long anything else keeps the entry; a failed plan's error stays for its readers.
pub(crate) async fn remove_task_entry(
    entries: &TaskDataEntries,
    budget: &TaskEntryBudget,
    key: &TaskKey,
    cause: Removal,
) {
    if let Some(entry) = entries.remove(key).await {
        budget.uncount(&entry, cause);
        if cause != Removal::SetFailed {
            entry.clear();
        }
    }
}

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
    budget: Arc<TaskEntryBudget>,
    key: TaskKey,
    pub(crate) entry: Arc<SingleWriteMultiRead<ResultTaskData>>,
}

impl TaskEntryGuard {
    /// Takes the entry of `key`, putting a new one if the cache holds none. Refused with
    /// `ResourcesExhausted` when the key is not held and the worker's or the query's entry limit
    /// is reached.
    pub(crate) async fn get(
        entries: &Arc<TaskDataEntries>,
        budget: &Arc<TaskEntryBudget>,
        key: TaskKey,
    ) -> Result<Self, DataFusionError> {
        let mut refusal = None;
        let Some(entry) = entries
            .entry(key)
            .and_compute_with(|current| {
                ready(match current {
                    Some(current) => {
                        current.value().hold();
                        Op::Nop
                    }
                    None => match budget.acquire(key.query_id) {
                        Ok(charge) => {
                            let entry = Arc::<SingleWriteMultiRead<_>>::default();
                            entry.set_charge(charge);
                            entry.hold();
                            Op::Put(entry)
                        }
                        Err(error) => {
                            refusal = Some(error);
                            Op::Nop
                        }
                    },
                })
            })
            .await
            .into_entry()
        else {
            return Err(refusal.unwrap_or_else(|| {
                DataFusionError::Internal("a task entry was neither found nor put".to_string())
            }));
        };
        Ok(Self {
            entries: Arc::clone(entries),
            budget: Arc::clone(budget),
            key,
            entry: entry.into_value(),
        })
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
        let (entries, budget) = (Arc::clone(&self.entries), Arc::clone(&self.budget));
        let (key, entry) = (self.key, Arc::clone(&self.entry));
        rt.spawn(async move {
            let removed = entries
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
            if matches!(removed, CompResult::Removed(_)) {
                budget.uncount(&entry, Removal::Orphan);
            }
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
    pub(crate) task_entry_budget: Arc<TaskEntryBudget>,
    task_limits: TaskLimits,
    task_owner_header: Option<HeaderName>,
    pub(super) task_entry_deadline: Option<Duration>,
    pub(super) session_builder: Arc<dyn WorkerSessionBuilder + Send + Sync>,
    pub(crate) max_message_size: Option<usize>,
    pub(super) version: Cow<'static, str>,
}

/// What the context of a task keeps of its [Worker]: all of it, except a strong hold of the task
/// cache. The task's data lives in that cache and holds the context, so a strong [Worker] there
/// would be a reference cycle that frees nothing while the entry is cached: not after a panic of
/// the task that was to remove the entry, not when the runtime shuts down under a live task.
/// With this weak side the cache is freed with the last [Worker] handle, and the entries and
/// their bytes with it.
#[derive(Clone)]
pub(crate) struct WeakWorker {
    runtime: Arc<RuntimeEnv>,
    task_data_entries: Weak<TaskDataEntries>,
    task_entry_budget: Arc<TaskEntryBudget>,
    task_limits: TaskLimits,
    task_owner_header: Option<HeaderName>,
    task_entry_deadline: Option<Duration>,
    session_builder: Arc<dyn WorkerSessionBuilder + Send + Sync>,
    max_message_size: Option<usize>,
    version: Cow<'static, str>,
}

impl WeakWorker {
    /// The worker, or `None` once every handle of it is gone.
    pub(crate) fn upgrade(&self) -> Option<Worker> {
        Some(Worker {
            runtime: Arc::clone(&self.runtime),
            task_data_entries: self.task_data_entries.upgrade()?,
            task_entry_budget: Arc::clone(&self.task_entry_budget),
            task_limits: self.task_limits,
            task_owner_header: self.task_owner_header.clone(),
            task_entry_deadline: self.task_entry_deadline,
            session_builder: Arc::clone(&self.session_builder),
            max_message_size: self.max_message_size,
            version: self.version.clone(),
        })
    }
}

impl Default for Worker {
    fn default() -> Self {
        let task_limits = TaskLimits::default();
        let budget = Arc::new(TaskEntryBudget::new(task_limits));
        Self {
            runtime: Arc::new(RuntimeEnv::default()),
            task_data_entries: Arc::new(new_task_data_entries(&budget, TASK_CACHE_TTI)),
            task_entry_budget: budget,
            task_limits,
            task_owner_header: None,
            task_entry_deadline: None,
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

    /// Replaces the entry cache and its ledgers by ones with the limits `set` changes. The limits
    /// are those of a new worker: call the `with_max_task_*` methods before the worker serves.
    fn with_task_limits(mut self, set: impl FnOnce(&mut TaskLimits)) -> Self {
        set(&mut self.task_limits);
        let budget = Arc::new(TaskEntryBudget::new(self.task_limits));
        self.task_data_entries = Arc::new(new_task_data_entries(&budget, TASK_CACHE_TTI));
        self.task_entry_budget = budget;
        self
    }

    /// Caps the task entries this worker holds. Once it holds `max_task_entries`, a request for a
    /// task it does not hold is refused with `ResourcesExhausted` whose message starts with
    /// [`crate::WORKER_TASK_ENTRIES_EXHAUSTED`]; a task it holds is still served, and no entry is
    /// evicted to make room. Use it with the planner's `max_stages_per_statement`: the cap a
    /// deployment needs is `coordinators * concurrent statements * max_stages_per_statement`
    /// (a worker runs at most one task of a stage per request).
    ///
    /// 0 is no cap, as it is the default. Call it on a new worker: it replaces the entry cache.
    pub fn with_max_task_entries(self, max_task_entries: usize) -> Self {
        self.with_task_limits(|limits| limits.worker.entries = TaskLimits::limit(max_task_entries))
    }

    /// Caps the bytes of plans this worker holds for its tasks: the length of each task's encoded
    /// plan is charged when the plan arrives (a plan passed in-process, never encoded, is charged
    /// nothing) and reserved in the worker's [`RuntimeEnv`] memory pool, and given back when the
    /// last user of the task's data lets go. A plan that would pass the cap is refused with
    /// `ResourcesExhausted` whose message starts with [`crate::WORKER_TASK_ENTRY_BYTES_EXHAUSTED`];
    /// a pool that refuses the reservation gives [`crate::WORKER_MEMORY_POOL_EXHAUSTED`]. The length of the
    /// encoded plan stands for the memory the task keeps; it does not measure it. 0 is no cap.
    pub fn with_max_task_entry_bytes(self, max_bytes: usize) -> Self {
        self.with_task_limits(|limits| limits.worker.bytes = TaskLimits::limit(max_bytes))
    }

    /// Like [`Self::with_max_task_entries`], for the tasks of one query. 0 is no cap.
    pub fn with_max_task_entries_per_query(self, max_task_entries: usize) -> Self {
        self.with_task_limits(|limits| limits.query.entries = TaskLimits::limit(max_task_entries))
    }

    /// Like [`Self::with_max_task_entry_bytes`], for the tasks of one query. 0 is no cap.
    pub fn with_max_task_entry_bytes_per_query(self, max_bytes: usize) -> Self {
        self.with_task_limits(|limits| limits.query.bytes = TaskLimits::limit(max_bytes))
    }

    /// Names the request header whose value is the owner (the tenant, in a deployment that has
    /// them) of the tasks that arrive with it; `name` must be lower case. A request without the
    /// header belongs to no owner and is bounded by the other scopes only.
    pub fn with_task_owner_header(mut self, name: &'static str) -> Self {
        self.task_owner_header = Some(HeaderName::from_static(name));
        self
    }

    /// Like [`Self::with_max_task_entries`], for the tasks of one owner (see
    /// [`Self::with_task_owner_header`]); the owner of a task is known when its plan is set. 0 is
    /// no cap.
    pub fn with_max_task_entries_per_owner(self, max_task_entries: usize) -> Self {
        self.with_task_limits(|limits| limits.owner.entries = TaskLimits::limit(max_task_entries))
    }

    /// Like [`Self::with_max_task_entry_bytes`], for the tasks of one owner. 0 is no cap.
    pub fn with_max_task_entry_bytes_per_owner(self, max_bytes: usize) -> Self {
        self.with_task_limits(|limits| limits.owner.bytes = TaskLimits::limit(max_bytes))
    }

    /// The longest a task's entry lives after its plan was set: when it passes, the worker stops
    /// reading the coordinator's stream, removes the entry and drops its hold on the task's data,
    /// whether or not the coordinator is still connected. Without it a coordinator that stays
    /// connected and silent keeps the task for ever (the idle timeout only drops the cache's
    /// reference). A task still running at the deadline loses its entry: set it past the longest
    /// statement. [`Duration::ZERO`] is no deadline, as it is the default.
    pub fn with_task_entry_deadline(mut self, deadline: Duration) -> Self {
        self.task_entry_deadline = (!deadline.is_zero()).then_some(deadline);
        self
    }

    /// The exact counters of this worker's task entries now.
    pub fn task_entry_stats(&self) -> TaskEntryStats {
        self.task_entry_budget.stats()
    }

    /// The owner of a task that arrives with `headers`, if the worker names an owner header and the
    /// request carries a readable one.
    pub(super) fn task_owner(&self, headers: &HeaderMap) -> Option<Arc<str>> {
        let value = headers.get(self.task_owner_header.as_ref()?)?;
        value.to_str().ok().map(Arc::from)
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
            local_worker: LocalWorkerRef::Strong(self.clone()),
            self_url,
        }
    }

    /// The side of this worker a task's own context keeps ([WeakWorker]).
    pub(crate) fn downgrade(&self) -> WeakWorker {
        WeakWorker {
            runtime: Arc::clone(&self.runtime),
            task_data_entries: Arc::downgrade(&self.task_data_entries),
            task_entry_budget: Arc::clone(&self.task_entry_budget),
            task_limits: self.task_limits,
            task_owner_header: self.task_owner_header.clone(),
            task_entry_deadline: self.task_entry_deadline,
            session_builder: Arc::clone(&self.session_builder),
            max_message_size: self.max_message_size,
            version: self.version.clone(),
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
    use crate::WORKER_TASK_ENTRIES_EXHAUSTED;
    use moka::Expiry;
    use std::time::Instant;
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

    /// A cache and its budget, as a worker holds them; `None` is the default worker's no cap.
    fn new_entries(cap: Option<usize>) -> (Arc<TaskDataEntries>, Arc<TaskEntryBudget>) {
        let budget = Arc::new(TaskEntryBudget::new(TaskLimits::worker_entries(
            cap.unwrap_or(0),
        )));
        let entries = Arc::new(new_task_data_entries(&budget, TASK_CACHE_TTI));
        (entries, budget)
    }

    /// Expiry with no clock to move: the entry of one key expires 1 ms after it is put, every other
    /// entry after an hour. A cell only waits for the first to have passed (a sleep of many
    /// times 1 ms) and never for the second to come, so load cannot flip its outcome.
    struct ExpireShortFor(TaskKey);

    impl Expiry<TaskKey, Arc<SingleWriteMultiRead<ResultTaskData>>> for ExpireShortFor {
        fn expire_after_create(
            &self,
            key: &TaskKey,
            _entry: &Arc<SingleWriteMultiRead<ResultTaskData>>,
            _created_at: Instant,
        ) -> Option<Duration> {
            Some(if *key == self.0 {
                Duration::from_millis(1)
            } else {
                Duration::from_secs(3600)
            })
        }
    }

    /// A cache whose entries expire as [`ExpireShortFor`] says, with the worker's own eviction
    /// listener ([`TaskEntryBudget::uncount_on_expiry`]).
    fn entries_expiring_short_for(
        budget: &Arc<TaskEntryBudget>,
        short: TaskKey,
    ) -> Arc<TaskDataEntries> {
        let budget = Arc::clone(budget);
        Arc::new(
            Cache::builder()
                .expire_after(ExpireShortFor(short))
                .eviction_listener(
                    move |_key, entry: Arc<SingleWriteMultiRead<ResultTaskData>>, cause| {
                        budget.uncount_on_expiry(&entry, cause)
                    },
                )
                .build(),
        )
    }

    /// Sets the plan of an entry, as a coordinator that then stalls does: its stream neither ends
    /// nor fails, so nothing but the idle timeout removes the entry.
    fn set_stalled(guard: &TaskEntryGuard) {
        guard
            .entry
            .write(Err(Arc::new(DataFusionError::Internal(
                "coordinator stalled".to_string(),
            ))))
            .unwrap();
    }

    async fn is_cached(entries: &TaskDataEntries, key: TaskKey, guard: &TaskEntryGuard) -> bool {
        entries
            .get(&key)
            .await
            .is_some_and(|cached| Arc::ptr_eq(&cached, &guard.entry))
    }

    #[tokio::test]
    async fn an_unset_entry_taken_while_its_last_holder_lets_go_stays_cached() {
        let (entries, budget) = new_entries(None);
        let key = new_key();

        let first = TaskEntryGuard::get(&entries, &budget, key).await.unwrap();
        // The removal `first` spawns runs once this test yields, after `second` took the entry.
        drop(first);
        let second = TaskEntryGuard::get(&entries, &budget, key).await.unwrap();
        settle().await;

        assert!(
            is_cached(&entries, key, &second).await,
            "a request waits on an entry that is no longer cached"
        );
    }

    #[tokio::test]
    async fn an_unset_entry_leaves_the_cache_with_its_last_holder() {
        let (entries, budget) = new_entries(None);
        let key = new_key();

        let first = TaskEntryGuard::get(&entries, &budget, key).await.unwrap();
        let second = TaskEntryGuard::get(&entries, &budget, key).await.unwrap();
        drop(first);
        settle().await;
        assert!(is_cached(&entries, key, &second).await);

        drop(second);
        settle().await;
        assert!(entries.get(&key).await.is_none());
        assert_eq!(budget.held(), 0, "the removed entry is still counted");
    }

    /// MF-F3 cell (a): the entries of stalled coordinators stay within the cap. The cap is the
    /// budget of a worker: the statements it serves at once times the stages of one statement.
    /// Past it a request for a new task is refused with the typed reason, and the count is exact.
    #[tokio::test]
    async fn f3_the_entries_of_stalled_coordinators_stay_within_the_task_budget() {
        const STATEMENTS: usize = 4;
        const STAGES_PER_STATEMENT: usize = 3;
        const BUDGET: usize = STATEMENTS * STAGES_PER_STATEMENT;
        const STALLED: usize = 10 * BUDGET;
        let (entries, budget) = new_entries(Some(BUDGET));
        assert_eq!(
            WORKER_TASK_ENTRIES_EXHAUSTED,
            "worker_task_entries_exhausted"
        );

        let mut guards = vec![];
        let mut refusals = 0;
        for _ in 0..STALLED {
            match TaskEntryGuard::get(&entries, &budget, new_key()).await {
                Ok(guard) => {
                    set_stalled(&guard);
                    guards.push(guard);
                }
                Err(DataFusionError::ResourcesExhausted(reason)) => {
                    assert!(
                        reason.starts_with(&format!(
                            "{WORKER_TASK_ENTRIES_EXHAUSTED}: scope=worker kind=entries limit=12 held=12"
                        )),
                        "the refusal has no stable reason: {reason}"
                    );
                    refusals += 1;
                }
                Err(other) => panic!("the refusal is not typed ResourcesExhausted: {other}"),
            }
        }
        entries.run_pending_tasks().await;

        assert_eq!(guards.len(), BUDGET, "the entries admitted");
        assert_eq!(refusals, STALLED - BUDGET, "the requests refused");
        assert_eq!(budget.held(), BUDGET, "the counter is not exact");
        assert_eq!(
            entries.entry_count() as usize,
            BUDGET,
            "the cache holds more"
        );
    }

    /// MF-F3 cell (b): at the cap a set entry is never evicted and a concurrent reader of it still
    /// succeeds; only a new key is refused.
    #[tokio::test]
    async fn f3_a_live_set_entry_is_never_evicted_and_a_reader_still_gets_it_at_the_cap() {
        const CAP: usize = 3;
        let (entries, budget) = new_entries(Some(CAP));
        let live_key = new_key();
        let live = TaskEntryGuard::get(&entries, &budget, live_key)
            .await
            .unwrap();
        set_stalled(&live);
        let mut others = vec![];
        for _ in 1..CAP {
            let guard = TaskEntryGuard::get(&entries, &budget, new_key())
                .await
                .unwrap();
            set_stalled(&guard);
            others.push(guard);
        }
        assert!(
            TaskEntryGuard::get(&entries, &budget, new_key())
                .await
                .is_err()
        );

        let readers = futures::future::join_all((0..8).map(|_| async {
            let reader = TaskEntryGuard::get(&entries, &budget, live_key).await?;
            reader
                .entry
                .read(Duration::from_secs(1))
                .await
                .map(|_| ())
                .map_err(|e| DataFusionError::Internal(e.to_string()))
        }))
        .await;

        assert!(
            readers.iter().all(Result::is_ok),
            "a reader of a live entry failed at the cap: {readers:?}"
        );
        entries.run_pending_tasks().await;
        assert!(is_cached(&entries, live_key, &live).await);
        assert_eq!(budget.held(), CAP);
        assert_eq!(entries.entry_count() as usize, CAP);
    }

    /// MF-F3 cell (c): the count goes down where an entry is removed (the last holder of an unset
    /// entry letting go, the coordinator's stream ending), once per entry, and room it frees is
    /// used.
    #[tokio::test]
    async fn f3_the_count_goes_down_where_an_entry_is_removed_and_the_room_is_reused() {
        let (entries, budget) = new_entries(Some(2));
        let (set_key, unset_key) = (new_key(), new_key());
        let set = TaskEntryGuard::get(&entries, &budget, set_key)
            .await
            .unwrap();
        set_stalled(&set);
        let unset = TaskEntryGuard::get(&entries, &budget, unset_key)
            .await
            .unwrap();
        assert_eq!(budget.held(), 2);
        assert!(
            TaskEntryGuard::get(&entries, &budget, new_key())
                .await
                .is_err()
        );

        drop(unset);
        settle().await;
        assert_eq!(budget.held(), 1, "an unset entry's removal is not counted");
        let third = TaskEntryGuard::get(&entries, &budget, new_key())
            .await
            .unwrap();
        set_stalled(&third);
        assert_eq!(budget.held(), 2);

        remove_task_entry(&entries, &budget, &set_key, Removal::Ended).await;
        assert_eq!(budget.held(), 1, "the stream end's removal is not counted");
        remove_task_entry(&entries, &budget, &set_key, Removal::Ended).await;
        assert_eq!(
            budget.held(),
            1,
            "an entry already removed is counted twice"
        );
    }

    /// MF-F3 cell (d): an entry the idle timeout expired is uncounted although no one removed it,
    /// so a worker whose stalled coordinators are gone admits new tasks again.
    #[tokio::test]
    async fn f3_an_entry_the_idle_timeout_expired_is_uncounted() {
        let budget = Arc::new(TaskEntryBudget::new(TaskLimits::worker_entries(1)));
        let short = new_key();
        let entries = entries_expiring_short_for(&budget, short);
        let guard = TaskEntryGuard::get(&entries, &budget, short).await.unwrap();
        set_stalled(&guard);
        drop(guard);
        tokio::time::sleep(Duration::from_millis(50)).await;

        tokio::time::timeout(Duration::from_secs(10), async {
            while budget.held() != 0 {
                entries.run_pending_tasks().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the expired entry is never uncounted");
        assert!(
            TaskEntryGuard::get(&entries, &budget, new_key())
                .await
                .is_ok()
        );
    }

    /// MF-F3 cell (e): an entry past its idle time that the cache has not evicted yet is uncounted
    /// once when its coordinator's stream ends: `Cache::remove` returns it and the eviction
    /// listener reports it expired, two paths to one uncount. No cache call runs between the
    /// entry's creation and the removal, so nothing evicts it first; the live entry stays counted.
    #[tokio::test]
    async fn f3_an_expired_entry_the_cache_has_not_evicted_is_uncounted_once_by_the_stream_end() {
        let budget = Arc::new(TaskEntryBudget::new(TaskLimits::worker_entries(2)));
        let (live_key, expired_key) = (new_key(), new_key());
        let entries = entries_expiring_short_for(&budget, expired_key);
        let live = TaskEntryGuard::get(&entries, &budget, live_key)
            .await
            .unwrap();
        let expired = TaskEntryGuard::get(&entries, &budget, expired_key)
            .await
            .unwrap();
        set_stalled(&expired);
        drop(expired);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(budget.held(), 2, "nothing has removed an entry yet");

        remove_task_entry(&entries, &budget, &expired_key, Removal::Ended).await;
        entries.run_pending_tasks().await;

        assert_eq!(
            budget.held(),
            1,
            "the expired entry was uncounted twice, or the live one went with it"
        );
        assert!(is_cached(&entries, live_key, &live).await);
    }

    /// MF-F3 cell (f): a cap of 0 is no cap: it admits every task, as the default worker does.
    #[tokio::test]
    async fn f3_a_cap_of_zero_is_no_cap() {
        let worker = Worker::default().with_max_task_entries(0);
        let mut guards = vec![];
        for _ in 0..50 {
            guards.push(
                TaskEntryGuard::get(
                    &worker.task_data_entries,
                    &worker.task_entry_budget,
                    new_key(),
                )
                .await
                .expect("a cap of 0 refuses nothing"),
            );
        }
        assert_eq!(worker.task_entry_budget.held(), 50);
    }
}
