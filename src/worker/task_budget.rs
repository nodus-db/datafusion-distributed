//! The worker's task-entry ledgers: what a worker may hold for the tasks it was asked to run, and
//! the exact count of what it holds.
//!
//! A worker keeps one ledger (entries and bytes) per scope: the worker, the query a task belongs
//! to and, when the worker was told which request header names the owner, the owner. Every scope
//! has an optional limit on entries and one on bytes; none is set by default. A request that would
//! pass a limit is refused with a typed `ResourcesExhausted` and nothing is charged, and no entry
//! is evicted to make room: a task whose plan is set is active, and an active task is never
//! broken to admit another.
//!
//! - The ENTRY charge is taken when the cache entry is put (inside the same compute operation, so
//!   concurrent requests cannot pass a limit) and given back once, by whoever removes the entry
//!   first ([`Removal`]): the charge lives in the entry and is taken out of it.
//! - The BYTE charge is the length of the encoded plan, taken when the plan arrives, and is also a
//!   reservation in the worker's DataFusion memory pool. It lives in the task's data
//!   ([`ByteReservation`]) and is given back when the last user of that data lets go, so the pool
//!   keeps showing the memory of a task that outlived its cache entry. The length of the encoded
//!   plan is a proxy for what the task keeps (the decoded plan, the session and the task context
//!   are not measured by it).

use crate::worker::SingleWriteMultiRead;
use crate::worker::worker_service::ResultTaskData;
use datafusion::common::{DataFusionError, HashMap};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use moka::notification::RemovalCause;
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard};
use uuid::Uuid;

/// The reasons a request is refused: the message of the `ResourcesExhausted` error starts with the
/// token, then `: scope=<worker|query|owner> kind=<entries|bytes> limit=<n> held=<n> charge=<n>`
/// (the pool's token is followed by `: scope=worker kind=bytes charge=<n> reason=<the pool's>`).
/// Stable tokens for callers to match on.
pub const WORKER_TASK_ENTRIES_EXHAUSTED: &str = "worker_task_entries_exhausted";
/// See [`WORKER_TASK_ENTRIES_EXHAUSTED`]: the worker's bytes limit.
pub const WORKER_TASK_ENTRY_BYTES_EXHAUSTED: &str = "worker_task_entry_bytes_exhausted";
/// See [`WORKER_TASK_ENTRIES_EXHAUSTED`]: a query's limit, of entries or of bytes.
pub const WORKER_QUERY_TASK_LIMIT_EXCEEDED: &str = "worker_query_task_limit_exceeded";
/// See [`WORKER_TASK_ENTRIES_EXHAUSTED`]: an owner's limit, of entries or of bytes.
pub const WORKER_OWNER_TASK_LIMIT_EXCEEDED: &str = "worker_owner_task_limit_exceeded";
/// See [`WORKER_TASK_ENTRIES_EXHAUSTED`]: the worker's memory pool refused the byte charge.
pub const WORKER_MEMORY_POOL_EXHAUSTED: &str = "worker_memory_pool_exhausted";

const POOL_CONSUMER: &str = "dfd_task_entries";

/// The limits of one scope; `None` is no limit.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Limits {
    pub(crate) entries: Option<usize>,
    pub(crate) bytes: Option<usize>,
}

/// The limits of a worker, by scope.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TaskLimits {
    pub(crate) worker: Limits,
    pub(crate) query: Limits,
    pub(crate) owner: Limits,
}

impl TaskLimits {
    /// A limit of 0 is no limit.
    pub(crate) fn limit(n: usize) -> Option<usize> {
        (n != 0).then_some(n)
    }

    #[cfg(test)]
    pub(crate) fn worker_entries(n: usize) -> Self {
        Self {
            worker: Limits {
                entries: Self::limit(n),
                bytes: None,
            },
            ..Self::default()
        }
    }
}

/// Exact counters of a worker's task entries, copied at one instant under one lock. `entries` and
/// `bytes` are the ledger of the worker scope; `bytes` is the bytes whose reservation is alive,
/// which exceeds what the cache lists while a task outlives its cache entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TaskEntryStats {
    /// Entries counted now (put and not yet removed).
    pub entries: usize,
    /// Bytes of plans charged and still alive now.
    pub bytes: usize,
    /// Queries holding an entry or bytes now.
    pub queries: usize,
    /// Owners holding an entry or bytes now.
    pub owners: usize,
    /// The most entries counted at once since the worker was built.
    pub peak_entries: usize,
    /// The most bytes charged at once since the worker was built.
    pub peak_bytes: usize,
    /// Entries admitted.
    pub admitted: u64,
    /// Requests refused by the worker's entry limit.
    pub refused_entries: u64,
    /// Plans refused by the worker's bytes limit.
    pub refused_bytes: u64,
    /// Requests and plans refused by a query's limit.
    pub refused_query: u64,
    /// Requests and plans refused by an owner's limit.
    pub refused_owner: u64,
    /// Plans refused by the memory pool.
    pub refused_pool: u64,
    /// Entries removed because their coordinator's stream ended.
    pub ended: u64,
    /// Entries removed by the idle timeout: nobody ended them in time, so they were orphaned.
    pub expired: u64,
    /// Entries removed because every request that took them gave up before the plan was set.
    pub orphans_removed: u64,
    /// Entries removed because setting their plan failed.
    pub set_failed: u64,
    /// Entries removed because their task deadline passed.
    pub deadline_closed: u64,
}

/// Why an entry was removed (what its removal counts as).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Removal {
    Ended,
    Expired,
    Orphan,
    SetFailed,
    Deadline,
}

/// What an entry holds in the entry ledgers; taken out of the entry by the first to remove it.
#[derive(Debug)]
pub(crate) struct Charge {
    query: Uuid,
    owner: Option<Arc<str>>,
}

#[derive(Clone, Copy, Default)]
struct Ledger {
    entries: usize,
    bytes: usize,
}

impl Ledger {
    fn is_empty(&self) -> bool {
        self.entries == 0 && self.bytes == 0
    }
}

#[derive(Default)]
struct State {
    worker: Ledger,
    queries: HashMap<Uuid, Ledger>,
    owners: HashMap<Arc<str>, Ledger>,
    stats: TaskEntryStats,
}

#[derive(Clone, Copy)]
enum Scope {
    Worker,
    Query,
    Owner,
}

impl Scope {
    fn name(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Query => "query",
            Self::Owner => "owner",
        }
    }
}

impl State {
    fn refuse(
        &mut self,
        scope: Scope,
        kind: &'static str,
        limit: usize,
        held: usize,
        charge: usize,
    ) -> DataFusionError {
        let (token, count) = match (scope, kind) {
            (Scope::Worker, "entries") => (
                WORKER_TASK_ENTRIES_EXHAUSTED,
                &mut self.stats.refused_entries,
            ),
            (Scope::Worker, _) => (
                WORKER_TASK_ENTRY_BYTES_EXHAUSTED,
                &mut self.stats.refused_bytes,
            ),
            (Scope::Query, _) => (
                WORKER_QUERY_TASK_LIMIT_EXCEEDED,
                &mut self.stats.refused_query,
            ),
            (Scope::Owner, _) => (
                WORKER_OWNER_TASK_LIMIT_EXCEEDED,
                &mut self.stats.refused_owner,
            ),
        };
        *count += 1;
        DataFusionError::ResourcesExhausted(format!(
            "{token}: scope={} kind={kind} limit={limit} held={held} charge={charge}",
            scope.name()
        ))
    }
}

/// Takes `entries` and `bytes` out of the ledger of `key`, dropping the ledger once it is empty.
fn give_back<K: Hash + Eq>(
    ledgers: &mut HashMap<K, Ledger>,
    key: &K,
    entries: usize,
    bytes: usize,
) {
    if let Some(ledger) = ledgers.get_mut(key) {
        ledger.entries = ledger.entries.saturating_sub(entries);
        ledger.bytes = ledger.bytes.saturating_sub(bytes);
        if ledger.is_empty() {
            ledgers.remove(key);
        }
    }
}

/// The worker's ledgers and their limits (see the module doc). Exact: every number is kept here
/// under one lock, never read from the cache, whose `entry_count` lags its writes.
pub(crate) struct TaskEntryBudget {
    limits: TaskLimits,
    state: Mutex<State>,
}

impl TaskEntryBudget {
    pub(crate) fn new(limits: TaskLimits) -> Self {
        Self {
            limits,
            state: Mutex::new(State::default()),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The entries counted now.
    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        self.state().worker.entries
    }

    pub(crate) fn stats(&self) -> TaskEntryStats {
        let state = self.state();
        TaskEntryStats {
            entries: state.worker.entries,
            bytes: state.worker.bytes,
            queries: state.queries.len(),
            owners: state.owners.len(),
            ..state.stats
        }
    }

    /// Refuses when adding `entries` and `bytes` to `ledger` would pass the limit of `scope`.
    fn admit(
        &self,
        state: &mut State,
        scope: Scope,
        ledger: Ledger,
        entries: usize,
        bytes: usize,
    ) -> Result<(), DataFusionError> {
        let limits = match scope {
            Scope::Worker => self.limits.worker,
            Scope::Query => self.limits.query,
            Scope::Owner => self.limits.owner,
        };
        if let Some(limit) = limits
            .entries
            .filter(|limit| entries > 0 && ledger.entries + entries > *limit)
        {
            return Err(state.refuse(scope, "entries", limit, ledger.entries, entries));
        }
        if let Some(limit) = limits
            .bytes
            .filter(|limit| bytes > 0 && ledger.bytes + bytes > *limit)
        {
            return Err(state.refuse(scope, "bytes", limit, ledger.bytes, bytes));
        }
        Ok(())
    }

    /// Counts one more entry of `query` against the worker's and the query's limits.
    pub(crate) fn acquire(&self, query: Uuid) -> Result<Charge, DataFusionError> {
        let mut state = self.state();
        let worker = state.worker;
        self.admit(&mut state, Scope::Worker, worker, 1, 0)?;
        let of_query = state.queries.get(&query).copied().unwrap_or_default();
        self.admit(&mut state, Scope::Query, of_query, 1, 0)?;
        state.worker.entries += 1;
        state.queries.entry(query).or_default().entries += 1;
        state.stats.admitted += 1;
        state.stats.peak_entries = state.stats.peak_entries.max(state.worker.entries);
        Ok(Charge { query, owner: None })
    }

    /// Charges what the plan of `entry` brings: the entry joins `owner` (if it has none yet) and
    /// `bytes` go to the worker, the query and the owner and are reserved in `pool`. All limits are
    /// checked before anything is charged, so a refusal leaves every ledger and the pool as they
    /// were. Returns the reservation (none for 0 bytes), to be kept for as long as the task's data
    /// lives. Fails if the entry was already removed.
    pub(crate) fn adopt(
        self: &Arc<Self>,
        entry: &SingleWriteMultiRead<ResultTaskData>,
        owner: Option<&Arc<str>>,
        bytes: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<Arc<ByteReservation>>, DataFusionError> {
        let mut slot = entry.lock_charge();
        let Some(charge) = slot.as_mut() else {
            return Err(DataFusionError::Execution(
                "the task entry was removed before its plan was set".to_string(),
            ));
        };
        let joining = owner.filter(|_| charge.owner.is_none());
        let mut state = self.state();
        if let Some(owner) = joining {
            let of_owner = state.owners.get(owner).copied().unwrap_or_default();
            self.admit(&mut state, Scope::Owner, of_owner, 1, 0)?;
        }
        let owner = joining.or(charge.owner.as_ref()).cloned();
        if bytes > 0 {
            let worker = state.worker;
            self.admit(&mut state, Scope::Worker, worker, 0, bytes)?;
            let of_query = state
                .queries
                .get(&charge.query)
                .copied()
                .unwrap_or_default();
            self.admit(&mut state, Scope::Query, of_query, 0, bytes)?;
            if let Some(owner) = &owner {
                let of_owner = state.owners.get(owner).copied().unwrap_or_default();
                // The owner's entry (if it joins now) is already checked above; bytes only here.
                self.admit(&mut state, Scope::Owner, of_owner, 0, bytes)?;
            }
        }
        let reservation = if bytes > 0 {
            let reservation = MemoryConsumer::new(POOL_CONSUMER).register(pool);
            if let Err(error) = reservation.try_grow(bytes) {
                state.stats.refused_pool += 1;
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "{WORKER_MEMORY_POOL_EXHAUSTED}: scope=worker kind=bytes charge={bytes} reason={error}"
                )));
            }
            Some(reservation)
        } else {
            None
        };
        if let Some(owner) = joining {
            state.owners.entry(Arc::clone(owner)).or_default().entries += 1;
            charge.owner = Some(Arc::clone(owner));
        }
        let Some(reservation) = reservation else {
            return Ok(None);
        };
        state.worker.bytes += bytes;
        state.queries.entry(charge.query).or_default().bytes += bytes;
        if let Some(owner) = &owner {
            state.owners.entry(Arc::clone(owner)).or_default().bytes += bytes;
        }
        state.stats.peak_bytes = state.stats.peak_bytes.max(state.worker.bytes);
        Ok(Some(Arc::new(ByteReservation {
            budget: Arc::clone(self),
            query: charge.query,
            owner,
            bytes,
            reservation: Some(reservation),
        })))
    }

    /// Gives back the entry charge of `entry`, if nothing did yet; `cause` is counted only by the
    /// one that did.
    pub(crate) fn uncount(&self, entry: &SingleWriteMultiRead<ResultTaskData>, cause: Removal) {
        let Some(charge) = entry.take_charge() else {
            return;
        };
        let mut state = self.state();
        state.worker.entries = state.worker.entries.saturating_sub(1);
        give_back(&mut state.queries, &charge.query, 1, 0);
        if let Some(owner) = &charge.owner {
            give_back(&mut state.owners, owner, 1, 0);
        }
        let count = match cause {
            Removal::Ended => &mut state.stats.ended,
            Removal::Expired => &mut state.stats.expired,
            Removal::Orphan => &mut state.stats.orphans_removed,
            Removal::SetFailed => &mut state.stats.set_failed,
            Removal::Deadline => &mut state.stats.deadline_closed,
        };
        *count += 1;
    }

    /// The cache's eviction listener: an entry that the idle timeout expired leaves the count. The
    /// other removals uncount where they remove.
    pub(crate) fn uncount_on_expiry(
        &self,
        entry: &SingleWriteMultiRead<ResultTaskData>,
        cause: RemovalCause,
    ) {
        if cause == RemovalCause::Expired {
            self.uncount(entry, Removal::Expired);
        }
    }
}

/// The bytes charged for one task's plan: released from the ledgers and from the memory pool when
/// the last user of the task's data drops it.
pub(crate) struct ByteReservation {
    budget: Arc<TaskEntryBudget>,
    query: Uuid,
    owner: Option<Arc<str>>,
    bytes: usize,
    reservation: Option<MemoryReservation>,
}

impl fmt::Debug for ByteReservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ByteReservation")
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl Drop for ByteReservation {
    fn drop(&mut self) {
        // The pool first, so the ledgers never count less than the pool holds: an admission the
        // ledgers pass is never refused by the pool for bytes this task is still giving back.
        drop(self.reservation.take());
        let mut state = self.budget.state();
        state.worker.bytes = state.worker.bytes.saturating_sub(self.bytes);
        give_back(&mut state.queries, &self.query, 0, self.bytes);
        if let Some(owner) = &self.owner {
            give_back(&mut state.owners, owner, 0, self.bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::task_data::TaskDataMetrics;
    use crate::worker::worker_service::{TaskEntryGuard, new_task_data_entries, remove_task_entry};
    use crate::{CoordinatorToWorkerMsg, MaybeEncoded, SetPlanRequest, TaskData, Worker};
    use crate::{TaskKey, WorkerToCoordinatorMsg};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::Result;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use futures::StreamExt;
    use futures::channel::mpsc::UnboundedSender;
    use futures::stream::BoxStream;
    use http::{HeaderMap, HeaderValue};
    use std::sync::{OnceLock, Weak};
    use std::task::Poll;
    use std::time::Duration;
    use url::Url;

    fn key(query: Uuid, stage: usize) -> TaskKey {
        TaskKey {
            query_id: query,
            stage_id: stage,
            task_number: 0,
        }
    }

    async fn get(worker: &Worker, key: TaskKey) -> Result<TaskEntryGuard> {
        TaskEntryGuard::get(&worker.task_data_entries, &worker.task_entry_budget, key).await
    }

    /// The reason of a refusal, failing the cell if the request was admitted or failed otherwise.
    fn refusal<T>(outcome: Result<T>) -> String {
        match outcome {
            Err(error) => match error.find_root() {
                DataFusionError::ResourcesExhausted(reason) => reason.clone(),
                other => panic!("the refusal is not typed ResourcesExhausted: {other}"),
            },
            Ok(_) => panic!("the request was admitted past a limit"),
        }
    }

    fn pool_of(worker: &Worker) -> Arc<dyn MemoryPool> {
        Arc::clone(&worker.runtime.memory_pool)
    }

    fn plan() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(Schema::empty())))
    }

    /// The plan as a gRPC request carries it: encoded.
    fn encoded_plan() -> Vec<u8> {
        let ctx = SessionContext::new().task_ctx();
        let encoded = MaybeEncoded::Decoded(plan()).encode(&ctx).unwrap();
        assert!(!encoded.is_empty());
        encoded
    }

    /// A coordinator's side of one task: its stream to the worker (ended by dropping it) and the
    /// worker's answer stream.
    struct Coordinator {
        tx: UnboundedSender<Result<CoordinatorToWorkerMsg>>,
        _out: BoxStream<'static, Result<WorkerToCoordinatorMsg>>,
    }

    fn request(key: TaskKey, plan: MaybeEncoded<Arc<dyn ExecutionPlan>>) -> SetPlanRequest {
        SetPlanRequest {
            task_key: key,
            task_count: 1,
            plan,
            work_unit_feed_declarations: vec![],
            target_worker_url: Url::parse("http://localhost:0").unwrap(),
            query_start_time_ns: 0,
        }
    }

    async fn open(
        worker: &Worker,
        headers: HeaderMap,
        key: TaskKey,
        plan: MaybeEncoded<Arc<dyn ExecutionPlan>>,
    ) -> Result<Coordinator> {
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let request = request(key, plan);
        let out = worker
            .coordinator_channel(headers, request, rx.boxed())
            .await?;
        Ok(Coordinator { tx, _out: out })
    }

    /// Waits until the worker's ledgers are back at zero (the removals run in background tasks),
    /// then checks the pool and the per-query and per-owner ledgers are empty too.
    async fn settled(worker: &Worker) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let stats = worker.task_entry_stats();
                if stats.entries == 0 && stats.bytes == 0 {
                    break;
                }
                worker.task_data_entries.run_pending_tasks().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the ledgers never returned to zero");
        let stats = worker.task_entry_stats();
        assert_eq!((stats.queries, stats.owners), (0, 0), "a ledger is left");
        assert_eq!(
            worker.runtime.memory_pool.reserved(),
            0,
            "the pool holds a task"
        );
    }

    /// B1: a query's limit refuses its next task and admits another query's.
    #[tokio::test]
    async fn b1_a_query_limit_refuses_its_next_task_and_admits_another_query() {
        let worker = Worker::default().with_max_task_entries_per_query(3);
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let mut guards = vec![];
        for stage in 1..=3 {
            guards.push(get(&worker, key(a, stage)).await.unwrap());
        }
        let reason = refusal(get(&worker, key(a, 4)).await);
        assert!(
            reason.starts_with(&format!(
                "{WORKER_QUERY_TASK_LIMIT_EXCEEDED}: scope=query kind=entries limit=3 held=3"
            )),
            "{reason}"
        );
        for stage in 1..=3 {
            guards.push(get(&worker, key(b, stage)).await.unwrap());
        }
        let stats = worker.task_entry_stats();
        assert_eq!(
            (
                stats.entries,
                stats.queries,
                stats.admitted,
                stats.refused_query
            ),
            (6, 2, 6, 1)
        );

        for stage in 1..=3 {
            let (entries, budget) = (&worker.task_data_entries, &worker.task_entry_budget);
            remove_task_entry(entries, budget, &key(a, stage), Removal::Ended).await;
        }
        let stats = worker.task_entry_stats();
        assert_eq!((stats.entries, stats.queries, stats.ended), (3, 1, 3));
        guards.push(get(&worker, key(a, 5)).await.unwrap());
    }

    /// B2: an owner's limit refuses the task that would pass it, admits another owner's and a
    /// task with no owner, and makes room again when the owner's entries are given back.
    #[tokio::test]
    async fn b2_an_owner_limit_refuses_its_next_task_and_admits_another_owner() {
        let worker = Worker::default().with_max_task_entries_per_owner(2);
        let (budget, pool) = (&worker.task_entry_budget, pool_of(&worker));
        let (t1, t2): (Arc<str>, Arc<str>) = (Arc::from("t1"), Arc::from("t2"));
        let mut guards = vec![];
        for _ in 0..5 {
            guards.push(get(&worker, key(Uuid::new_v4(), 1)).await.unwrap());
        }
        budget.adopt(&guards[0].entry, Some(&t1), 0, &pool).unwrap();
        budget.adopt(&guards[1].entry, Some(&t1), 0, &pool).unwrap();
        let reason = refusal(budget.adopt(&guards[2].entry, Some(&t1), 0, &pool));
        assert!(
            reason.starts_with(&format!(
                "{WORKER_OWNER_TASK_LIMIT_EXCEEDED}: scope=owner kind=entries limit=2 held=2"
            )),
            "{reason}"
        );
        budget.adopt(&guards[2].entry, Some(&t2), 0, &pool).unwrap();
        budget.adopt(&guards[3].entry, None, 0, &pool).unwrap();
        let stats = worker.task_entry_stats();
        assert_eq!((stats.owners, stats.refused_owner), (2, 1));

        budget.uncount(&guards[0].entry, Removal::Ended);
        budget.uncount(&guards[1].entry, Removal::Ended);
        assert_eq!(
            worker.task_entry_stats().owners,
            1,
            "only t2 still has a ledger"
        );
        budget.adopt(&guards[4].entry, Some(&t1), 0, &pool).unwrap();
    }

    /// B3: the bytes limit refuses the plan that would pass it, and a refusal charges nothing: no
    /// ledger and not the pool changes except the refusal counter.
    #[tokio::test]
    async fn b3_the_bytes_limit_refuses_the_plan_that_passes_it_and_charges_nothing() {
        let worker = Worker::default().with_max_task_entry_bytes(1000);
        let (budget, pool) = (&worker.task_entry_budget, pool_of(&worker));
        let mut guards = vec![];
        for _ in 0..3 {
            guards.push(get(&worker, key(Uuid::new_v4(), 1)).await.unwrap());
        }
        let first = budget.adopt(&guards[0].entry, None, 400, &pool).unwrap();
        let second = budget.adopt(&guards[1].entry, None, 400, &pool).unwrap();
        let before = worker.task_entry_stats();
        assert_eq!((before.bytes, pool.reserved()), (800, 800));

        let reason = refusal(budget.adopt(&guards[2].entry, None, 400, &pool));
        assert!(
            reason.starts_with(&format!(
                "{WORKER_TASK_ENTRY_BYTES_EXHAUSTED}: scope=worker kind=bytes limit=1000 held=800 charge=400"
            )),
            "{reason}"
        );
        let after = worker.task_entry_stats();
        assert_eq!(
            after,
            TaskEntryStats {
                refused_bytes: before.refused_bytes + 1,
                ..before
            },
            "the refusal changed a ledger"
        );
        assert_eq!(pool.reserved(), 800, "the refusal changed the pool");

        drop(first);
        assert_eq!(
            (worker.task_entry_stats().bytes, pool.reserved()),
            (400, 400)
        );
        drop(second);
        assert_eq!((worker.task_entry_stats().bytes, pool.reserved()), (0, 0));
        assert_eq!(
            worker.task_entry_stats().entries,
            3,
            "the entries stay counted"
        );
    }

    /// B4: a memory pool that refuses the reservation refuses the plan, with its own reason, and
    /// nothing is left charged.
    #[tokio::test]
    async fn b4_a_pool_that_refuses_refuses_the_plan_and_nothing_is_left_charged() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .unwrap();
        let worker = Worker::default().with_runtime_env(runtime);
        let budget = &worker.task_entry_budget;
        let first_guard = get(&worker, key(Uuid::new_v4(), 1)).await.unwrap();
        let second_guard = get(&worker, key(Uuid::new_v4(), 1)).await.unwrap();
        let first = budget.adopt(&first_guard.entry, None, 600, &pool).unwrap();

        let reason = refusal(budget.adopt(&second_guard.entry, None, 600, &pool));
        assert!(reason.starts_with(WORKER_MEMORY_POOL_EXHAUSTED), "{reason}");
        let stats = worker.task_entry_stats();
        assert_eq!(
            (stats.bytes, stats.refused_pool, pool.reserved()),
            (600, 1, 600)
        );
        drop(first);
        assert_eq!((worker.task_entry_stats().bytes, pool.reserved()), (0, 0));
    }

    /// B5: an entry is given back once, whichever removal comes first (the idle timeout's or the
    /// stream end's, in both orders), and its bytes stay charged until its data is dropped.
    #[tokio::test]
    async fn b5_an_entry_is_given_back_once_by_whichever_removal_comes_first() {
        let worker = Worker::default();
        let (budget, pool) = (&worker.task_entry_budget, pool_of(&worker));
        let a = get(&worker, key(Uuid::new_v4(), 1)).await.unwrap();
        let b = get(&worker, key(Uuid::new_v4(), 1)).await.unwrap();
        let owner: Arc<str> = Arc::from("t1");
        let reservation_a = budget.adopt(&a.entry, Some(&owner), 100, &pool).unwrap();
        let reservation_b = budget.adopt(&b.entry, Some(&owner), 100, &pool).unwrap();

        budget.uncount(&a.entry, Removal::Expired);
        budget.uncount(&a.entry, Removal::Ended);
        budget.uncount(&b.entry, Removal::Ended);
        budget.uncount(&b.entry, Removal::Expired);
        let stats = worker.task_entry_stats();
        assert_eq!((stats.entries, stats.expired, stats.ended), (0, 1, 1));
        assert_eq!(
            (stats.bytes, pool.reserved()),
            (200, 200),
            "the data is alive"
        );

        drop(reservation_a);
        drop(reservation_b);
        let stats = worker.task_entry_stats();
        assert_eq!((stats.bytes, stats.queries, stats.owners), (0, 0, 0));
        assert_eq!(pool.reserved(), 0);
    }

    /// W1: a task whose coordinator's stream ends leaves every ledger and the pool at zero.
    #[tokio::test]
    async fn w1_a_task_whose_coordinator_ends_leaves_every_ledger_at_zero() {
        let worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        let encoded = encoded_plan();
        let len = encoded.len();
        let coordinator = open(
            &worker,
            HeaderMap::new(),
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Encoded(encoded),
        )
        .await
        .unwrap();
        let live = worker.task_entry_stats();
        assert_eq!((live.entries, live.bytes), (1, len));
        assert_eq!(worker.runtime.memory_pool.reserved(), len);

        drop(coordinator);
        settled(&worker).await;
        let done = worker.task_entry_stats();
        assert_eq!((done.ended, done.peak_bytes), (1, len));
    }

    /// W2: a plan that cannot be set leaves no task behind: the entry is removed before the error
    /// returns, and what the plan was charged is given back. Two ways to fail: a plan that does not
    /// decode, and a plan the bytes limit refuses.
    #[tokio::test]
    async fn w2_a_plan_that_cannot_be_set_leaves_no_task_behind() {
        let worker = Worker::default().with_max_task_entry_bytes(10);
        let garbage = MaybeEncoded::Encoded(vec![0xff; 8]);
        let Err(error) = open(&worker, HeaderMap::new(), key(Uuid::new_v4(), 1), garbage).await
        else {
            panic!("a plan that does not decode was set");
        };
        assert!(
            !matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
            "the decode failure is typed as a refusal: {error}"
        );
        let mut bytes = encoded_plan();
        bytes.extend([0_u8; 64]);
        let too_big = MaybeEncoded::Encoded(bytes);
        let reason =
            refusal(open(&worker, HeaderMap::new(), key(Uuid::new_v4(), 1), too_big).await);
        assert!(
            reason.starts_with(WORKER_TASK_ENTRY_BYTES_EXHAUSTED),
            "{reason}"
        );

        settled(&worker).await;
        let stats = worker.task_entry_stats();
        assert_eq!(
            (stats.entries, stats.set_failed, stats.refused_bytes),
            (0, 2, 1)
        );
    }

    /// W3: mass cancellation. 50 requests that took an entry and went away before the plan was
    /// set, and 50 coordinators that set it and then went away: every ledger and the pool at zero.
    #[tokio::test]
    async fn w3_mass_cancellation_leaves_every_ledger_at_zero() {
        let worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        let encoded = encoded_plan();
        let mut unset = vec![];
        let mut coordinators = vec![];
        for _ in 0..50 {
            unset.push(get(&worker, key(Uuid::new_v4(), 1)).await.unwrap());
            coordinators.push(
                open(
                    &worker,
                    HeaderMap::new(),
                    key(Uuid::new_v4(), 1),
                    MaybeEncoded::Encoded(encoded.clone()),
                )
                .await
                .unwrap(),
            );
        }
        let live = worker.task_entry_stats();
        assert_eq!((live.entries, live.bytes), (100, 50 * encoded.len()));

        drop(unset);
        drop(coordinators);
        settled(&worker).await;
        let done = worker.task_entry_stats();
        assert_eq!(
            (done.admitted, done.orphans_removed, done.ended),
            (100, 50, 50)
        );
    }

    /// W4: a coordinator that stays connected and silent loses its task at the worker's deadline,
    /// and what the task held is given back, though the coordinator never ended its stream.
    #[tokio::test]
    async fn w4_a_silent_coordinator_loses_its_task_at_the_deadline() {
        let worker = Worker::default().with_task_entry_deadline(Duration::from_millis(100));
        let coordinator = open(
            &worker,
            HeaderMap::new(),
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Encoded(encoded_plan()),
        )
        .await
        .unwrap();
        settled(&worker).await;
        let stats = worker.task_entry_stats();
        assert_eq!((stats.deadline_closed, stats.ended), (1, 0));
        drop(coordinator);
    }

    /// W5: a coordinator whose stream fails ends its task as one whose stream ends.
    #[tokio::test]
    async fn w5_a_coordinator_whose_stream_fails_ends_its_task() {
        let worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        let coordinator = open(
            &worker,
            HeaderMap::new(),
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Encoded(encoded_plan()),
        )
        .await
        .unwrap();
        coordinator
            .tx
            .unbounded_send(Err(DataFusionError::Execution(
                "the coordinator failed".into(),
            )))
            .unwrap();
        settled(&worker).await;
        assert_eq!(worker.task_entry_stats().ended, 1);
        drop(coordinator);
    }

    /// The two big owners of a worker, weakly: what a freed worker leaves nothing of.
    struct Weaks {
        runtime: Weak<RuntimeEnv>,
        budget: Weak<TaskEntryBudget>,
    }

    impl Weaks {
        fn of(worker: &Worker) -> Self {
            Self {
                runtime: Arc::downgrade(&worker.runtime),
                budget: Arc::downgrade(&worker.task_entry_budget),
            }
        }

        fn freed(&self) -> bool {
            self.runtime.upgrade().is_none() && self.budget.upgrade().is_none()
        }

        /// Waits until both are gone; fails the cell if they never are.
        async fn assert_freed(&self, what: &str) {
            let freed = tokio::time::timeout(Duration::from_secs(10), async {
                while !self.freed() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            assert!(freed.is_ok(), "{what}: the worker is still held");
        }
    }

    /// W9: a worker whose task ended is freed with its last handle: its runtime and its budget
    /// have no owner left (the task's data does not keep the worker alive through the cache).
    #[tokio::test]
    async fn w9_a_worker_and_its_coordinator_dropped_leave_nothing_held() {
        let worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        let weaks = Weaks::of(&worker);
        let coordinator = open(
            &worker,
            HeaderMap::new(),
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Encoded(encoded_plan()),
        )
        .await
        .unwrap();
        drop(coordinator);
        settled(&worker).await;
        drop(worker);
        weaks.assert_freed("after the coordinator ended").await;
    }

    /// W10: the worker handle dropped FIRST, the coordinator left connected and silent: the
    /// worker is freed when the deadline ends the task.
    #[tokio::test]
    async fn w10_a_worker_dropped_under_a_silent_coordinator_is_freed_at_the_deadline() {
        let worker = Worker::default().with_task_entry_deadline(Duration::from_millis(100));
        let weaks = Weaks::of(&worker);
        let coordinator = open(
            &worker,
            HeaderMap::new(),
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Encoded(encoded_plan()),
        )
        .await
        .unwrap();
        drop(worker);
        weaks.assert_freed("at the deadline").await;
        drop(coordinator);
    }

    /// W11: the task that was to remove the entry panics. The entry stays in the cache, and the
    /// worker is still freed with its last handle: the cached task data holds no strong worker.
    #[tokio::test]
    async fn w11_a_panic_of_the_removing_task_leaves_nothing_held_after_the_worker_drops() {
        let worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        let weaks = Weaks::of(&worker);
        let panicking =
            futures::stream::poll_fn(|_| -> Poll<Option<Result<CoordinatorToWorkerMsg>>> {
                panic!("the coordinator's stream panics")
            });
        let answers = worker
            .coordinator_channel(
                HeaderMap::new(),
                request(
                    key(Uuid::new_v4(), 1),
                    MaybeEncoded::Encoded(encoded_plan()),
                ),
                panicking.boxed(),
            )
            .await
            .unwrap();
        // Let the task run into its panic, then drop every handle.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            worker.task_entry_stats().entries,
            1,
            "the panicked task removed nothing"
        );
        drop(answers);
        drop(worker);
        weaks.assert_freed("after the task panicked").await;
    }

    /// W12: the runtime shuts down under a live task, so no task ever removes the entry; the worker
    /// is still freed with its last handle.
    #[test]
    fn w12_a_runtime_that_shuts_down_under_a_live_task_leaves_nothing_held() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        let weaks = Weaks::of(&worker);
        let coordinator = runtime
            .block_on(open(
                &worker,
                HeaderMap::new(),
                key(Uuid::new_v4(), 1),
                MaybeEncoded::Encoded(encoded_plan()),
            ))
            .unwrap();
        drop(runtime);
        drop(coordinator);
        drop(worker);
        let waited = std::time::Instant::now();
        while !weaks.freed() {
            assert!(
                waited.elapsed() < Duration::from_secs(10),
                "the worker is still held after its runtime shut down"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// W13: a removed entry gives its task's bytes back at once, while something else still holds
    /// the entry (moka keeps a removed value in its op logs until its next housekeeping pass, which
    /// only another cache operation runs): no housekeeping, no wait.
    #[tokio::test]
    async fn w13_a_removed_entry_gives_its_bytes_back_while_it_is_still_held() {
        const BYTES: usize = 100;
        let worker = Worker::default();
        let task = key(Uuid::new_v4(), 1);
        let guard = get(&worker, task).await.unwrap();
        let reservation = worker
            .task_entry_budget
            .adopt(&guard.entry, None, BYTES, &pool_of(&worker))
            .unwrap();
        let task_data = TaskData {
            task_ctx: SessionContext::new().task_ctx(),
            base_plan: plan(),
            final_plan: Arc::new(OnceLock::new()),
            metrics_tx: Arc::new(std::sync::Mutex::new(None)),
            task_data_metrics: Arc::new(TaskDataMetrics::new(0)),
            reservation,
        };
        guard.entry.write(Ok(task_data)).unwrap();
        let held = Arc::clone(&guard.entry);
        drop(guard);
        assert_eq!(worker.task_entry_stats().bytes, BYTES);
        assert_eq!(worker.runtime.memory_pool.reserved(), BYTES);

        let (entries, budget) = (&worker.task_data_entries, &worker.task_entry_budget);
        remove_task_entry(entries, budget, &task, Removal::Ended).await;
        let stats = worker.task_entry_stats();
        assert_eq!((stats.entries, stats.bytes, stats.ended), (0, 0, 1));
        assert_eq!(
            worker.runtime.memory_pool.reserved(),
            0,
            "the held entry kept the task's bytes"
        );
        assert!(!held.is_set(), "the held entry kept the task's data");
    }

    /// W6: continuous load. Rounds of concurrent statements of several stages each, a third of them
    /// ending, a third failing and a third with a plan that cannot be set, against a worker limit
    /// below the round's demand. At every round the entries stay within the limit and every ledger
    /// and the pool end at zero; every attempt is admitted or refused.
    #[tokio::test]
    async fn w6_continuous_load_stays_within_the_limits_and_ends_at_zero() {
        const ROUNDS: usize = 20;
        const STATEMENTS: usize = 6;
        const STAGES: usize = 3;
        const LIMIT: usize = 10;
        let worker = Worker::default()
            .with_max_task_entries(LIMIT)
            .with_max_task_entry_bytes(1 << 20);
        let encoded = encoded_plan();
        for _ in 0..ROUNDS {
            let queries: Vec<Uuid> = (0..STATEMENTS).map(|_| Uuid::new_v4()).collect();
            let calls = (0..STATEMENTS)
                .flat_map(|statement| (1..=STAGES).map(move |stage| (statement, stage)))
                .map(|(statement, stage)| {
                    let (worker, queries) = (&worker, &queries);
                    let bytes = if statement % 3 == 2 {
                        vec![0xff; 8]
                    } else {
                        encoded.clone()
                    };
                    async move {
                        let request = key(queries[statement], stage);
                        let plan = MaybeEncoded::Encoded(bytes);
                        (
                            statement,
                            open(worker, HeaderMap::new(), request, plan).await,
                        )
                    }
                });
            let opened = futures::future::join_all(calls).await;
            assert!(
                worker.task_entry_stats().entries <= LIMIT,
                "the entries passed the limit"
            );
            let mut held = vec![];
            for (statement, outcome) in opened {
                if let Ok(coordinator) = outcome {
                    if statement % 3 == 1 {
                        let failure = DataFusionError::Execution("the coordinator failed".into());
                        coordinator.tx.unbounded_send(Err(failure)).unwrap();
                    }
                    held.push(coordinator);
                }
            }
            drop(held);
            settled(&worker).await;
        }
        let stats = worker.task_entry_stats();
        let attempts = (ROUNDS * STATEMENTS * STAGES) as u64;
        assert_eq!(
            stats.admitted + stats.refused_entries + stats.refused_query,
            attempts,
            "an attempt was neither admitted nor refused"
        );
        assert_eq!(stats.admitted, stats.ended + stats.set_failed);
        assert!(
            stats.refused_entries > 0,
            "the load never reached the limit"
        );
        assert!(stats.peak_entries <= LIMIT);
    }

    /// W7: an entry the idle timeout dropped while its coordinator's stream is open leaves the
    /// entry count at once, but its bytes stay charged until the stream ends (the data is alive).
    #[tokio::test]
    async fn w7_an_entry_dropped_by_the_idle_timeout_keeps_its_bytes_until_the_stream_ends() {
        let mut worker = Worker::default().with_max_task_entry_bytes(1 << 20);
        worker.task_data_entries = Arc::new(new_task_data_entries(
            &worker.task_entry_budget,
            Duration::from_millis(50),
        ));
        let encoded = encoded_plan();
        let len = encoded.len();
        let coordinator = open(
            &worker,
            HeaderMap::new(),
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Encoded(encoded),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while worker.task_entry_stats().entries != 0 {
                worker.task_data_entries.run_pending_tasks().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the idle timeout never dropped the entry");
        let stats = worker.task_entry_stats();
        assert_eq!((stats.expired, stats.bytes), (1, len));
        assert_eq!(worker.runtime.memory_pool.reserved(), len);

        drop(coordinator);
        settled(&worker).await;
    }

    /// W8: the owner of a task is read from the header the worker names, and the owner's limit
    /// refuses the task past it; a task without the header is not bounded by it.
    #[tokio::test]
    async fn w8_the_owner_header_names_the_owner_whose_limit_applies() {
        let worker = Worker::default()
            .with_task_owner_header("x-test-owner")
            .with_max_task_entries_per_owner(2);
        let mut owned = HeaderMap::new();
        owned.insert("x-test-owner", HeaderValue::from_static("t1"));
        let mut coordinators = vec![];
        for _ in 0..2 {
            let request = key(Uuid::new_v4(), 1);
            let plan = MaybeEncoded::Decoded(plan());
            coordinators.push(open(&worker, owned.clone(), request, plan).await.unwrap());
        }
        let third = open(
            &worker,
            owned,
            key(Uuid::new_v4(), 1),
            MaybeEncoded::Decoded(plan()),
        )
        .await;
        let reason = refusal(third);
        assert!(
            reason.starts_with(WORKER_OWNER_TASK_LIMIT_EXCEEDED),
            "{reason}"
        );
        for _ in 0..3 {
            let request = key(Uuid::new_v4(), 1);
            let plan = MaybeEncoded::Decoded(plan());
            let unowned = open(&worker, HeaderMap::new(), request, plan).await;
            coordinators.push(unowned.unwrap());
        }
        let stats = worker.task_entry_stats();
        assert_eq!(
            (stats.entries, stats.owners, stats.refused_owner),
            (5, 1, 1)
        );
        drop(coordinators);
        settled(&worker).await;
    }
}
