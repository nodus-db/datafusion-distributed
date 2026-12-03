use crate::MaybeEncoded;
use crate::common::TreeNodeExt;
use crate::events::{WorkerPlanRewriteEvent, WorkerPlanRewriteHandlers};
use crate::execution_plans::SamplerExec;
use crate::protocol::{LocalWorkerContext, LocalWorkerRef};
use crate::work_unit_feed::{RemoteWorkUnitFeedRegistry, set_work_unit_received_time};
use crate::worker::task_budget::Removal;
use crate::worker::task_data::TaskDataMetrics;
use crate::worker::worker_service::{TaskEntryGuard, remove_task_entry};
use crate::{
    BroadcastExec, CoordinatorToWorkerMsg, DistributedConfig, DistributedExt,
    DistributedTaskContext, SetPlanRequest, TaskData, TaskMetrics, Worker, WorkerQueryContext,
    WorkerToCoordinatorMsg,
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, HashSet, Result, exec_datafusion_err};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::prelude::SessionConfig;
use futures::stream::{BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::HeaderMap;
use std::sync::{Arc, OnceLock};
use tokio::sync::oneshot;
use tokio::sync::oneshot::Sender;

impl Worker {
    pub async fn coordinator_channel(
        &self,
        headers: HeaderMap,
        request: SetPlanRequest,
        stream: BoxStream<'static, Result<CoordinatorToWorkerMsg>>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        let key = request.task_key;
        let owner = self.task_owner(&headers);
        // What the plan costs the worker's ledgers: its encoded length (a plan passed in-process,
        // never encoded, costs nothing).
        let plan_bytes = match &request.plan {
            MaybeEncoded::Encoded(encoded) => encoded.len(),
            MaybeEncoded::Decoded(_) => 0,
        };

        // The coordinator can go away while the plan is being set (its query failed or was
        // cancelled); the guard then removes the entry it never wrote.
        let entry =
            TaskEntryGuard::get(&self.task_data_entries, &self.task_entry_budget, key).await?;

        let mut remote_work_unit_feed_registry = RemoteWorkUnitFeedRegistry::default();
        for decl in request.work_unit_feed_declarations {
            remote_work_unit_feed_registry.add(decl.id, decl.partitions);
        }

        let (metrics_tx, metrics_rx) = oneshot::channel();
        let mut load_info_rxs = vec![];
        let mut added_by_rewrite = None;

        let task_data = || async {
            // Charged first: a plan the limits or the memory pool refuse is never decoded. The
            // reservation lives in the task's data, so the pool shows what the task still holds.
            let reservation = self.task_entry_budget.adopt(
                &entry.entry,
                owner.as_ref(),
                plan_bytes,
                &self.runtime.memory_pool,
            )?;
            let mut cfg = SessionConfig::default()
                .with_extension(Arc::new(remote_work_unit_feed_registry.receivers))
                .with_extension(Arc::new(DistributedTaskContext {
                    task_index: request.task_key.task_number,
                    task_count: request.task_count,
                }))
                .with_extension(Arc::new(LocalWorkerContext {
                    // Weak side: the task's data holds this context and the cache holds the task's
                    // data, so a strong worker here would be a cycle (see [WeakWorker]).
                    local_worker: LocalWorkerRef::Weak(self.downgrade()),
                    self_url: request.target_worker_url,
                }))
                .with_distributed_option_extension_from_headers::<DistributedConfig>(&headers)?;

            let d_cfg = DistributedConfig::from_config_options(cfg.options())?;
            let shuffle_batch_size = d_cfg.shuffle_batch_size;
            let collect_metrics = d_cfg.collect_metrics;
            if shuffle_batch_size != 0 {
                cfg = cfg.with_batch_size(shuffle_batch_size);
            }

            let session_state = self
                .session_builder
                .build_session_state(WorkerQueryContext {
                    builder: SessionStateBuilder::new()
                        .with_default_features()
                        .with_config(cfg)
                        .with_runtime_env(Arc::clone(&self.runtime)),
                    headers,
                })
                .await?;

            let task_ctx = session_state.task_ctx();
            let plan = request.plan.decode(&task_ctx)?;
            let d_ctx = DistributedTaskContext {
                task_index: key.task_number,
                task_count: request.task_count,
            };
            let decoded = collect_metrics.then(|| pre_order(&plan, d_ctx));

            let ev = WorkerPlanRewriteEvent {
                plan,
                session_config: session_state.config(),
            };
            let plan = WorkerPlanRewriteHandlers::handle(ev)?.plan;
            if let Some(decoded) = decoded {
                added_by_rewrite = nodes_added_by_rewrite(&decoded, &pre_order(&plan, d_ctx));
            }
            load_info_rxs =
                SamplerExec::kick_off_first_sampler(Arc::clone(&plan), Arc::clone(&task_ctx))?;

            // Initialize partition count to the number of partitions in the stage
            Ok::<_, DataFusionError>(TaskData {
                base_plan: plan,
                final_plan: Arc::new(OnceLock::new()),
                task_ctx,
                metrics_tx: match collect_metrics {
                    true => Arc::new(std::sync::Mutex::new(Some(metrics_tx))),
                    false => Arc::new(std::sync::Mutex::new(None)),
                },
                task_data_metrics: Arc::new(TaskDataMetrics::new(request.query_start_time_ns)),
                reservation,
            })
        };

        let task_data_result = task_data().await.map_err(Arc::new);

        entry
            .entry
            .write(task_data_result.clone())
            .map_err(|e| exec_datafusion_err!("{e}"))?;

        // A plan that failed to be set leaves no task behind: its entry is removed (the readers
        // that already hold it see the error) instead of waiting for the idle timeout.
        let task_data = match task_data_result {
            Ok(task_data) => task_data,
            Err(error) => {
                remove_task_entry(
                    &self.task_data_entries,
                    &self.task_entry_budget,
                    &key,
                    Removal::SetFailed,
                )
                .await;
                return Err(DataFusionError::Shared(error));
            }
        };

        // Continue reading remaining messages (work unit feed data) in the background.
        let mut work_unit_senders = Some(remote_work_unit_feed_registry.senders);
        let task_data_entries = Arc::clone(&self.task_data_entries);
        let task_entry_budget = Arc::clone(&self.task_entry_budget);
        let task_entry_deadline = self.task_entry_deadline;

        // This tokio task takes ownership of the `oneshot::Sender<pb::TaskMetrics>` that keeps
        // alive the worker->coordinator stream. as soon as this task ends, the runtime metrics
        // are send back and the worker->coordinator stream ends. The flow is the following:
        // 1. The query ends normally, as all Arrow RecordBatches are already streamed.
        // 2. In DistributedExec::execute(), the end query guard is dropped.
        // 3. In StageCoordinator::send_plan_task(), `end_stream_notifier` fires and the
        //    coordinator->worker channel is gracefully ended.
        // 4. The coordinator->worker channel EOS is received by this same function, ending the
        //    while loop inside this `tokio::spawn` below.
        // 5. The metrics are send back in the worker->coordinator channel, and then that channel
        //    is closed.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(async move {
            let mut stream = stream.map_ok(set_work_unit_received_time);
            let drain = async {
                while let Some(Ok(msg)) = stream.next().await {
                    match msg {
                        CoordinatorToWorkerMsg::WorkUnitBatch(work_unit_batch) => {
                            let Some(work_unit_senders) = work_unit_senders.as_mut() else {
                                continue;
                            };
                            for wu in work_unit_batch.batch {
                                let id = wu.id;
                                let partition = wu.partition;
                                let Some(tx) = work_unit_senders.get(&(wu.id, partition)) else {
                                    continue;
                                };
                                if tx.send(Ok(wu)).is_err() {
                                    // Channel closed, this sender needs to be dropped, as none will ever
                                    // be listening on the other side.
                                    work_unit_senders.remove(&(id, partition));
                                    continue;
                                }
                            }
                        }
                        CoordinatorToWorkerMsg::WorkUnitEos => {
                            // No further work unit message will be received here, so drop all the
                            // sender sides so that receiver sides see an EOS upon draining the
                            // remaining messages.
                            //
                            // The [WorkUnitEos] message just applies work units, and it's not a global
                            // EOS signal for the coordinator->worker stream, as there might be more
                            // messages of different nature in that stream.
                            let _ = work_unit_senders.take();
                        }
                    }
                }
            };
            // The stream ends when the coordinator ends it, fails or goes away; the deadline, when
            // the worker has one, ends the task of a coordinator that stays connected and silent.
            let cause = match task_entry_deadline {
                Some(deadline) => match tokio::time::timeout(deadline, drain).await {
                    Ok(()) => Removal::Ended,
                    Err(_) => Removal::Deadline,
                },
                None => {
                    drain.await;
                    Removal::Ended
                }
            };

            let metrics_tx = task_data.metrics_tx.lock().unwrap().take();
            if let Some(Ok(plan)) = task_data.final_plan.get() {
                let d_ctx = DistributedTaskContext {
                    task_index: key.task_number,
                    task_count: request.task_count,
                };
                let task_data_metrics = &task_data.task_data_metrics;
                task_data_metrics.mark_execution_finished();
                if let Some(metrics_tx) = metrics_tx {
                    send_metrics_via_channel(
                        metrics_tx,
                        plan,
                        d_ctx,
                        added_by_rewrite.as_ref(),
                        task_data_metrics,
                    );
                }
            }
            remove_task_entry(&task_data_entries, &task_entry_budget, &key, cause).await;
            // Moka keeps an invalidated value referenced from its pending write log until the next
            // housekeeping pass, which only another cache operation triggers. Without draining it,
            // the last task of a query keeps its plan, session (memory pool) and open streams to
            // other workers alive until an unrelated query touches this worker.
            drop(task_data);
            task_data_entries.run_pending_tasks().await;
        });

        let load_info_stream = FuturesUnordered::from_iter(load_info_rxs)
            .filter_map(async |load_info_or_channel_dropped| {
                // This error can only happen if the LoadInfo sender was dropped, which is fine.
                let load_info = load_info_or_channel_dropped.ok()?;
                Some(WorkerToCoordinatorMsg::LoadInfo(load_info))
            })
            .chain(futures::stream::once(async move {
                WorkerToCoordinatorMsg::LoadInfoEos
            }));

        // Stream back metrics when the coordinator channel reaches EOS. At that point the
        // coordinator has closed the query-scoped request stream, so any remaining task state can
        // be finalized even if some partition streams were not dropped through the normal path.
        let metrics_stream = metrics_rx.into_stream();
        let metrics_stream = metrics_stream.filter_map(async |task_metrics_or_channel_dropped| {
            let task_metrics = task_metrics_or_channel_dropped.ok()?;
            Some(WorkerToCoordinatorMsg::TaskMetrics(task_metrics))
        });

        Ok(futures::stream::select(load_info_stream, metrics_stream)
            .map(Ok)
            .boxed())
    }
}

/// Collects metrics from the plan in pre-order traversal order and sends them via the
/// coordinator channel oneshot. The nodes a worker plan-rewrite handler added are left out; with
/// no `added_by_rewrite` (the rewrite could not be aligned) no node metrics are sent at all.
fn send_metrics_via_channel(
    metrics_tx: Sender<TaskMetrics>,
    plan: &Arc<dyn ExecutionPlan>,
    dt_ctx: DistributedTaskContext,
    added_by_rewrite: Option<&HashSet<usize>>,
    task_data_metrics: &Arc<TaskDataMetrics>,
) {
    let mut pre_order_plan_metrics = vec![];
    if let Some(added) = added_by_rewrite {
        let _ = plan.apply_with_dt_ctx(dt_ctx, |node, _| {
            if !added.contains(&node_address(node)) {
                pre_order_plan_metrics.push(node.metrics().unwrap_or_default());
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }

    // Ignore send errors — the coordinator channel may have been dropped (e.g. query cancelled).
    let _ = metrics_tx.send(TaskMetrics {
        pre_order_plan_metrics,
        task_metrics: task_data_metrics.to_metrics_set(),
    });
}

/// The nodes of `plan`, in the pre-order the metrics are shipped and assigned in.
fn pre_order(
    plan: &Arc<dyn ExecutionPlan>,
    d_ctx: DistributedTaskContext,
) -> Vec<Arc<dyn ExecutionPlan>> {
    let mut nodes = vec![];
    let _ = plan.apply_with_dt_ctx(d_ctx, |node, _| {
        nodes.push(Arc::clone(node));
        Ok(TreeNodeRecursion::Continue)
    });
    nodes
}

fn node_address(node: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(node) as *const () as usize
}

/// The addresses of the nodes the worker plan-rewrite handlers added to the decoded plan.
///
/// The coordinator assigns the shipped metrics sets to its own stage plan's nodes by pre-order
/// position, and that plan never went through the worker's rewrite handlers (the engine wraps
/// each stage in a `SpillExec`). So the worker ships one set per decoded node: the decoded
/// pre-order must embed into the rewritten one by node name in exactly one way, and the
/// rewritten nodes outside that embedding are the added ones. `None` when there is no such
/// embedding or more than one, or when a node was added above a decoded producer head: at
/// execution [crate::ProducerHead] replaces only a root head, so the old head would stay below
/// the new one and ship one set more than the coordinator's plan has nodes.
fn nodes_added_by_rewrite(
    decoded: &[Arc<dyn ExecutionPlan>],
    rewritten: &[Arc<dyn ExecutionPlan>],
) -> Option<HashSet<usize>> {
    let names: Vec<&str> = decoded.iter().map(|node| node.name()).collect();
    let rewritten_names: Vec<&str> = rewritten.iter().map(|node| node.name()).collect();
    let kept = unique_embedding(&names, &rewritten_names)?;
    let is_head =
        |node: &Arc<dyn ExecutionPlan>| node.is::<RepartitionExec>() || node.is::<BroadcastExec>();
    if decoded.first().is_some_and(is_head) && kept.first() != Some(&0) {
        return None;
    }
    let added = rewritten
        .iter()
        .enumerate()
        .filter(|(i, _)| kept.binary_search(i).is_err())
        .map(|(_, node)| node_address(node))
        .collect();
    Some(added)
}

/// The positions in `rewritten` that `decoded` maps onto, if `decoded` is a subsequence of
/// `rewritten` in exactly one way. The leftmost and the rightmost greedy embeddings bound every
/// embedding position by position, so they are equal exactly when the embedding is unique.
fn unique_embedding(decoded: &[&str], rewritten: &[&str]) -> Option<Vec<usize>> {
    let mut left = Vec::with_capacity(decoded.len());
    for (i, name) in rewritten.iter().enumerate() {
        if left.len() < decoded.len() && decoded[left.len()] == *name {
            left.push(i);
        }
    }
    let mut right = Vec::with_capacity(decoded.len());
    for (i, name) in rewritten.iter().enumerate().rev() {
        if right.len() < decoded.len() && decoded[decoded.len() - 1 - right.len()] == *name {
            right.push(i);
        }
    }
    right.reverse();
    (left.len() == decoded.len() && left == right).then_some(left)
}

#[cfg(test)]
mod tests {
    use super::{node_address, nodes_added_by_rewrite, unique_embedding};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::HashSet;
    use datafusion::physical_expr::Partitioning;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use std::sync::Arc;

    #[test]
    fn a_node_added_above_a_producer_head_is_refused() {
        let leaf: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let head: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(Arc::clone(&leaf), Partitioning::RoundRobinBatch(2)).unwrap(),
        );
        let added: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(Arc::clone(&leaf)));
        let decoded = [Arc::clone(&head), Arc::clone(&leaf)];

        // Above the head: ProducerHead would keep the old head under the new one.
        let above = [Arc::clone(&added), Arc::clone(&head), Arc::clone(&leaf)];
        assert_eq!(nodes_added_by_rewrite(&decoded, &above), None);

        // Under the head, as the engine's spill wrap does.
        let under = [Arc::clone(&head), Arc::clone(&added), Arc::clone(&leaf)];
        let expected: HashSet<_> = [node_address(&added)].into_iter().collect();
        assert_eq!(nodes_added_by_rewrite(&decoded, &under), Some(expected));
    }

    #[test]
    fn a_node_added_at_the_root_or_under_the_head_is_the_only_one_left_out() {
        let decoded = ["AggregateExec", "ProjectionExec", "DataSourceExec"];
        let at_root = [
            "SpillExec",
            "AggregateExec",
            "ProjectionExec",
            "DataSourceExec",
        ];
        assert_eq!(unique_embedding(&decoded, &at_root), Some(vec![1, 2, 3]));

        let decoded = ["RepartitionExec", "AggregateExec", "DataSourceExec"];
        let under_head = [
            "RepartitionExec",
            "SpillExec",
            "AggregateExec",
            "DataSourceExec",
        ];
        assert_eq!(unique_embedding(&decoded, &under_head), Some(vec![0, 2, 3]));

        assert_eq!(unique_embedding(&decoded, &decoded), Some(vec![0, 1, 2]));
    }

    #[test]
    fn an_ambiguous_or_missing_node_is_refused() {
        // An added ProjectionExec next to a decoded one: either could be the added node.
        let decoded = ["ProjectionExec", "DataSourceExec"];
        let doubled = ["ProjectionExec", "ProjectionExec", "DataSourceExec"];
        assert_eq!(unique_embedding(&decoded, &doubled), None);

        // A decoded node the rewrite replaced or removed.
        let replaced = ["FilterExec", "DataSourceExec"];
        assert_eq!(unique_embedding(&decoded, &replaced), None);
        assert_eq!(unique_embedding(&decoded, &["DataSourceExec"]), None);
    }
}
