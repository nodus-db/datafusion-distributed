#[cfg(all(feature = "integration", test))]
mod tests {
    use async_trait::async_trait;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
    use datafusion::error::DataFusionError;
    use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
    use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
        execute_stream,
    };
    use datafusion_distributed::grpc::DefaultChannelResolver;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::parquet::register_parquet_tables;
    use datafusion_distributed::{
        ChannelResolver, CoordinatorToWorkerMsg, DefaultSessionBuilder, DistributedExt,
        ExecuteTaskRequest, GetWorkerInfoRequest, GetWorkerInfoResponse, SetPlanRequest, Worker,
        WorkerChannel, WorkerQueryContext, WorkerToCoordinatorMsg, display_plan_ascii,
    };
    use datafusion_proto::physical_plan::{
        PhysicalExtensionCodec, PhysicalProtoConverterExtension,
    };
    use datafusion_proto::protobuf::proto_error;
    use futures::stream::BoxStream;
    use futures::{TryStreamExt, stream};
    use http::HeaderMap;
    use prost::Message;
    use std::error::Error;
    use std::fmt::Formatter;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use url::Url;

    #[tokio::test]
    async fn test_error_propagation() -> Result<(), Box<dyn Error>> {
        async fn build_state(ctx: WorkerQueryContext) -> Result<SessionState, DataFusionError> {
            Ok(ctx
                .builder
                .with_distributed_user_codec(ErrorThrowingExecCodec)
                .build())
        }

        let (mut ctx, _guard, _) = start_localhost_context(3, build_state).await;
        ctx.set_distributed_user_codec(ErrorThrowingExecCodec);

        let query = r#"SELECT "MinTemp" FROM weather WHERE "MinTemp" > 20.0"#;

        register_parquet_tables(&ctx).await?;
        let df = ctx.sql(query).await?;
        let plan = df.create_physical_plan().await?;

        // Wrap leaf nodes with ErrorThrowingExec to test error propagation
        let transformed = plan.transform_up(|plan| {
            if plan.children().is_empty() {
                return Ok(Transformed::yes(Arc::new(ErrorThrowingExec::new(
                    plan,
                    "something failed",
                ))));
            }
            Ok(Transformed::no(plan))
        })?;
        let plan = transformed.data;

        let stream = execute_stream(plan, ctx.task_ctx())?;

        let Err(err) = stream.try_collect::<Vec<_>>().await else {
            panic!("Should have failed")
        };
        assert_eq!(
            DataFusionError::Execution("something failed".to_string()).to_string(),
            err.to_string()
        );

        Ok(())
    }

    /// A stage plan that cannot be encoded fails the query at once with the encoder's own error,
    /// and leaves no task on any worker: the stage below it, already dispatched, is torn down.
    /// Before, the encode error was joined only when the query drained, so the query waited for
    /// the reading worker's plan timeout (10 s) and returned that timeout instead. The static
    /// planner is used because its plan names the stages up front; the dynamic planner dispatches
    /// through the same `StageCoordinator::send_plan_task`.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unencodable_stage_fails_fast_with_its_encode_error() -> Result<(), Box<dyn Error>> {
        let (mut ctx, _guard, workers) = start_localhost_context(3, DefaultSessionBuilder).await;
        ctx.set_distributed_user_codec(UnencodableExecCodec);
        ctx.set_distributed_dynamic_task_count(false)?;

        let query = r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday""#;
        register_parquet_tables(&ctx).await?;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;

        // Stage 2 reads Stage 1 through the shuffle; wrapping the shuffle makes Stage 2 the one that
        // cannot be encoded, after Stage 1 was already sent to its workers.
        let plan = plan
            .transform_up(|plan| {
                if plan.name() == "NetworkShuffleExec" {
                    return Ok(Transformed::yes(
                        Arc::new(UnencodableExec::new(plan)) as Arc<dyn ExecutionPlan>
                    ));
                }
                Ok(Transformed::no(plan))
            })?
            .data;
        let shown = display_plan_ascii(plan.as_ref(), false);
        assert!(
            shown.contains("Stage 2") && shown.contains("UnencodableExec"),
            "{shown}"
        );

        let start = Instant::now();
        let Err(err) = execute_stream(plan, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await
        else {
            panic!("an unencodable stage must fail the query")
        };
        let elapsed = start.elapsed();

        assert!(
            matches!(err.find_root(), DataFusionError::Internal(m) if m.contains(UNENCODABLE)),
            "the query must fail with the encode error, got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "the query must fail before any plan wait times out, took {elapsed:?}"
        );

        assert_no_worker_tasks_within_5s(&workers).await;
        Ok(())
    }

    /// A plan send that fails after it was dispatched (the worker refused the plan request) fails
    /// the query at once with the send's own error, and leaves no task on any worker. Before, the
    /// failed send was joined only when the query drained, so the query waited for the reading
    /// worker's plan timeout (10 s) and returned that timeout instead.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_send_failure_after_dispatch_fails_fast_with_its_cause()
    -> Result<(), Box<dyn Error>> {
        a_refused_plan_fails_fast(false).await
    }

    /// The same with the dynamic task count planner. It dispatches each stage while it plans the
    /// next one and samples the stage's load meanwhile; a refused send ends that stage's sample
    /// stream, planning goes on, and the failure is reported once the head stage runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_send_failure_with_dynamic_task_count_fails_fast_with_its_cause()
    -> Result<(), Box<dyn Error>> {
        a_refused_plan_fails_fast(true).await
    }

    async fn a_refused_plan_fails_fast(dynamic_task_count: bool) -> Result<(), Box<dyn Error>> {
        let (mut ctx, _guard, workers) = start_localhost_context(3, DefaultSessionBuilder).await;
        ctx.set_distributed_channel_resolver(RefusingChannelResolver::default());
        ctx.set_distributed_dynamic_task_count(dynamic_task_count)?;

        let query = r#"SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday""#;
        register_parquet_tables(&ctx).await?;
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        // The dynamic planner places its stages only at execution.
        if !dynamic_task_count {
            let shown = display_plan_ascii(plan.as_ref(), false);
            assert!(shown.contains("Stage 2"), "{shown}");
        }

        let start = Instant::now();
        let Err(err) = execute_stream(plan, ctx.task_ctx())?
            .try_collect::<Vec<_>>()
            .await
        else {
            panic!("a refused plan must fail the query")
        };
        let elapsed = start.elapsed();

        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(m) if m == REFUSED),
            "the query must fail with the send's error, got {err:?}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "the query must fail before any plan wait times out, took {elapsed:?}"
        );

        assert_no_worker_tasks_within_5s(&workers).await;
        Ok(())
    }

    async fn assert_no_worker_tasks_within_5s(workers: &[Worker]) {
        let start = Instant::now();
        loop {
            let mut tasks = 0;
            for worker in workers {
                tasks += worker.tasks_running().await;
            }
            if tasks == 0 {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{tasks} worker tasks still held 5 s after the query failed"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    const REFUSED: &str = "the worker refused the plan";

    /// Hands out the real workers' channels, except that every plan sent over a remote one is
    /// refused once the send is under way, as by a worker that rejects the plan request.
    #[derive(Default)]
    struct RefusingChannelResolver(DefaultChannelResolver);

    #[async_trait]
    impl ChannelResolver for RefusingChannelResolver {
        async fn get_worker_client_for_url(
            &self,
            url: &Url,
        ) -> Result<Box<dyn WorkerChannel>, DataFusionError> {
            Ok(Box::new(RefusingChannel(
                self.0.get_worker_client_for_url(url).await?,
            )))
        }
    }

    struct RefusingChannel(Box<dyn WorkerChannel>);

    #[async_trait]
    impl WorkerChannel for RefusingChannel {
        async fn coordinator_channel(
            &mut self,
            _headers: HeaderMap,
            _set_plan_request: SetPlanRequest,
            _c2w_stream: BoxStream<'static, CoordinatorToWorkerMsg>,
            _metrics: ExecutionPlanMetricsSet,
            _task_ctx: &Arc<TaskContext>,
        ) -> datafusion::common::Result<
            BoxStream<'static, datafusion::common::Result<WorkerToCoordinatorMsg>>,
        > {
            Err(DataFusionError::ResourcesExhausted(REFUSED.to_string()))
        }

        async fn execute_task(
            &mut self,
            headers: HeaderMap,
            request: ExecuteTaskRequest,
            metrics: ExecutionPlanMetricsSet,
            task_ctx: &Arc<TaskContext>,
        ) -> datafusion::common::Result<
            Vec<BoxStream<'static, datafusion::common::Result<RecordBatch>>>,
        > {
            self.0
                .execute_task(headers, request, metrics, task_ctx)
                .await
        }

        async fn get_worker_info(
            &mut self,
            request: GetWorkerInfoRequest,
        ) -> datafusion::common::Result<GetWorkerInfoResponse> {
            self.0.get_worker_info(request).await
        }
    }

    const UNENCODABLE: &str = "UnencodableExec has no wire form";

    /// Runs its child unchanged; its codec refuses to encode it.
    #[derive(Debug)]
    struct UnencodableExec {
        child: Arc<dyn ExecutionPlan>,
    }

    impl UnencodableExec {
        fn new(child: Arc<dyn ExecutionPlan>) -> Self {
            Self { child }
        }
    }

    impl DisplayAs for UnencodableExec {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "UnencodableExec")
        }
    }

    impl ExecutionPlan for UnencodableExec {
        fn name(&self) -> &str {
            "UnencodableExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            self.child.properties()
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.child]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            ) -> datafusion::common::Result<TreeNodeRecursion>,
        ) -> datafusion::common::Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(UnencodableExec::new(children[0].clone())))
        }

        fn execute(
            &self,
            partition: usize,
            context: Arc<TaskContext>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            self.child.execute(partition, context)
        }
    }

    #[derive(Debug)]
    struct UnencodableExecCodec;

    impl PhysicalExtensionCodec for UnencodableExecCodec {
        fn try_decode(
            &self,
            _buf: &[u8],
            _inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Err(proto_error(UNENCODABLE))
        }

        fn try_encode(
            &self,
            _node: Arc<dyn ExecutionPlan>,
            _buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::common::Result<()> {
            Err(DataFusionError::NotImplemented(UNENCODABLE.to_string()))
        }
    }

    /// A custom execution plan that wraps a child but always throws an error.
    /// This tests that errors are properly propagated in distributed execution.
    #[derive(Debug)]
    pub struct ErrorThrowingExec {
        msg: String,
        plan_properties: Arc<PlanProperties>,
        child: Arc<dyn ExecutionPlan>,
    }

    impl ErrorThrowingExec {
        fn new(child: Arc<dyn ExecutionPlan>, msg: &str) -> Self {
            let plan_properties = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(child.schema()),
                child.output_partitioning().clone(),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            Self {
                msg: msg.to_string(),
                plan_properties,
                child,
            }
        }
    }

    impl DisplayAs for ErrorThrowingExec {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
            write!(f, "ErrorThrowingExec")
        }
    }

    impl ExecutionPlan for ErrorThrowingExec {
        fn name(&self) -> &str {
            "ErrorThrowingExec"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.plan_properties
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![&self.child]
        }

        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(
                &Arc<dyn PhysicalExpr>,
            ) -> datafusion::common::Result<TreeNodeRecursion>,
        ) -> datafusion::common::Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ErrorThrowingExec::new(
                children[0].clone(),
                &self.msg,
            )))
        }

        fn execute(
            &self,
            _: usize,
            _: Arc<TaskContext>,
        ) -> datafusion::common::Result<SendableRecordBatchStream> {
            // Return a stream that immediately fails with the configured error message
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                stream::iter(vec![Err(DataFusionError::Execution(self.msg.clone()))]),
            )))
        }
    }

    #[derive(Debug)]
    struct ErrorThrowingExecCodec;

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct ErrorThrowingExecProto {
        #[prost(string, tag = "1")]
        msg: String,
    }

    impl PhysicalExtensionCodec for ErrorThrowingExecCodec {
        fn try_decode(
            &self,
            buf: &[u8],
            inputs: &[Arc<dyn ExecutionPlan>],
            _ctx: &TaskContext,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
            let node =
                ErrorThrowingExecProto::decode(buf).map_err(|err| proto_error(format!("{err}")))?;

            if inputs.len() != 1 {
                return Err(proto_error(format!(
                    "ErrorThrowingExec expects exactly one child, got {}",
                    inputs.len()
                )));
            }

            Ok(Arc::new(ErrorThrowingExec::new(
                inputs[0].clone(),
                &node.msg,
            )))
        }

        fn try_encode(
            &self,
            node: Arc<dyn ExecutionPlan>,
            buf: &mut Vec<u8>,
            _proto_converter: &dyn PhysicalProtoConverterExtension,
        ) -> datafusion::common::Result<()> {
            let Some(plan) = node.downcast_ref::<ErrorThrowingExec>() else {
                return Err(proto_error(format!(
                    "Expected plan to be of type ErrorThrowingExec, but was {}",
                    node.name()
                )));
            };
            ErrorThrowingExecProto {
                msg: plan.msg.clone(),
            }
            .encode(buf)
            .map_err(|err| proto_error(format!("{err}")))
        }
    }
}
