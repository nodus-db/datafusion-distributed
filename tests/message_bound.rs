#[cfg(all(feature = "integration", test))]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::{DataFusionError, Result};
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;
    use datafusion_distributed::DefaultSessionBuilder;
    use datafusion_distributed::test_utils::localhost::start_localhost_context;
    use datafusion_distributed::test_utils::session_context::register_temp_parquet_table;

    const ROWS: usize = 2000;
    const PAYLOAD_BYTES: usize = 4096;
    const QUERY: &str = "SELECT id, max(payload) AS p FROM wide GROUP BY id";

    /// Batches of ~4 MB cross the shuffle and the final coalesce under a 64 KiB message bound:
    /// they are split into slices that fit, and every row arrives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wide_batches_cross_the_boundary_in_messages_under_the_bound() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        bound_messages(&ctx, 64 * 1024)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx).await;
        std::fs::remove_file(file)?;
        let rows: usize = result?.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(rows, ROWS);
        Ok(())
    }

    /// A row wider than the bound cannot be split: the producer fails the query with a typed
    /// `ResourcesExhausted`, instead of sending a message its consumer did not plan for.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_row_wider_than_the_bound_is_resources_exhausted() -> Result<()> {
        let (ctx, _workers, _) = start_localhost_context(2, DefaultSessionBuilder).await;
        bound_messages(&ctx, PAYLOAD_BYTES / 4)?;
        let file = register_wide(&ctx).await?;
        let result = run(&ctx).await;
        std::fs::remove_file(file)?;
        let err = result.expect_err("a row above the message bound must fail the query");
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "expected ResourcesExhausted, got {err:?}"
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

    async fn register_wide(ctx: &SessionContext) -> Result<PathBuf> {
        let ids = Int64Array::from_iter_values(0..ROWS as i64);
        let payload = StringArray::from_iter_values((0..ROWS).map(|_| "x".repeat(PAYLOAD_BYTES)));
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as _),
            ("payload", Arc::new(payload) as _),
        ])?;
        register_temp_parquet_table("wide", batch.schema(), vec![batch], ctx).await
    }

    async fn run(ctx: &SessionContext) -> Result<Vec<RecordBatch>> {
        let plan = ctx.sql(QUERY).await?.create_physical_plan().await?;
        collect(plan, ctx.task_ctx()).await
    }
}
