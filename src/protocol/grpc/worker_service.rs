use super::errors::{datafusion_error_to_tonic_status, map_status_to_datafusion_error};
use super::generated::worker as pb;
use super::metrics_proto::df_metrics_set_to_proto;
use super::spawn_select_all::spawn_select_all;

use crate::common::{deserialize_uuid, now_ns};
use crate::protocol::grpc::{ObservabilityServiceImpl, ObservabilityServiceServer};
use crate::{
    CoordinatorToWorkerMsg, DistributedConfig, ExecuteTaskRequest, LoadInfo, MaybeEncoded,
    ProducerHead, SetPlanRequest, TaskKey, TaskMetrics, WorkUnitBatch, WorkUnitFeedDeclaration,
    WorkUnitMsg, Worker, WorkerResolver, WorkerToCoordinatorMsg,
};

use arrow_flight::FlightData;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoder, FlightDataEncoderBuilder};
use arrow_flight::error::FlightError;
use arrow_select::dictionary::garbage_collect_any_dictionary;
use arrow_select::take::take;
use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, RecordBatch, RecordBatchOptions, UInt64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::ipc::CompressionType;
use datafusion::arrow::ipc::writer::IpcWriteOptions;
use datafusion::common::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use prost::Message;
use std::sync::Arc;
use tonic::{Request, Response, Status, Streaming};
use url::Url;

const RECORD_BATCH_BUFFER_SIZE: usize = 2;

impl Worker {
    /// Converts this [Worker] into a [`WorkerServiceServer`] with high default message size limits.
    ///
    /// This is a convenience method that wraps the endpoint in a [`WorkerServiceServer`] and
    /// configures it with `max_decoding_message_size(usize::MAX)` and
    /// `max_encoding_message_size(usize::MAX)` to avoid message size limitations for internal
    /// communication.
    ///
    /// You can further customize the returned server by chaining additional tonic methods.
    ///
    /// # Example
    ///
    /// ```
    /// # use datafusion_distributed::Worker;
    /// # use tonic::transport::Server;
    /// # use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    /// # async fn f() {
    ///
    /// let worker = Worker::default();
    /// let server = worker.into_worker_server();
    ///
    /// Server::builder()
    ///     .add_service(Worker::default().into_worker_server())
    ///     .serve(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080))
    ///     .await;
    ///
    /// # }
    /// ```
    pub fn into_worker_server(self) -> pb::worker_service_server::WorkerServiceServer<Self> {
        pb::worker_service_server::WorkerServiceServer::new(self)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX)
    }

    /// Creates an [`ObservabilityServiceServer`] that exposes task progress and cluster
    /// worker discovery via the provided [`WorkerResolver`].
    ///
    /// The returned server is meant to be added to the same [`tonic::transport::Server`] as the
    /// Flight service — gRPC multiplexes both services on a single port.
    pub fn with_observability_service(
        &self,
        worker_resolver: Arc<dyn WorkerResolver + Send + Sync>,
    ) -> ObservabilityServiceServer<ObservabilityServiceImpl> {
        ObservabilityServiceServer::new(ObservabilityServiceImpl::new(
            self.task_data_entries.clone(),
            worker_resolver,
        ))
    }
}

/// Implementation of the `worker.proto` specification based on the generated Rust stubs.
///
/// The methods are delegated to plan `impl Worker` implementations so that they can be implemented
/// in different files.
#[async_trait]
impl pb::worker_service_server::WorkerService for Worker {
    type CoordinatorChannelStream = BoxStream<'static, Result<pb::WorkerToCoordinatorMsg, Status>>;

    async fn coordinator_channel(
        &self,
        request: Request<Streaming<pb::CoordinatorToWorkerMsg>>,
    ) -> Result<Response<Self::CoordinatorChannelStream>, Status> {
        let (metadata, _ext, mut body) = request.into_parts();

        let msg = body
            .message()
            .await?
            .ok_or_else(empty("Coordinator stream"))?
            .inner
            .ok_or_else(missing("CoordinatorToWorkerMsg.inner"))?;
        let pb::coordinator_to_worker_msg::Inner::SetPlanRequest(set_plan_request) = msg else {
            return Err(Status::invalid_argument(
                "First Coordinator to Worker message must be SetPlanRequest",
            ));
        };

        let set_plan_request = decode_set_plan_request(set_plan_request)?;

        let input_stream = body
            .map_err(map_status_to_datafusion_error)
            .map(move |msg| {
                decode_coordinator_to_worker_msg(msg?).map_err(map_status_to_datafusion_error)
            })
            .boxed();

        let output_stream = self
            .coordinator_channel(metadata.into_headers(), set_plan_request, input_stream)
            .await
            .map_err(datafusion_error_to_tonic_status)?
            .map(|msg| match msg {
                Ok(msg) => encode_worker_to_coordinator_msg(msg),
                Err(err) => Err(datafusion_error_to_tonic_status(err)),
            })
            .boxed();

        Ok(Response::new(output_stream))
    }

    type ExecuteTaskStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn execute_task(
        &self,
        request: Request<pb::ExecuteTaskRequest>,
    ) -> Result<Response<Self::ExecuteTaskStream>, Status> {
        let body = request.into_inner();
        let request = decode_execute_task_request(body).await?;
        let partition_range = request.target_partition_start..request.target_partition_end;

        let (arrow_streams, task_ctx) = self
            .execute_task(request)
            .await
            .map_err(datafusion_error_to_tonic_status)?;

        let d_cfg = DistributedConfig::from_config_options(task_ctx.session_config().options())
            .map_err(datafusion_error_to_tonic_status)?;

        let compression = match d_cfg.compression.as_str() {
            "lz4" => Some(CompressionType::LZ4_FRAME),
            "zstd" => Some(CompressionType::ZSTD),
            "none" => None,
            v => Err(Status::invalid_argument(format!(
                "Unknown compression type {v}"
            )))?,
        };
        let max_msg = d_cfg.max_message_bytes;
        let mut flight_streams = Vec::with_capacity(arrow_streams.len());
        for (partition, arrow_stream) in partition_range.zip(arrow_streams) {
            let flight_stream =
                build_flight_data_stream(arrow_stream, compression, max_msg)?.map(move |msg| {
                    // For each FlightData produced by this stream, mark it with the appropriate
                    // partition. This stream will be merged with several others from other partitions,
                    // so marking it with the original partition allows it to be deconstructed into
                    // the original per-partition streams in later steps.
                    let flight_data = pb::FlightAppMetadata {
                        partition: partition as u64,
                        created_timestamp_unix_nanos: now_ns::<u64>(),
                    };
                    msg.map(|v| v.with_app_metadata(flight_data.encode_to_vec()))
                });

            flight_streams.push(flight_stream);
        }

        // Merge all the per-partition streams into one. Each message in the stream is marked with
        // the original partition, so they can be reconstructed at the other side of the boundary.
        let memory_pool = Arc::clone(&task_ctx.runtime_env().memory_pool);
        let stream = spawn_select_all(flight_streams, memory_pool, RECORD_BATCH_BUFFER_SIZE);

        Ok(Response::new(Box::pin(stream.map_err(|err| match err {
            FlightError::Tonic(status) => *status,
            _ => Status::internal(format!("Error during flight stream: {err}")),
        }))))
    }

    async fn get_worker_info(
        &self,
        _request: Request<pb::GetWorkerInfoRequest>,
    ) -> Result<Response<pb::GetWorkerInfoResponse>, Status> {
        Ok(Response::new(pb::GetWorkerInfoResponse {
            version: self.version().to_string(),
        }))
    }
}

fn decode_coordinator_to_worker_msg(
    msg: pb::CoordinatorToWorkerMsg,
) -> Result<CoordinatorToWorkerMsg, Status> {
    Ok(
        match msg
            .inner
            .ok_or_else(missing("CoordinatorToWorkerMsg.inner"))?
        {
            pb::coordinator_to_worker_msg::Inner::SetPlanRequest(_) => {
                return Err(Status::invalid_argument(
                    "SetPlanRequest must be the first coordinator message",
                ));
            }
            pb::coordinator_to_worker_msg::Inner::WorkUnitBatch(batch) => {
                CoordinatorToWorkerMsg::WorkUnitBatch(decode_work_unit_batch(batch)?)
            }
            pb::coordinator_to_worker_msg::Inner::WorkUnitEos(_) => {
                CoordinatorToWorkerMsg::WorkUnitEos
            }
        },
    )
}

fn decode_set_plan_request(request: pb::SetPlanRequest) -> Result<SetPlanRequest, Status> {
    Ok(SetPlanRequest {
        task_key: decode_task_key(request.task_key.ok_or_else(missing("task_key"))?)?,
        task_count: request.task_count as usize,
        plan: MaybeEncoded::Encoded(request.plan_proto),
        work_unit_feed_declarations: request
            .work_unit_feed_declarations
            .into_iter()
            .map(decode_work_unit_feed_declaration)
            .collect::<Result<_, _>>()?,
        target_worker_url: parse_url(&request.target_worker_url, "target_worker_url")?,
        query_start_time_ns: request.query_start_time_ns as usize,
    })
}

async fn decode_execute_task_request(
    request: pb::ExecuteTaskRequest,
) -> Result<ExecuteTaskRequest, Status> {
    Ok(ExecuteTaskRequest {
        task_key: decode_task_key(request.task_key.ok_or_else(missing("task_key"))?)?,
        target_partition_start: request.target_partition_start as usize,
        target_partition_end: request.target_partition_end as usize,
        producer_head: decode_producer_head(
            request.producer_head.ok_or_else(missing("producer_head"))?,
        ),
    })
}

pub(super) fn decode_producer_head(proto: pb::execute_task_request::ProducerHead) -> ProducerHead {
    match proto {
        pb::execute_task_request::ProducerHead::None(_) => ProducerHead::None,
        pb::execute_task_request::ProducerHead::Broadcast(v) => ProducerHead::BroadcastExec {
            output_partitions: v.output_partitions as usize,
        },
        pb::execute_task_request::ProducerHead::Repartition(v) => ProducerHead::RepartitionExec {
            partitioning: MaybeEncoded::Encoded(v.partitioning),
        },
    }
}

fn encode_worker_to_coordinator_msg(
    msg: WorkerToCoordinatorMsg,
) -> Result<pb::WorkerToCoordinatorMsg, Status> {
    Ok(pb::WorkerToCoordinatorMsg {
        inner: Some(match msg {
            WorkerToCoordinatorMsg::TaskMetrics(task_metrics) => {
                pb::worker_to_coordinator_msg::Inner::TaskMetrics(encode_task_metrics(
                    task_metrics,
                )?)
            }
            WorkerToCoordinatorMsg::LoadInfo(load_info) => {
                pb::worker_to_coordinator_msg::Inner::LoadInfo(encode_load_info(load_info))
            }
            WorkerToCoordinatorMsg::LoadInfoEos => {
                pb::worker_to_coordinator_msg::Inner::LoadInfoEos(true)
            }
        }),
    })
}

fn encode_task_metrics(task_metrics: TaskMetrics) -> Result<pb::TaskMetrics, Status> {
    Ok(pb::TaskMetrics {
        pre_order_plan_metrics: task_metrics
            .pre_order_plan_metrics
            .into_iter()
            .map(|metrics_set| {
                df_metrics_set_to_proto(&metrics_set).map_err(datafusion_error_to_tonic_status)
            })
            .collect::<Result<_, _>>()?,
        task_metrics: Some(
            df_metrics_set_to_proto(&task_metrics.task_metrics)
                .map_err(datafusion_error_to_tonic_status)?,
        ),
    })
}

fn encode_load_info(load_info: LoadInfo) -> pb::LoadInfo {
    pb::LoadInfo {
        partition: load_info.partition as u64,
        rows_ready: load_info.rows_ready as u64,
        per_column_bytes_ready: load_info
            .per_column_bytes_ready
            .into_iter()
            .map(|bytes| bytes as u64)
            .collect(),
        per_column_ndv_percentage: load_info.per_column_ndv_percentage,
        per_column_null_percentage: load_info.per_column_null_percentage,
        rows_pulled_from_leaf: load_info.rows_pulled_from_leaf as u64,
        reached_eos: load_info.reached_eos,
    }
}

fn decode_work_unit_batch(batch: pb::WorkUnitBatch) -> Result<WorkUnitBatch, Status> {
    Ok(WorkUnitBatch {
        batch: batch
            .batch
            .into_iter()
            .map(decode_work_unit)
            .collect::<Result<_, _>>()?,
    })
}

fn decode_work_unit(work_unit: pb::WorkUnit) -> Result<WorkUnitMsg, Status> {
    Ok(WorkUnitMsg {
        id: deserialize_uuid(&work_unit.id).map_err(datafusion_error_to_tonic_status)?,
        partition: work_unit.partition as usize,
        body: MaybeEncoded::Encoded(work_unit.body),
        created_timestamp_unix_nanos: work_unit.created_timestamp_unix_nanos as usize,
        sent_timestamp_unix_nanos: work_unit.sent_timestamp_unix_nanos as usize,
        received_timestamp_unix_nanos: work_unit.received_timestamp_unix_nanos as usize,
        processed_timestamp_unix_nanos: work_unit.processed_timestamp_unix_nanos as usize,
    })
}

fn decode_work_unit_feed_declaration(
    declaration: pb::set_plan_request::WorkUnitFeedDeclaration,
) -> Result<WorkUnitFeedDeclaration, Status> {
    Ok(WorkUnitFeedDeclaration {
        id: deserialize_uuid(&declaration.id).map_err(datafusion_error_to_tonic_status)?,
        partitions: declaration.partitions as usize,
    })
}

fn decode_task_key(task_key: pb::TaskKey) -> Result<TaskKey, Status> {
    Ok(TaskKey {
        query_id: deserialize_uuid(&task_key.query_id).map_err(datafusion_error_to_tonic_status)?,
        stage_id: task_key.stage_id as usize,
        task_number: task_key.task_number as usize,
    })
}

fn parse_url(value: &str, field: &'static str) -> Result<Url, Status> {
    Url::parse(value)
        .map_err(|err| Status::invalid_argument(format!("Invalid field '{field}': {err}")))
}

fn empty(stream_name: &'static str) -> impl FnOnce() -> Status {
    move || Status::invalid_argument(format!("Empty {stream_name}"))
}

fn missing(field: &'static str) -> impl FnOnce() -> Status {
    move || Status::invalid_argument(format!("Missing field '{field}'"))
}

fn build_flight_data_stream(
    stream: SendableRecordBatchStream,
    compression_type: Option<CompressionType>,
    max_message_bytes: usize,
) -> datafusion::common::Result<FlightDataEncoder, Status> {
    let stream = FlightDataEncoderBuilder::new()
        .with_options(
            IpcWriteOptions::default()
                .try_with_compression(compression_type)
                .map_err(|err| Status::internal(err.to_string()))?,
        )
        .with_schema(stream.schema())
        // This tells the encoder to send dictionaries across the wire as-is.
        // The alternative (`DictionaryHandling::Hydrate`) would expand the dictionaries
        // into their value types, which can potentially blow up the size of the data transfer.
        // The main reason to use `DictionaryHandling::Hydrate` is for compatibility with clients
        // that do not support dictionaries, but since we are using the same server/client on both
        // sides, we can safely use `DictionaryHandling::Resend`.
        // Note that we do garbage collection of unused dictionary values above, so we are not sending
        // unused dictionary values over the wire.
        .with_dictionary_handling(DictionaryHandling::Resend)
        // The encoder's own split stays off (unlimited): it divides a batch by the average size
        // of its rows over the batch's whole underlying buffers, which is no bound on any one
        // message. [DistributedConfig::max_message_bytes] is applied before it instead, by
        // `split_to_message_bytes`, on the exact bytes of each slice.
        .with_max_flight_data_size(usize::MAX)
        .build(
            stream
                // Apply garbage collection of dictionary and view arrays before sending over the network
                .and_then(|rb| std::future::ready(garbage_collect_arrays(rb)))
                .map(move |rb| {
                    futures::stream::iter(
                        match rb.and_then(|rb| split_to_message_bytes(rb, max_message_bytes)) {
                            Ok(parts) => parts.into_iter().map(Ok).collect::<Vec<_>>(),
                            Err(err) => vec![Err(err)],
                        },
                    )
                })
                .flatten()
                .map_err(|err| FlightError::Tonic(Box::new(datafusion_error_to_tonic_status(err)))),
        );
    Ok(stream)
}

/// [DistributedConfig::max_message_bytes]: `batch` split by rows into slices of at most `max`
/// bytes of data each (`ArrayData::get_slice_memory_size`, the bytes the slice itself covers),
/// halving until every slice fits. Each half is compacted before it is measured: a slice
/// of a view or dictionary array keeps all of its source's buffers, and a slice of a list keeps
/// all of its source's values (they would be encoded whole, and `get_slice_memory_size` counts
/// them whole), so only a compacted slice shrinks with its rows (`compact_slice`).
/// A single row above `max` cannot be split: the stream fails with `ResourcesExhausted`
/// instead of sending a message its consumer did not plan for. `0` sends the batch as it is.
fn split_to_message_bytes(
    batch: RecordBatch,
    max: usize,
) -> datafusion::common::Result<Vec<RecordBatch>, DataFusionError> {
    if max == 0 {
        return Ok(vec![batch]);
    }
    let mut out = Vec::new();
    let mut pending = vec![batch];
    while let Some(batch) = pending.pop() {
        let bytes = batch.columns().iter().try_fold(0usize, |sum, column| {
            Ok::<_, DataFusionError>(sum.saturating_add(column.to_data().get_slice_memory_size()?))
        })?;
        let rows = batch.num_rows();
        if bytes <= max || rows == 0 {
            out.push(batch);
        } else if rows == 1 {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "a row of {bytes} bytes is larger than this exchange's {max} byte message bound"
            )));
        } else {
            // The second half is pushed first so the first half is sent first: row order holds.
            let half = rows / 2;
            pending.push(compact_slice(batch.slice(half, rows - half))?);
            pending.push(compact_slice(batch.slice(0, half))?);
        }
    }
    Ok(out)
}

/// Whether a slice of an array of this type still counts the values of its source: a list's
/// child is never sliced with it (a struct slices its fields, so one that holds a list does
/// too).
fn holds_list(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Map(..) => true,
        DataType::FixedSizeList(field, _) => holds_list(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| holds_list(field.data_type())),
        _ => false,
    }
}

/// [`garbage_collect_arrays`] plus, for a column that holds a list, a `take` of every row into
/// fresh arrays: the copy owns only the values its rows cover.
fn compact_slice(batch: RecordBatch) -> datafusion::common::Result<RecordBatch, DataFusionError> {
    let batch = garbage_collect_arrays(batch)?;
    if !batch
        .schema()
        .fields()
        .iter()
        .any(|field| holds_list(field.data_type()))
    {
        return Ok(batch);
    }
    let (schema, arrays, row_count) = batch.into_parts();
    let rows = UInt64Array::from_iter_values(0..row_count as u64);
    let arrays = arrays
        .into_iter()
        .map(|array| {
            if holds_list(array.data_type()) {
                take(array.as_ref(), &rows, None)
            } else {
                Ok(array)
            }
        })
        .collect::<datafusion::common::Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

/// Garbage collects values sub-arrays.
///
/// We apply this before sending RecordBatches over the network to avoid sending
/// values that are not referenced by any dictionary keys or buffers that are not used.
///
/// Unused values can arise from operations such as filtering, where
/// some keys may no longer be referenced in the filtered result.
fn garbage_collect_arrays(
    batch: RecordBatch,
) -> datafusion::common::Result<RecordBatch, DataFusionError> {
    let (schema, arrays, row_count) = batch.into_parts();

    let arrays = arrays
        .into_iter()
        .map(|array| {
            if let Some(array) = array.as_any_dictionary_opt() {
                garbage_collect_any_dictionary(array)
            } else if let Some(array) = array.as_string_view_opt() {
                Ok(Arc::new(array.gc()) as Arc<dyn Array>)
            } else if let Some(array) = array.as_binary_view_opt() {
                Ok(Arc::new(array.gc()) as Arc<dyn Array>)
            } else {
                Ok(array)
            }
        })
        .collect::<datafusion::common::Result<Vec<_>, _>>()?;

    Ok(RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

#[cfg(test)]
mod tests {
    use super::{build_flight_data_stream, split_to_message_bytes};
    use arrow_flight::FlightData;
    use datafusion::arrow::array::{
        Array, ArrayData, ArrayRef, Int64Array, ListArray, StringArray, StringViewArray,
        StructArray,
    };
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{Field, Int64Type};
    use datafusion::arrow::ipc::{CompressionType, MessageHeader, root_as_message};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::DataFusionError;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::TryStreamExt;
    use std::sync::Arc;

    fn wide(rows: usize, payload: usize) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..rows as i64)) as _,
            ),
            (
                "payload",
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|_| "x".repeat(payload)),
                )) as _,
            ),
        ])
        .unwrap()
    }

    /// `wide`, with the payload as a `Utf8View`: every row of a slice shares one set of buffers.
    fn wide_view(rows: usize, payload: usize) -> RecordBatch {
        let view = StringViewArray::from_iter_values((0..rows).map(|_| "x".repeat(payload)));
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..rows as i64)) as _,
            ),
            ("payload", Arc::new(view) as _),
        ])
        .unwrap()
    }

    fn slice_bytes(batch: &RecordBatch) -> usize {
        batch
            .columns()
            .iter()
            .map(|column| column.to_data().get_slice_memory_size().unwrap())
            .sum()
    }

    #[test]
    fn a_batch_is_split_into_slices_under_the_bound_in_row_order() {
        let batch = wide(1000, 1024);
        let max = 64 * 1024;
        let parts = split_to_message_bytes(batch.clone(), max).unwrap();
        assert!(parts.len() > 1);
        assert!(parts.iter().all(|part| slice_bytes(part) <= max));
        assert_eq!(concat_batches(&batch.schema(), &parts).unwrap(), batch);
    }

    /// A `Utf8View` payload (what a parquet scan produces) keeps one set of data buffers across
    /// every slice: the split must compact each half, or no half ever gets smaller.
    #[test]
    fn a_view_column_is_split_under_the_bound_too() {
        let batch = wide_view(1000, 1024);
        let max = 64 * 1024;
        let parts = split_to_message_bytes(batch.clone(), max).unwrap();
        assert!(parts.len() > 1);
        assert!(parts.iter().all(|part| slice_bytes(part) <= max));
        assert_eq!(concat_batches(&batch.schema(), &parts).unwrap(), batch);
    }

    #[test]
    fn no_bound_and_a_fitting_batch_are_sent_whole() {
        let batch = wide(10, 16);
        assert_eq!(
            split_to_message_bytes(batch.clone(), 0).unwrap(),
            vec![batch.clone()]
        );
        assert_eq!(
            split_to_message_bytes(batch.clone(), usize::MAX).unwrap(),
            vec![batch]
        );
    }

    #[test]
    fn a_row_above_the_bound_is_resources_exhausted() {
        let err = split_to_message_bytes(wide(4, 4096), 1024).unwrap_err();
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "{err:?}"
        );
    }

    /// `rows` lists of `per_row` Int64 values each: a sliced list array still counts its whole
    /// child in `get_slice_memory_size`.
    fn list_array(rows: usize, per_row: usize) -> ListArray {
        let per = per_row as i64;
        ListArray::from_iter_primitive::<Int64Type, _, _>(
            (0..rows as i64).map(|r| Some((0..per).map(move |v| Some(r * per + v)))),
        )
    }

    fn list_batch(rows: usize, per_row: usize) -> RecordBatch {
        RecordBatch::try_from_iter([("l", Arc::new(list_array(rows, per_row)) as ArrayRef)])
            .unwrap()
    }

    /// The same lists one level down, in a struct: slicing a struct slices its children, but not
    /// a list child's own values.
    fn struct_of_list_batch(rows: usize, per_row: usize) -> RecordBatch {
        let list = list_array(rows, per_row);
        let field = Arc::new(Field::new("l", list.data_type().clone(), true));
        let array = StructArray::from(vec![(field, Arc::new(list) as ArrayRef)]);
        RecordBatch::try_from_iter([("s", Arc::new(array) as ArrayRef)]).unwrap()
    }

    /// A row of a list column that fits the bound is not refused: a slice of a list array is
    /// measured by its own values, not by the whole child it was cut from.
    #[test]
    fn a_list_column_whose_rows_fit_is_split_not_refused() {
        let max = 1024;
        for batch in [list_batch(64, 16), struct_of_list_batch(64, 16)] {
            // 16 Int64 values and an offset are about 140 bytes: one row fits many times over.
            assert!(
                slice_bytes(&batch.slice(0, 1)) > max,
                "premise: a bare slice counts the whole child"
            );
            let parts = split_to_message_bytes(batch.clone(), max).unwrap();
            assert!(parts.len() > 1);
            assert!(parts.iter().all(|part| slice_bytes(part) <= max));
            assert_eq!(concat_batches(&batch.schema(), &parts).unwrap(), batch);
        }
    }

    /// Nodes and buffers an IPC record-batch message describes for `data`: one node per array
    /// and child, one validity buffer plus the data buffers of each.
    fn ipc_nodes_and_buffers(data: &ArrayData) -> (usize, usize) {
        let (mut nodes, mut buffers) = (1, data.buffers().len() + 1);
        for child in data.child_data() {
            let (n, b) = ipc_nodes_and_buffers(child);
            nodes += n;
            buffers += b;
        }
        (nodes, buffers)
    }

    /// The wire size of a message is its slice's bytes plus the IPC framing, which the bound does
    /// not count. Framing, from the IPC format (arrow-ipc `IpcWriteOptions::default`, alignment
    /// 64): per buffer a 16 byte buffer descriptor in the metadata, up to 63 bytes of padding to
    /// the 64 byte alignment and, when compressed, an 8 byte uncompressed-length prefix; per
    /// node a 16 byte field node and an 8 byte variadic-count slot (view columns); and a fixed
    /// part for the flatbuffer `Message` and `RecordBatch` tables (a few dozen bytes each) and
    /// the header's own alignment padding, bounded here by 256.
    const IPC_FIXED: usize = 256;
    const IPC_PER_NODE: usize = 16 + 8;
    const IPC_PER_BUFFER: usize = 16 + 63 + 8;

    /// Every message the real encoder produces for the split slices stays within the bound plus
    /// its framing, and the encoder sends one message per slice (it does not split again).
    #[tokio::test]
    async fn an_encoded_slice_is_within_the_bound_plus_the_ipc_framing() {
        let max = 64 * 1024;
        let batches = [
            wide(300, 1024),
            wide_view(300, 1024),
            list_batch(512, 16),
            struct_of_list_batch(512, 16),
        ];
        for compression in [None, Some(CompressionType::ZSTD)] {
            for batch in &batches {
                let parts = split_to_message_bytes(batch.clone(), max).unwrap();
                let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                    batch.schema(),
                    futures::stream::iter(vec![Ok::<_, DataFusionError>(batch.clone())]),
                ));
                let sent: Vec<FlightData> = build_flight_data_stream(stream, compression, max)
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                let messages: Vec<&FlightData> = sent
                    .iter()
                    .filter(|data| {
                        root_as_message(&data.data_header).unwrap().header_type()
                            == MessageHeader::RecordBatch
                    })
                    .collect();
                assert_eq!(messages.len(), parts.len(), "one message per slice");
                for (message, part) in messages.iter().zip(&parts) {
                    let (nodes, buffers) = part
                        .columns()
                        .iter()
                        .map(|column| ipc_nodes_and_buffers(&column.to_data()))
                        .fold((0, 0), |(n, b), (cn, cb)| (n + cn, b + cb));
                    let framing = IPC_FIXED + nodes * IPC_PER_NODE + buffers * IPC_PER_BUFFER;
                    let wire = message.data_header.len() + message.data_body.len();
                    assert!(
                        wire <= max + framing,
                        "{compression:?}: a message of {wire} bytes exceeds {max} + {framing} framing"
                    );
                }
            }
        }
    }
}
