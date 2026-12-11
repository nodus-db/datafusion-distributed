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
use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayData, AsArray, MutableArrayData, RecordBatch, RecordBatchOptions, make_array,
};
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
        let stream = spawn_select_all(
            flight_streams,
            memory_pool,
            RECORD_BATCH_BUFFER_SIZE,
            max_msg,
            pool_exhausted,
        );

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
        attempt: task_key.attempt,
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
                    futures::stream::iter(match rb {
                        Ok(rb) => MessageSlices::new(rb, max_message_bytes),
                        Err(err) => MessageSlices::failed(err),
                    })
                })
                .flatten()
                .map_err(|err| FlightError::Tonic(Box::new(datafusion_error_to_tonic_status(err)))),
        );
    Ok(stream)
}

/// The error a producer stream ends with when the pool cannot reserve an oversized row: the
/// typed `ResourcesExhausted`, as the status the consumer decodes.
fn pool_exhausted(error: DataFusionError) -> FlightError {
    FlightError::Tonic(Box::new(datafusion_error_to_tonic_status(error)))
}

/// [DistributedConfig::max_message_bytes]: the slices of one batch, in row order, of at most
/// `max` bytes of data each (`ArrayData::get_slice_memory_size`, the bytes the slice itself
/// covers; each [`Iterator::next`] holds one slice and the batch's untouched row ranges, which
/// are views, so at most one compacted copy is alive besides the input).
///
/// A batch over `max` is first compacted (`compact_slice`): a slice of a view or dictionary
/// array keeps all of its source's buffers, and a slice of a list, map, union or run-end array
/// keeps all of its source's values, which would be encoded whole and which
/// `get_slice_memory_size` counts whole. Only if the compacted batch is still over `max` is it
/// halved by rows. A single row whose own bytes are over `max` cannot be split and is sent as
/// one message: the row fits the statement, and whether the worker can hold it is the memory
/// pool's answer, not this bound's (`spawn_select_all` reserves a message above the bound with
/// `try_grow` and fails the stream with `ResourcesExhausted` only if the pool cannot).
/// A row that fits is never refused. `0` sends every batch as it is.
struct MessageSlices {
    pending: Vec<RecordBatch>,
    max: usize,
    error: Option<DataFusionError>,
}

enum Fit {
    Whole(RecordBatch),
    Halves(RecordBatch, RecordBatch),
}

impl MessageSlices {
    fn new(batch: RecordBatch, max: usize) -> Self {
        Self {
            pending: vec![batch],
            max,
            error: None,
        }
    }

    /// A stream that yields `error` and ends: the input stream failed.
    fn failed(error: DataFusionError) -> Self {
        Self {
            pending: Vec::new(),
            max: 0,
            error: Some(error),
        }
    }

    fn fit(&self, batch: RecordBatch) -> datafusion::common::Result<Fit, DataFusionError> {
        let rows = batch.num_rows();
        if self.max == 0 || rows == 0 || slice_bytes(&batch)? <= self.max {
            return Ok(Fit::Whole(batch));
        }
        let batch = compact_slice(batch)?;
        if rows == 1 || slice_bytes(&batch)? <= self.max {
            Ok(Fit::Whole(batch))
        } else {
            let half = rows / 2;
            Ok(Fit::Halves(
                batch.slice(0, half),
                batch.slice(half, rows - half),
            ))
        }
    }
}

impl Iterator for MessageSlices {
    type Item = datafusion::common::Result<RecordBatch, DataFusionError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = self.error.take() {
            return Some(Err(error));
        }
        while let Some(batch) = self.pending.pop() {
            match self.fit(batch) {
                Ok(Fit::Whole(batch)) => return Some(Ok(batch)),
                // The second half goes in first so the first half comes out first.
                Ok(Fit::Halves(first, second)) => {
                    self.pending.push(second);
                    self.pending.push(first);
                }
                Err(error) => {
                    self.pending.clear();
                    return Some(Err(error));
                }
            }
        }
        None
    }
}

/// [`MessageSlices`] collected: the slices a test compares.
#[cfg(test)]
fn split_to_message_bytes(
    batch: RecordBatch,
    max: usize,
) -> datafusion::common::Result<Vec<RecordBatch>, DataFusionError> {
    MessageSlices::new(batch, max).collect()
}

/// The bytes of data `batch` covers: what the encoder writes for it, less the IPC framing.
fn slice_bytes(batch: &RecordBatch) -> datafusion::common::Result<usize, DataFusionError> {
    batch.columns().iter().try_fold(0usize, |sum, column| {
        Ok(sum.saturating_add(column.to_data().get_slice_memory_size()?))
    })
}

/// Whether a slice of an array of this type still keeps the values of its source: a list's
/// child is never sliced with it (nor a map's, a union's or a run-end array's), a struct and a
/// fixed-size list slice their children, so only one that holds such a type does.
fn shares_values(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Map(..)
        | DataType::Union(..)
        | DataType::RunEndEncoded(..) => true,
        DataType::FixedSizeList(field, _) => shares_values(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| shares_values(field.data_type())),
        _ => false,
    }
}

/// A batch whose columns own only what their rows reference: a column that shares values with
/// its source is copied (`MutableArrayData` extends exactly the referenced child ranges, for
/// every nested type), then [`collect_garbage`] shrinks dictionaries and view buffers at any
/// depth. A batch that is halved again and again is compacted again at each level: O(n log n)
/// bytes copied for one wide batch, one slice at a time.
fn compact_slice(batch: RecordBatch) -> datafusion::common::Result<RecordBatch, DataFusionError> {
    let (schema, arrays, row_count) = batch.into_parts();
    let arrays = arrays
        .into_iter()
        .map(|array| {
            let mut data = array.to_data();
            if shares_values(data.data_type()) {
                let mut copy = MutableArrayData::new(vec![&data], false, data.len());
                copy.try_extend(0, 0, data.len())?;
                data = copy.freeze();
            }
            Ok(make_array(collect_garbage(data)?))
        })
        .collect::<datafusion::common::Result<Vec<_>, DataFusionError>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )?)
}

/// `data` with the unreferenced values of every dictionary and the unreferenced buffers of
/// every view array in it dropped, however deep (a dictionary's own values included): a list,
/// struct or map of such a column keeps them as long as one of its rows does not. Lengths are
/// unchanged, so the parents are rebuilt around the compacted children as they are.
fn collect_garbage(data: ArrayData) -> datafusion::common::Result<ArrayData, DataFusionError> {
    let data = match data.data_type().clone() {
        DataType::Dictionary(..) => {
            let array = make_array(data);
            let Some(dictionary) = array.as_any_dictionary_opt() else {
                return Ok(array.to_data());
            };
            garbage_collect_any_dictionary(dictionary)?.to_data()
        }
        DataType::Utf8View => return Ok(make_array(data).as_string_view().gc().to_data()),
        DataType::BinaryView => return Ok(make_array(data).as_binary_view().gc().to_data()),
        _ => data,
    };
    if data.child_data().is_empty() {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(collect_garbage)
        .collect::<datafusion::common::Result<Vec<_>, DataFusionError>>()?;
    Ok(data.into_builder().child_data(children).build()?)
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
    use super::super::errors::map_status_to_datafusion_error;
    use super::super::spawn_select_all::spawn_select_all;
    use super::{
        RECORD_BATCH_BUFFER_SIZE, build_flight_data_stream, pool_exhausted, split_to_message_bytes,
    };
    use arrow_flight::FlightData;
    use arrow_flight::encode::FlightDataEncoder;
    use arrow_flight::error::FlightError;
    use datafusion::arrow::array::{
        Array, ArrayData, ArrayRef, BinaryArray, BinaryViewArray, DictionaryArray, Int32Array,
        Int64Array, Int64Builder, LargeStringArray, ListArray, ListBuilder, MapBuilder, RunArray,
        StringArray, StringBuilder, StringDictionaryBuilder, StringViewArray, StringViewBuilder,
        StructArray, UnionArray,
    };
    use datafusion::arrow::buffer::ScalarBuffer;
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Int64Type, UnionFields};
    use datafusion::arrow::ipc::{CompressionType, MessageHeader, root_as_message};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::DataFusionError;
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::{Stream, StreamExt, TryStreamExt};
    use std::sync::Arc;
    use std::time::Duration;

    // ---- batches, one builder per column kind -------------------------------------------------

    fn batch_of(name: &str, array: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([(name, array)]).unwrap()
    }

    /// An `Int64` id and a `Utf8` payload of `payload` bytes per row.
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

    fn large_utf8(rows: usize, payload: usize) -> RecordBatch {
        let array = LargeStringArray::from_iter_values((0..rows).map(|_| "x".repeat(payload)));
        batch_of("l", Arc::new(array))
    }

    fn binary(rows: usize, payload: usize) -> RecordBatch {
        let values = vec![vec![7u8; payload]; rows];
        batch_of("b", Arc::new(BinaryArray::from_iter_values(values.iter())))
    }

    /// `rows` rows of `bytes` pseudo-random bytes in a `Binary` column: no codec shrinks them,
    /// so a message is as long on the wire as it is in memory.
    fn noise(rows: usize, bytes: usize) -> RecordBatch {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let values: Vec<Vec<u8>> = (0..rows)
            .map(|_| {
                (0..bytes)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        (state >> 24) as u8
                    })
                    .collect()
            })
            .collect();
        batch_of("n", Arc::new(BinaryArray::from_iter_values(values.iter())))
    }

    fn binary_view(rows: usize, payload: usize) -> RecordBatch {
        let values = vec![vec![7u8; payload]; rows];
        batch_of(
            "bv",
            Arc::new(BinaryViewArray::from_iter_values(values.iter())),
        )
    }

    /// Every third id and every fourth payload null: the validity bitmaps are part of the bytes.
    fn nullable(rows: usize, payload: usize) -> RecordBatch {
        let ids = Int64Array::from_iter((0..rows).map(|i| (i % 3 != 0).then_some(i as i64)));
        let text =
            StringArray::from_iter((0..rows).map(|i| (i % 4 != 0).then(|| "y".repeat(payload))));
        RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as ArrayRef),
            ("t", Arc::new(text) as ArrayRef),
        ])
        .unwrap()
    }

    /// Rows with no value bytes at all: a slice is its offsets and nothing else.
    fn empty_strings(rows: usize) -> RecordBatch {
        batch_of(
            "e",
            Arc::new(StringArray::from_iter_values((0..rows).map(|_| ""))),
        )
    }

    fn int64s(rows: usize) -> RecordBatch {
        batch_of("n", Arc::new(Int64Array::from_iter_values(0..rows as i64)))
    }

    /// Every row has its own dictionary value: a slice of the keys keeps all of the values.
    fn dictionary(rows: usize, payload: usize) -> RecordBatch {
        let mut builder = StringDictionaryBuilder::<Int32Type>::new();
        for row in 0..rows {
            builder
                .append(format!("{row}:{}", "d".repeat(payload)))
                .unwrap();
        }
        batch_of("d", Arc::new(builder.finish()))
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
        batch_of("l", Arc::new(list_array(rows, per_row)))
    }

    /// The same lists one level down, in a struct: slicing a struct slices its children, but not
    /// a list child's own values.
    fn struct_of_list_batch(rows: usize, per_row: usize) -> RecordBatch {
        let list = list_array(rows, per_row);
        let field = Arc::new(Field::new("l", list.data_type().clone(), true));
        batch_of(
            "s",
            Arc::new(StructArray::from(vec![(field, Arc::new(list) as ArrayRef)])),
        )
    }

    /// Lists of `per_row` 32 byte strings: variable-length values inside a list.
    fn list_of_utf8(rows: usize, per_row: usize) -> RecordBatch {
        let mut builder = ListBuilder::new(StringBuilder::new());
        for _ in 0..rows {
            for _ in 0..per_row {
                builder.values().append_value("v".repeat(32));
            }
            builder.append(true);
        }
        batch_of("ls", Arc::new(builder.finish()))
    }

    fn map_batch(rows: usize, per_row: usize) -> RecordBatch {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for _ in 0..rows {
            for entry in 0..per_row {
                builder.keys().append_value(format!("key-{entry}"));
                builder.values().append_value(entry as i64);
            }
            builder.append(true).unwrap();
        }
        batch_of("m", Arc::new(builder.finish()))
    }

    /// A union of a `Utf8` and an `Int64` child, alternating by row. Dense: a row's offset points
    /// into its own child, so a slice keeps both children whole. Sparse: both children are as
    /// long as the union.
    fn union_batch(rows: usize, payload: usize, dense: bool) -> RecordBatch {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("s", DataType::Utf8, false),
                Field::new("n", DataType::Int64, false),
            ],
        )
        .unwrap();
        let types: ScalarBuffer<i8> = (0..rows).map(|i| (i % 2) as i8).collect();
        let (len_s, len_n) = if dense {
            (rows.div_ceil(2), rows / 2)
        } else {
            (rows, rows)
        };
        let offsets = dense.then(|| {
            (0..rows)
                .map(|i| (i / 2) as i32)
                .collect::<ScalarBuffer<i32>>()
        });
        let strings = StringArray::from_iter_values((0..len_s).map(|_| "u".repeat(payload)));
        let numbers = Int64Array::from_iter_values(0..len_n as i64);
        let children = vec![Arc::new(strings) as ArrayRef, Arc::new(numbers)];
        let union = UnionArray::try_new(fields, types, offsets, children).unwrap();
        batch_of("u", Arc::new(union))
    }

    /// `runs` runs of two rows each over `Utf8` values: a slice keeps every run and value.
    fn run_end_encoded(runs: usize, payload: usize) -> RecordBatch {
        let ends = Int32Array::from_iter_values((1..=runs as i32).map(|run| run * 2));
        let values = StringArray::from_iter_values((0..runs).map(|_| "r".repeat(payload)));
        batch_of(
            "r",
            Arc::new(RunArray::<Int32Type>::try_new(&ends, &values).unwrap()),
        )
    }

    /// Lists of `per_row` 32 byte `Utf8View` values: the view buffers hang off the list's child,
    /// which a slice of the list keeps whole.
    fn list_of_view(rows: usize, per_row: usize) -> RecordBatch {
        let mut builder = ListBuilder::new(StringViewBuilder::new());
        for _ in 0..rows {
            for _ in 0..per_row {
                builder.values().append_value("v".repeat(32));
            }
            builder.append(true);
        }
        batch_of("lv", Arc::new(builder.finish()))
    }

    /// Lists of `per_row` dictionary values, each distinct: the dictionary hangs off the list's
    /// child.
    fn list_of_dictionary(rows: usize, per_row: usize) -> RecordBatch {
        let mut builder = ListBuilder::new(StringDictionaryBuilder::<Int32Type>::new());
        for row in 0..rows {
            for entry in 0..per_row {
                let value = format!("{row}-{entry}:{}", "d".repeat(24));
                builder.values().append(value).unwrap();
            }
            builder.append(true);
        }
        batch_of("ld", Arc::new(builder.finish()))
    }

    /// `array` as the only field of a struct column.
    fn struct_of(array: ArrayRef) -> RecordBatch {
        let field = Arc::new(Field::new("f", array.data_type().clone(), true));
        batch_of("s", Arc::new(StructArray::from(vec![(field, array)])))
    }

    /// A map from a 5 byte key to a 32 byte `Utf8View` value.
    fn map_of_view(rows: usize, per_row: usize) -> RecordBatch {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringViewBuilder::new());
        for _ in 0..rows {
            for entry in 0..per_row {
                builder.keys().append_value(format!("k{entry:04}"));
                builder.values().append_value("v".repeat(32));
            }
            builder.append(true).unwrap();
        }
        batch_of("mv", Arc::new(builder.finish()))
    }

    /// A dictionary whose values are `Utf8View`s of their own, each distinct: the view buffers
    /// hang off the dictionary's values.
    fn dictionary_of_view(rows: usize, payload: usize) -> RecordBatch {
        let keys = Int32Array::from_iter_values(0..rows as i32);
        let values = StringViewArray::from_iter_values(
            (0..rows).map(|row| format!("{row}:{}", "d".repeat(payload))),
        );
        let array = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap();
        batch_of("dv", Arc::new(array))
    }

    /// One batch per column kind the bound has to hold for, each several times over the bound
    /// at [`MAX`]: fixed width, variable length (`Utf8`, `LargeUtf8`, `Binary` and both view
    /// types), validity bitmaps, offsets without values, dictionaries, `List`, `List` of
    /// variable length, `Struct` of `List`, `Map`, `Union` (dense and sparse),
    /// `RunEndEncoded`, and views or dictionaries nested in a `List`, a `Struct` or a `Map`
    /// (their buffers and values are shared with the source however deep they sit).
    /// Many small rows.
    fn cases() -> Vec<(&'static str, RecordBatch)> {
        vec![
            ("utf8", wide(300, 1024)),
            ("large_utf8", large_utf8(300, 1024)),
            ("binary", binary(300, 1024)),
            ("utf8_view", wide_view(300, 1024)),
            ("binary_view", binary_view(300, 1024)),
            ("validity_bitmaps", nullable(2000, 128)),
            ("offsets_only", empty_strings(100_000)),
            ("dictionary", dictionary(300, 1024)),
            ("list", list_batch(512, 16)),
            ("list_of_utf8", list_of_utf8(600, 4)),
            ("struct_of_list", struct_of_list_batch(512, 16)),
            ("map", map_batch(1000, 8)),
            ("dense_union", union_batch(600, 1024, true)),
            ("sparse_union", union_batch(300, 1024, false)),
            ("run_end_encoded", run_end_encoded(300, 1024)),
            ("list_of_view", list_of_view(600, 4)),
            ("list_of_dictionary", list_of_dictionary(600, 4)),
            (
                "struct_of_view",
                struct_of(wide_view(300, 1024).column(1).clone()),
            ),
            (
                "struct_of_dictionary",
                struct_of(dictionary(300, 1024).column(0).clone()),
            ),
            ("map_of_view", map_of_view(500, 8)),
            ("many_small_rows", int64s(200_000)),
        ]
    }

    const MAX: usize = 64 * 1024;

    /// The codecs the encoder can be given: none, zstd, and LZ4 frame (`DistributedConfig`'s
    /// default, `distributed_config.rs:38`, and so what production sends).
    const CODECS: [Option<CompressionType>; 3] = [
        None,
        Some(CompressionType::ZSTD),
        Some(CompressionType::LZ4_FRAME),
    ];

    fn bytes(batch: &RecordBatch) -> usize {
        batch
            .columns()
            .iter()
            .map(|column| column.to_data().get_slice_memory_size().unwrap())
            .sum()
    }

    fn stream_of(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            batches[0].schema(),
            futures::stream::iter(batches.into_iter().map(Ok::<_, DataFusionError>)),
        ))
    }

    async fn encode(
        batch: &RecordBatch,
        compression: Option<CompressionType>,
        max: usize,
    ) -> Vec<FlightData> {
        build_flight_data_stream(stream_of(vec![batch.clone()]), compression, max)
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    // ---- the IPC framing, derived from the format ---------------------------------------------
    //
    // The bound counts the data of a slice (`get_slice_memory_size`); a message on the wire also
    // carries its IPC framing. Each constant below is an upper bound read off the Arrow IPC
    // format (format/Message.fbs, format/Schema.fbs and the stream-format description), not off
    // a measurement. A message is `FlightData { data_header, data_body }`; `data_header` is the
    // flatbuffer `Message` without the stream's 4 byte continuation marker and 4 byte length
    // prefix (the stream writer adds them, the Flight encoder does not; both are counted anyway).
    //
    // Fixed part, per message (a record batch, and a dictionary batch for each dictionary column):
    //   continuation marker and length prefix                       8
    //   `Message` table: vtable of 5 fields (2 + 2 + 5 * 2)        14
    //     table: soffset 4, version 2, header_type 1, header 4,
    //     body_length 8, custom_metadata 4, alignment             <= 32
    //   `RecordBatch` table: vtable of 5 fields                    14
    //     table: soffset 4, length 8, nodes 4, buffers 4,
    //     compression 4, variadic counts 4, alignment             <= 36
    //   `BodyCompression` table (vtable 8, table 8)                 16
    //   the three vectors' length prefixes (nodes, buffers, variadic counts)   3 * 4 = 12
    //   `DictionaryBatch` table (id 8, data 4, is_delta 1, vtable 8, alignment)  <= 24
    //   flatbuffer root offset and builder padding, <= 7 per object, 8 objects  <= 56
    //                                                            sum <= 212 < 256
    // Per node (a `FieldNode`, 16 bytes: length and null count as two i64) plus, for a view
    // column, one i64 variadic buffer count: 16 + 8.
    // Per buffer: a `Buffer` descriptor in the metadata (offset and length, two i64): 16; the
    // body pads every buffer to the writer's alignment (`IpcWriteOptions::default`: 64): <= 63;
    // and when the body is compressed each buffer starts with an 8 byte uncompressed length: 8.
    // Every node has a validity buffer descriptor, empty when it has no nulls, and each data
    // buffer of its layout (`ArrayData::buffers`).
    const IPC_FIXED: usize = 256;
    const IPC_PER_NODE: usize = 16 + 8;
    const IPC_PER_BUFFER: usize = 16 + 63 + 8;

    /// Nodes, buffers and dictionary columns an IPC message set describes for `data`: one node
    /// per array and child, a validity buffer plus the data buffers of each.
    fn ipc_counts(data: &ArrayData) -> (usize, usize, usize) {
        let dictionary = usize::from(matches!(data.data_type(), DataType::Dictionary(..)));
        let (mut nodes, mut buffers, mut dictionaries) = (1, data.buffers().len() + 1, dictionary);
        for child in data.child_data() {
            let (n, b, d) = ipc_counts(child);
            nodes += n;
            buffers += b;
            dictionaries += d;
        }
        (nodes, buffers, dictionaries)
    }

    fn ipc_framing(part: &RecordBatch) -> usize {
        let (mut nodes, mut buffers, mut dictionaries) = (0, 0, 0);
        for column in part.columns() {
            let (n, b, d) = ipc_counts(&column.to_data());
            nodes += n;
            buffers += b;
            dictionaries += d;
        }
        IPC_FIXED * (1 + dictionaries) + nodes * IPC_PER_NODE + buffers * IPC_PER_BUFFER
    }

    /// The bytes on the wire of each slice: its record-batch message and the dictionary messages
    /// sent before it.
    fn wire_bytes_per_slice(sent: &[FlightData]) -> Vec<usize> {
        let (mut out, mut acc) = (Vec::new(), 0);
        for data in sent {
            let kind = root_as_message(&data.data_header).unwrap().header_type();
            if kind == MessageHeader::Schema {
                continue;
            }
            acc += data.data_header.len() + data.data_body.len();
            if kind == MessageHeader::RecordBatch {
                out.push(std::mem::take(&mut acc));
            }
        }
        out
    }

    // ---- the tests ----------------------------------------------------------------------------

    /// (b), (c), (d), (e), (g) and the framing: every column kind is split into slices under the
    /// bound, in row order and without loss, and what the real encoder writes for each slice
    /// is at most its data plus the derived framing (and so at most the bound plus it), plain
    /// and zstd-compressed.
    #[tokio::test]
    async fn every_column_kind_splits_under_the_bound_and_encodes_within_the_derived_framing() {
        for compression in CODECS {
            for (name, batch) in cases() {
                let parts = split_to_message_bytes(batch.clone(), MAX)
                    .unwrap_or_else(|err| panic!("{name}: a batch that fits was refused: {err}"));
                assert!(parts.len() > 1, "{name}: not split");
                for part in &parts {
                    assert!(
                        bytes(part) <= MAX,
                        "{name}: a slice of {} bytes",
                        bytes(part)
                    );
                }
                assert_eq!(
                    concat_batches(&batch.schema(), &parts).unwrap(),
                    batch,
                    "{name}: rows lost or reordered"
                );
                let wire = wire_bytes_per_slice(&encode(&batch, compression, MAX).await);
                assert_eq!(
                    wire.len(),
                    parts.len(),
                    "{name}: one record batch per slice"
                );
                for (wire, part) in wire.iter().zip(&parts) {
                    let framing = ipc_framing(part);
                    assert!(
                        *wire <= bytes(part) + framing && *wire <= MAX + framing,
                        "{name} {compression:?}: {wire} bytes on the wire for a slice of {} bytes \
                         and {framing} bytes of derived framing",
                        bytes(part)
                    );
                }
            }
        }
    }

    /// (f) A row that fits is never refused, however its batch got there: a one-row slice of a
    /// big batch still keeps its source's buffers, values or dictionary, and must be measured
    /// by its own bytes, and what the real encoder writes for it is within the derived framing,
    /// in every codec. (Hard rule: a `ResourcesExhausted` for a row that fits is a defect.)
    #[tokio::test]
    async fn a_one_row_slice_of_a_big_batch_is_not_refused_in_any_column_kind() {
        for compression in CODECS {
            for (name, batch) in cases() {
                let row = batch.slice(5, 1);
                let parts = split_to_message_bytes(row.clone(), MAX).unwrap_or_else(|err| {
                    panic!("{name}: a row of its own {} bytes: {err}", bytes(&row))
                });
                assert_eq!(parts.len(), 1, "{name}");
                assert_eq!(parts[0], row, "{name}");
                let wire = wire_bytes_per_slice(&encode(&row, compression, MAX).await);
                assert_eq!(wire.len(), 1, "{name}: one record batch");
                let limit = bytes(&parts[0]) + ipc_framing(&parts[0]);
                assert!(
                    wire[0] <= limit,
                    "{name} {compression:?}: {} bytes on the wire, limit {limit}",
                    wire[0]
                );
            }
        }
    }

    /// (f) The same through a dictionary's values: a row of a `Dictionary` of views is measured
    /// by its own view bytes, and the batch splits under the bound.
    #[test]
    fn a_dictionary_of_views_is_compacted_through_its_values() {
        let batch = dictionary_of_view(300, 1024);
        let row = batch.slice(5, 1);
        let parts = split_to_message_bytes(row.clone(), MAX)
            .unwrap_or_else(|err| panic!("a row of its own {} bytes: {err}", bytes(&row)));
        assert_eq!(parts, vec![row]);
        let parts = split_to_message_bytes(batch.clone(), MAX).unwrap();
        assert!(parts.len() > 1);
        assert!(parts.iter().all(|part| bytes(part) <= MAX));
        assert_eq!(concat_batches(&batch.schema(), &parts).unwrap(), batch);
    }

    /// (f) A single row above the bound is not refused by the split: it is sent whole and
    /// alone, in plain and nested columns, measured by its own bytes (the pool decides whether
    /// the worker can hold it, `spawn_select_all`).
    #[test]
    fn a_row_above_the_bound_is_sent_whole_and_alone_in_plain_and_nested_columns() {
        let rows = [
            ("utf8", wide(4, 4096)),
            ("utf8_view", wide_view(4, 4096)),
            ("list", list_batch(4, 1000)),
            ("struct_of_list", struct_of_list_batch(4, 1000)),
            ("list_of_view", list_of_view(4, 1000)),
            ("list_of_dictionary", list_of_dictionary(4, 100)),
            (
                "struct_of_view",
                struct_of(wide_view(4, 4096).column(1).clone()),
            ),
            ("map_of_view", map_of_view(4, 100)),
        ];
        for (name, batch) in rows {
            let parts = split_to_message_bytes(batch.clone(), 1024)
                .unwrap_or_else(|err| panic!("{name}: a row was refused by the split: {err}"));
            assert_eq!(parts.len(), 4, "{name}");
            for part in &parts {
                assert_eq!(part.num_rows(), 1, "{name}");
                assert!(bytes(part) > 1024, "{name}: the row is not above the bound");
            }
            assert_eq!(
                concat_batches(&batch.schema(), &parts).unwrap(),
                batch,
                "{name}"
            );
        }
    }

    /// (f) `0` and a fitting batch are sent whole, and so is a single row just under the bound.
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
        let one = wide(1, 60 * 1024);
        assert_eq!(split_to_message_bytes(one.clone(), MAX).unwrap(), vec![one]);
    }

    /// (g) Many small rows make few slices: halving cannot cut below half the bound.
    #[test]
    fn many_small_rows_make_few_slices() {
        let batch = int64s(200_000);
        let parts = split_to_message_bytes(batch.clone(), MAX).unwrap();
        assert!(
            parts.len() <= 3 * bytes(&batch).div_ceil(MAX),
            "{}",
            parts.len()
        );
    }

    /// (a) A plain column is cut into row ranges of the same buffers: the split copies nothing
    /// for it. Only a column whose slice keeps its source's values (views, dictionaries, lists)
    /// is copied, one batch at a time (`MessageSlices` is an iterator: a slice is produced when
    /// it is asked for), so besides the input batch at most one copy of one slice is alive.
    #[test]
    fn a_plain_column_is_split_without_a_copy() {
        let batch = wide(300, 1024);
        let source = batch.column(1).to_data();
        let parts = split_to_message_bytes(batch.clone(), MAX).unwrap();
        assert!(parts.len() > 1);
        for part in &parts {
            let data = part.column(1).to_data();
            assert_eq!(
                data.buffers()[1].as_ptr(),
                source.buffers()[1].as_ptr(),
                "a slice of a plain column must share its source's value buffer"
            );
        }
    }

    /// What a stream's messages hold in the pool, per message at most the bound plus the framing
    /// of a `wide` slice: two nodes, five buffers.
    fn wide_message_bound(max: usize) -> usize {
        max + IPC_FIXED + 2 * IPC_PER_NODE + 5 * IPC_PER_BUFFER
    }

    /// The worker's merge of its partition streams, as `execute_task` builds it: over `pool`,
    /// with `max` as the message bound.
    fn merge(
        encoders: Vec<FlightDataEncoder>,
        pool: &Arc<dyn MemoryPool>,
        max: usize,
    ) -> impl Stream<Item = Result<FlightData, FlightError>> {
        spawn_select_all(
            encoders,
            Arc::clone(pool),
            RECORD_BATCH_BUFFER_SIZE,
            max,
            pool_exhausted,
        )
    }

    /// Reads `merged` slowly (each poll comes after a pause that lets the producers fill their
    /// channels): everything it yields, and the most `pool` held meanwhile.
    async fn read_slowly(
        merged: impl Stream<Item = Result<FlightData, FlightError>>,
        pool: &Arc<dyn MemoryPool>,
    ) -> (usize, Vec<Result<FlightData, FlightError>>) {
        let mut merged = Box::pin(merged);
        let (mut peak, mut items) = (0, Vec::new());
        loop {
            tokio::time::sleep(Duration::from_millis(2)).await;
            peak = peak.max(pool.reserved());
            match merged.next().await {
                Some(item) => items.push(item),
                None => return (peak, items),
            }
        }
    }

    /// `streams` producers of `wide` batches, merged as the worker merges its partitions
    /// (`spawn_select_all` over one pool), read by a slow consumer: the most the pool held and
    /// the messages received.
    async fn pool_peak_with_a_slow_consumer(streams: usize, max: usize) -> (usize, usize) {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let encoders = (0..streams)
            .map(|_| {
                build_flight_data_stream(stream_of(vec![wide(64, 1024); 20]), None, max).unwrap()
            })
            .collect();
        let mut merged = Box::pin(merge(encoders, &pool, max));
        let (mut peak, mut messages) = (0, 0);
        loop {
            tokio::time::sleep(Duration::from_millis(2)).await;
            peak = peak.max(pool.reserved());
            match merged.next().await {
                Some(message) => {
                    message.unwrap();
                    messages += 1;
                }
                None => return (peak, messages),
            }
        }
    }

    /// (i) and (h) Backpressure: a slow consumer holds each producer to its channel plus the
    /// message in hand, `RECORD_BATCH_BUFFER_SIZE + 1` messages of at most the bound plus
    /// framing, for one producer and for four sharing a pool; unbounded, the same producers
    /// hold several times that (so the bound is what the assertion measures).
    #[tokio::test]
    async fn a_slow_consumer_holds_the_pool_to_the_bound_per_stream() {
        let max = 16 * 1024;
        for streams in [1, 4] {
            let ceiling = streams * (RECORD_BATCH_BUFFER_SIZE + 1) * wide_message_bound(max);
            let (peak, messages) = pool_peak_with_a_slow_consumer(streams, max).await;
            assert!(messages > streams * 20, "{messages} messages");
            assert!(
                peak <= ceiling,
                "{streams} streams held {peak} bytes, over {ceiling}"
            );
            let (unbounded, _) = pool_peak_with_a_slow_consumer(streams, 0).await;
            assert!(
                unbounded > ceiling,
                "{streams} unbounded streams held only {unbounded} bytes: the bound is not what \
                 holds {peak} under {ceiling}"
            );
        }
    }

    async fn settled(pool: &Arc<dyn MemoryPool>) -> usize {
        for _ in 0..200 {
            if pool.reserved() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        pool.reserved()
    }

    /// (j) Cancellation mid-stream: dropping the merged stream with messages still queued
    /// returns the pool to zero.
    #[tokio::test]
    async fn dropping_the_stream_mid_way_returns_the_pool_to_zero() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let encoders = (0..4)
            .map(|_| {
                build_flight_data_stream(stream_of(vec![wide(64, 1024); 20]), None, 16 * 1024)
                    .unwrap()
            })
            .collect();
        let mut merged = Box::pin(merge(encoders, &pool, 16 * 1024));
        for _ in 0..3 {
            merged.next().await.unwrap().unwrap();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            pool.reserved() > 0,
            "nothing was queued: the test proves nothing"
        );
        drop(merged);
        assert_eq!(
            settled(&pool).await,
            0,
            "the pool kept bytes after the drop"
        );
    }

    /// (j) and (f) A row larger than the pool, in the middle of a stream: the messages before it
    /// arrive, then the stream ends with the typed `ResourcesExhausted` (through the status the
    /// consumer decodes), because the pool cannot reserve the row, and the pool returns to zero.
    #[tokio::test]
    async fn a_row_larger_than_the_pool_ends_the_stream_typed_and_releases_the_pool() {
        let pool = greedy(32 * 1024);
        let batches = vec![noise(4, 1024), noise(1, 64 * 1024), noise(4, 1024)];
        let encoder = build_flight_data_stream(stream_of(batches), None, 8 * 1024).unwrap();
        let items: Vec<_> = merge(vec![encoder], &pool, 8 * 1024).collect().await;
        assert!(items.len() >= 2, "{} items", items.len());
        assert!(items[..items.len() - 1].iter().all(Result::is_ok));
        match items.into_iter().last().unwrap() {
            Err(FlightError::Tonic(status)) => {
                let err = map_status_to_datafusion_error(*status);
                assert!(
                    matches!(err, DataFusionError::ResourcesExhausted(_)),
                    "{err:?}"
                );
            }
            other => panic!("the stream did not end with the typed refusal: {other:?}"),
        }
        assert_eq!(settled(&pool).await, 0);
    }

    /// The statement budget and the planned message count of IR9 L3 (a wide plan): the
    /// per-message share is `BUDGET / 4 / 180`, about 23 KiB.
    const BUDGET: usize = 16 * 1024 * 1024;
    const SHARE: usize = BUDGET / 4 / 180;

    fn greedy(limit: usize) -> Arc<dyn MemoryPool> {
        Arc::new(GreedyMemoryPool::new(limit))
    }

    /// (f) Main 2648: a row of twice the per-message share at a 16 MiB budget fits the
    /// statement, so it is sent, whole and alone, in every codec: it is reserved in the pool
    /// while it is queued and the pool is back to zero after the send. (The row is random bytes,
    /// so no codec shrinks it below the share.)
    #[tokio::test]
    async fn a_row_of_twice_the_message_share_is_sent_when_the_pool_can_reserve_it() {
        let row = noise(1, 2 * SHARE);
        for compression in CODECS {
            let pool = greedy(BUDGET);
            let batches = vec![noise(8, 1024), row.clone(), noise(8, 1024)];
            let encoder = build_flight_data_stream(stream_of(batches), compression, SHARE).unwrap();
            let (peak, items) = read_slowly(merge(vec![encoder], &pool, SHARE), &pool).await;
            let sent: Vec<FlightData> = items
                .into_iter()
                .collect::<Result<_, _>>()
                .unwrap_or_else(|err| panic!("{compression:?}: the row was refused: {err:?}"));
            let wire = wire_bytes_per_slice(&sent);
            assert_eq!(wire.len(), 3, "{compression:?}");
            assert!(
                wire[1] >= 2 * SHARE,
                "{compression:?}: the row went as {} bytes",
                wire[1]
            );
            assert!(
                peak >= wire[1],
                "{compression:?}: the row was not reserved: the pool peaked at {peak}"
            );
            assert_eq!(
                settled(&pool).await,
                0,
                "{compression:?}: bytes left in the pool"
            );
        }
    }

    /// `streams` producers of ten `row` byte rows each, merged over `pool` and read slowly:
    /// the most the pool held, and what the consumer got.
    async fn oversized_streams(
        streams: usize,
        row: usize,
        max: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> (usize, Vec<Result<FlightData, FlightError>>) {
        let encoders = (0..streams)
            .map(|_| {
                build_flight_data_stream(stream_of(vec![noise(1, row); 10]), None, max).unwrap()
            })
            .collect();
        read_slowly(merge(encoders, pool, max), pool).await
    }

    /// (h) Main 2648: rows above the bound, from several streams of one worker at once, never
    /// hold more than the pool can reserve (a schema message of each stream is below the bound
    /// and grows unchecked: that is the slack). The streams the pool cannot serve end typed;
    /// the others deliver rows; the pool returns to zero. Without the pool's check the same
    /// streams hold several times the limit.
    #[tokio::test]
    async fn oversized_rows_from_many_streams_never_hold_more_than_the_pool() {
        let (streams, row, max) = (8, 40 * 1024, 16 * 1024);
        let limit = 6 * (row + 1024);
        let slack = streams * 4096;
        let pool = greedy(limit);
        let (peak, items) = oversized_streams(streams, row, max, &pool).await;
        assert!(peak <= limit + slack, "the pool held {peak} of {limit}");
        assert!(items.iter().any(Result::is_err), "no stream was refused");
        let sent: Vec<FlightData> = items
            .iter()
            .filter_map(|i| i.as_ref().ok().cloned())
            .collect();
        assert!(!wire_bytes_per_slice(&sent).is_empty(), "no row was sent");
        assert_eq!(settled(&pool).await, 0);

        let unbounded: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let (demand, _) = oversized_streams(streams, row, max, &unbounded).await;
        assert!(
            demand > limit + slack,
            "the streams only asked for {demand} bytes: the limit of {limit} is not what held them"
        );
    }
}
