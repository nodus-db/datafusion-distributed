use crate::protocol::in_process::InProcessWorkerClient;
use crate::worker::WeakWorker;
use crate::{Worker, WorkerChannel};
use datafusion::execution::TaskContext;
use std::sync::Arc;
use url::Url;

/// Context injected to the [datafusion::prelude::SessionConfig] extensions that provides
/// information about the presence of a [Worker] locally.
///
/// This information can be used for executing tasks locally bypassing remote comms if the tasks
/// that needs to be remotely executed happens to be owned by this same worker.
pub struct LocalWorkerContext {
    /// The [Worker] present in the current process, and ready answer to [WorkerChannel] method
    /// invocations locally.
    pub(crate) local_worker: LocalWorkerRef,
    /// The URL of the [Worker] in scope. When trying to reach to a target URL that happens
    /// to be the same as this one, local comms are preferred instead.
    pub(crate) self_url: Url,
}

impl LocalWorkerContext {
    pub(crate) fn from_ctx(ctx: &Arc<TaskContext>) -> Option<Arc<Self>> {
        ctx.session_config().get_extension::<Self>()
    }

    pub(crate) fn to_worker_channel(&self) -> Box<dyn WorkerChannel> {
        Box::new(InProcessWorkerClient::new(self.local_worker.clone()))
    }
}

/// How a context reaches its [Worker]. A coordinator's context holds the worker; a context that
/// lives inside the worker's own task data holds only [WeakWorker], so the task data and the
/// worker's task cache are not a reference cycle.
#[derive(Clone)]
pub(crate) enum LocalWorkerRef {
    Strong(Worker),
    Weak(WeakWorker),
}

impl LocalWorkerRef {
    /// The worker, or `None` when only a weak reference was kept and every handle is gone.
    pub(crate) fn get(&self) -> Option<Worker> {
        match self {
            Self::Strong(worker) => Some(worker.clone()),
            Self::Weak(worker) => worker.upgrade(),
        }
    }
}
