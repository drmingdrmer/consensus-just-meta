use std::sync::Arc;

use tokio::sync::Semaphore;

use crate::NodeId;
use crate::log_id::LogId;

#[derive(Debug)]
pub struct ReplicationState {
    pub target: NodeId,

    pub matched_log_id: Option<LogId>,

    pub inflight: Arc<Semaphore>,
}

impl ReplicationState {
    pub fn new(target: NodeId) -> Self {
        Self {
            target,
            matched_log_id: None,
            inflight: Arc::new(Semaphore::new(1)),
        }
    }
}
