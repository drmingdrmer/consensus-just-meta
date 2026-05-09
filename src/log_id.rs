use crate::Epoch;
use crate::LogIndex;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogId {
    pub epoch: Epoch,
    pub index: LogIndex,
}

impl LogId {
    pub fn new(epoch: Epoch, index: LogIndex) -> Self {
        Self { epoch, index }
    }
}
