//! [`PrepareReply`] — response to [`crate::PrepareRequest`].

use crate::Epoch;
use crate::log_id::LogId;

/// Response to a [`crate::PrepareRequest`].
///
/// Carries the responder's local state regardless of whether the
/// vote was granted. When `granted == false`, the candidate uses
/// the responder's `epoch` and `last_log_id` to determine which
/// condition caused the rejection — a stale epoch, or a stale
/// last [`LogId`]. See `DESIGN.md` §7.1 and §8.3.
#[derive(Debug, Clone)]
pub struct PrepareReply {
    /// Whether the responder granted the vote.
    pub granted: bool,

    /// The responder's local current epoch at the time of reply.
    pub epoch: Epoch,

    /// The responder's last [`LogId`], or `None` if its log is
    /// empty.
    pub last_log_id: Option<LogId>,
}
