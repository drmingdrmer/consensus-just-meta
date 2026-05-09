//! [`AppendReply`] — response to [`crate::AppendRequest`].

use crate::Epoch;
use crate::log_id::LogId;

/// Response to an [`crate::AppendRequest`].
///
/// `epoch` reports the follower's current epoch. `matched_log_id`
/// is the [`LogId`] the follower successfully extended its log to;
/// `None` means the request was rejected (stale epoch, or
/// `prev_log_id` did not match the follower's tail). See
/// `DESIGN.md` §9.
#[derive(Debug)]
pub struct AppendReply {
    /// The follower's current epoch at the time of reply. The
    /// leader uses this to detect that it has been superseded
    /// (`epoch > leader.epoch`).
    pub epoch: Epoch,

    /// The [`LogId`] the follower extended its log to, or `None`
    /// if the request was rejected.
    pub matched_log_id: Option<LogId>,
}
