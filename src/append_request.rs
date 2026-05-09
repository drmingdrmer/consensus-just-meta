//! [`AppendRequest`] — log-replication RPC.
//!
//! Sent by an established leader to each follower to extend the
//! follower's log by one [`LogId`]. The reply is a
//! [`crate::AppendReply`]. See `DESIGN.md` §9.

use crate::Epoch;
use crate::log_id::LogId;

/// Replication request — "extend your log with this entry".
///
/// The follower accepts iff `epoch` is at least the follower's
/// current epoch and `prev_log_id` matches its log's tail (or
/// `None` and the follower's log is empty). On a `prev_log_id`
/// mismatch, the follower truncates the divergent suffix before
/// applying.
#[derive(Debug)]
pub struct AppendRequest {
    /// The leader's epoch.
    pub epoch: Epoch,

    /// The [`LogId`] expected immediately before `log_id` on the
    /// follower's log. `None` means "append at the very start"
    /// (the follower's log should be empty).
    pub prev_log_id: Option<LogId>,

    /// The new [`LogId`] to append.
    pub log_id: LogId,
}
