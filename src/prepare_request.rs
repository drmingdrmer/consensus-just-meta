//! [`PrepareRequest`] — leader-election RPC.
//!
//! A candidate sends this to the other nodes when it tries to
//! become leader for a new [`Epoch`]. The reply is a
//! [`crate::PrepareReply`]. See `DESIGN.md` §7.1 and §8.

use crate::Epoch;
use crate::log_id::LogId;

/// Leader-election request.
///
/// Carries the candidate's chosen [`Epoch`] (the next epoch past
/// every epoch the candidate has observed) and the candidate's
/// last [`LogId`], used by the voter to compare log freshness.
#[derive(Debug, Clone)]
pub struct PrepareRequest {
    /// The candidate's chosen epoch — the identity of this
    /// candidacy. Voters reject if this is below their own
    /// current epoch.
    pub epoch: Epoch,

    /// The candidate's last [`LogId`], or `None` if its log is
    /// empty. Voters compare this against their own last `LogId`
    /// to gate freshness — a candidate whose log is no fresher
    /// than the voter's is rejected.
    pub last_log_id: Option<LogId>,
}
