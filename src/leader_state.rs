//! [`LeaderState`] — Core-side state held when this node is a
//! candidate or an established leader.
//!
//! Followers carry no leader state (`leader: None` on Core).
//! Candidates and established leaders carry a `LeaderState`
//! (`leader: Some(_)`); the `established` flag distinguishes the
//! two.

use std::collections::BTreeMap;
use std::collections::HashSet;

use crate::Epoch;
use crate::NodeId;
use crate::ReplicationState;
use crate::log_id::LogId;

/// Election / leadership state.
///
/// Present on a node that has issued a [`crate::PrepareRequest`]
/// for its own candidacy and not yet stepped down. While present,
/// the running tally of granted votes accumulates as replies
/// arrive; once the tally reaches quorum, the leader is
/// **established** and may serve application writes (see
/// `DESIGN.md` §8.4 and §9).
#[derive(Debug)]
pub(crate) struct LeaderState {
    /// The epoch this leader is running in — the identity of this
    /// candidacy / leadership.
    pub epoch: Epoch,

    /// Node IDs that have granted votes for this epoch, including
    /// this node itself. Granting is monotone: a peer is added on
    /// the first granted reply and never removed.
    pub granted_votes: HashSet<NodeId>,

    /// `true` once the granted tally has reached a quorum of the
    /// cluster. Flips false → true once and never reverses within
    /// the same `LeaderState` instance. Only an established leader
    /// may serve application writes.
    pub established: bool,

    /// Per-peer replication state (established leaders only).
    pub replications: BTreeMap<NodeId, ReplicationState>,

    /// The highest [`LogId`] this leader has committed (i.e.
    /// replicated to a quorum within the current epoch).
    pub committed_log_id: Option<LogId>,
}
