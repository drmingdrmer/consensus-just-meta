//! `raf` — Raft without \[T\]erm.
//!
//! Experimental distributed consensus protocol. The log carries no
//! payload — entries are identified by a `(epoch, index)` pair
//! ([`LogId`]); the application stores payloads externally and
//! looks them up by `LogId`. See `DESIGN.md` at the repository root
//! for the full design.

mod append_reply;
mod append_request;
mod core;
mod epoch;
mod handle;
mod leader_state;
mod log_id;
mod log_index;
mod membership;
mod network;
mod node_id;
mod prepare_reply;
mod prepare_request;
mod raf;
mod replication_state;
mod storage;
mod write_reply;
mod write_request;

pub use self::append_reply::AppendReply;
pub use self::append_request::AppendRequest;
pub use self::epoch::Epoch;
pub use self::handle::Handle;
pub use self::log_id::LogId;
pub use self::log_index::LogIndex;
pub use self::membership::Membership;
pub use self::network::InProcessNetwork;
pub use self::network::Network;
pub use self::node_id::NodeId;
pub use self::prepare_reply::PrepareReply;
pub use self::prepare_request::PrepareRequest;
pub use self::raf::Raf;
pub use self::replication_state::ReplicationState;
pub use self::storage::Storage;
pub use self::write_reply::WriteReply;
pub use self::write_request::WriteRequest;
