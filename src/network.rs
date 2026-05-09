//! Outbound network transport.
//!
//! The Core calls these RPCs directly and awaits the reply;
//! outbound responses do **not** loop back through the Core's
//! mailbox. Inbound RPCs *from* peers do arrive via the mailbox
//! (see `DESIGN.md` §15.1.3).

use std::collections::BTreeMap;
use std::future::Future;
use std::io;

use crate::AppendReply;
use crate::AppendRequest;
use crate::NodeId;
use crate::Raf;
use crate::prepare_reply::PrepareReply;
use crate::prepare_request::PrepareRequest;

/// Network transport.
///
/// Two outbound RPCs: [`Network::prepare`] (election) and
/// [`Network::append`] (replication). Methods return
/// `impl Future + Send` rather than `async fn` so the futures stay
/// `Send` across the Core's spawned tasks.
pub trait Network: Send + Sync + 'static {
    /// Forward a [`PrepareRequest`] to the node identified by
    /// `target`, await the reply, and return it.
    ///
    /// Implementations own the send-and-await round-trip — the
    /// Core does not see the wire-level send / receive split.
    fn prepare(&self, target: NodeId, req: PrepareRequest) -> impl Future<Output = io::Result<PrepareReply>> + Send;

    /// Forward an [`AppendRequest`] to the node identified by
    /// `target`, await the reply, and return it.
    fn append(&self, target: NodeId, req: AppendRequest) -> impl Future<Output = io::Result<AppendReply>> + Send;
}

/// Default in-process [`Network`] implementation, intended for
/// tests and single-process benchmarks. Routes RPCs by looking up
/// the target's [`Raf`] handle in an internal node registry and
/// invoking its `Handle::handle_*` methods directly.
#[derive(Default)]
pub struct InProcessNetwork {
    nodes: BTreeMap<NodeId, Raf>,
}

impl InProcessNetwork {
    /// Create a new in-process network.
    pub fn new() -> Self {
        Self { nodes: BTreeMap::new() }
    }

    pub fn register_node(&mut self, _id: NodeId, node: Raf) {
        self.nodes.insert(_id, node);
    }

    pub fn get_node(&self, id: &NodeId) -> Result<Raf, io::Error> {
        let Some(node) = self.nodes.get(id).cloned() else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Node {} not found", id),
            ));
        };
        Ok(node)
    }
}

impl Network for InProcessNetwork {
    async fn prepare(&self, target: NodeId, req: PrepareRequest) -> io::Result<PrepareReply> {
        let node = self.get_node(&target)?;

        node.handle_prepare(req).await
    }

    async fn append(&self, target: NodeId, req: AppendRequest) -> Result<AppendReply, io::Error> {
        let node = self.get_node(&target)?;

        node.handle_append(req).await
    }
}
