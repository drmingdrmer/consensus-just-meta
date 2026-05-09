//! Top-level entry point: [`Raf`].

use std::ops::Deref;
use std::sync::Arc;

use crate::Membership;
use crate::core::Core;
use crate::handle::Handle;
use crate::network::Network;
use crate::storage::Storage;

/// A running `raf` node.
///
/// Owns the lifetime relationship to the internal Core task. The
/// application interacts with the node through cheap-clone [`Handle`]s
/// obtained via [`Raf::handle`].
#[derive(Clone)]
pub struct Raf {
    handle: Handle,
}

impl Deref for Raf {
    type Target = Handle;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

impl Raf {
    /// Start a new `raf` node.
    ///
    /// Spawns the Core task on the current Tokio runtime. Must be
    /// called from within a Tokio runtime context. The `network` is
    /// wrapped in [`Arc`] internally so the Core can clone it cheaply
    /// when spawning outbound RPCs as parallel tasks
    /// (see `DESIGN.md` §15.1.3).
    pub fn new<N>(membership: Membership, storage: Storage, network: N) -> Self
    where N: Network {
        let mailbox_tx = Core::spawn(membership, storage, Arc::new(network));
        Self {
            handle: Handle::new(mailbox_tx),
        }
    }

    /// Get a cheap-clone control handle for the application.
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
}
