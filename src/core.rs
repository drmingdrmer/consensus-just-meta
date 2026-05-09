//! Singleton event-loop core for a `raf` node.

use std::io;
use std::sync::Arc;

use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

use crate::AppendReply;
use crate::Epoch;
use crate::Membership;
use crate::NodeId;
use crate::ReplicationState;
use crate::append_request::AppendRequest;
use crate::leader_state::LeaderState;
use crate::log_id::LogId;
use crate::network::Network;
use crate::prepare_reply::PrepareReply;
use crate::prepare_request::PrepareRequest;
use crate::storage::Storage;
use crate::write_reply::WriteReply;
use crate::write_request::WriteRequest;

/// Internal mailbox event.
///
/// Each variant is one inbound thing the Core has to react to. For
/// inbound RPCs and application requests the variant carries a
/// `oneshot::Sender` — the caller (transport or application) owns
/// the receiver and awaits the reply.
pub(crate) enum Event {
    /// Local trigger to start a new election (this node becomes a
    /// candidate). See `DESIGN.md` §8.
    Elect {},
    /// Inbound [`PrepareRequest`] from a peer. The Core decides
    /// the vote per `DESIGN.md` §8.3 and ships the reply back
    /// through `reply_tx`.
    Prepare {
        req: PrepareRequest,
        reply_tx: oneshot::Sender<PrepareReply>,
    },
    /// Reply to an outbound [`PrepareRequest`] this node sent as a
    /// candidate. `sending_clock` identifies which candidacy the
    /// reply is for — replies for stale candidacies are dropped.
    PrepareReply {
        sending_clock: Epoch,
        target: NodeId,
        reply: PrepareReply,
    },
    /// Inbound [`AppendRequest`] from a leader. The Core decides
    /// per `DESIGN.md` §9 and ships the reply back through
    /// `reply_tx`.
    Append {
        append: AppendRequest,
        reply_tx: oneshot::Sender<AppendReply>,
    },
    /// Reply to an outbound [`AppendRequest`] this node sent as a
    /// leader. `sending_clock` identifies which leadership the
    /// reply is for — replies for stale leaderships are dropped.
    AppendReply {
        sending_clock: Epoch,
        target: NodeId,
        reply: AppendReply,
    },
    /// Application write request submitted via
    /// [`crate::Handle::write`] — handled per `DESIGN.md` §9.
    /// Only an established leader produces an `Ok` reply; everyone
    /// else returns an `io::Error`.
    Write {
        req: WriteRequest,
        reply_tx: oneshot::Sender<io::Result<WriteReply>>,
    },
}

pub(crate) struct Core<N>
where N: Network
{
    storage: Storage,

    /// Held in `Arc` so outbound RPCs can be cloned into spawned
    /// tasks (see `DESIGN.md` §15.1.3).
    #[allow(dead_code)]
    network: Arc<N>,

    id: NodeId,

    membership: Membership,

    /// Election / leadership state. `None` on followers; `Some`
    /// while a candidate or established leader. See
    /// [`LeaderState`] and `DESIGN.md` §8.4.
    leader: Option<LeaderState>,

    mailbox_tx: UnboundedSender<Event>,
    mailbox: UnboundedReceiver<Event>,
}

impl<N> Core<N>
where N: Network
{
    /// Spawn the Core onto the current Tokio runtime; return a sender
    /// to its mailbox.
    pub(crate) fn spawn(membership: Membership, storage: Storage, network: Arc<N>) -> UnboundedSender<Event> {
        let (tx, rx) = unbounded_channel();
        let core = Self {
            storage,
            network,
            id: 0,
            membership,
            leader: None,
            mailbox_tx: tx.clone(),
            mailbox: rx,
        };
        tokio::spawn(core.run());
        tx
    }

    /// Single-mailbox event loop. All inbound traffic — application
    /// commands, network requests, network responses — arrives here as
    /// an [`Event`] and is dispatched inline.
    async fn run(mut self) -> Result<(), io::Error> {
        while let Some(event) = self.mailbox.recv().await {
            match event {
                Event::Elect {} => {
                    self.elect().await?;
                }
                Event::Prepare { req, reply_tx } => {
                    self.handle_prepare(req, reply_tx).await;
                }
                Event::PrepareReply {
                    sending_clock,
                    target,
                    reply,
                } => {
                    self.handle_prepare_reply(sending_clock, target, reply).await;
                }
                Event::Append { append, reply_tx } => {
                    let reply = self.handle_append(append).await?;
                    reply_tx.send(reply).ok();
                }
                Event::AppendReply {
                    sending_clock,
                    target,
                    reply,
                } => {
                    self.handle_append_reply(sending_clock, target, reply).await;
                }
                Event::Write { req, reply_tx } => {
                    self.handle_write(req, reply_tx).await;
                }
            }

            // After every event, if we're a leader, try to initialize replication
            self.try_initialize_replication().await;
        }

        Ok(())
    }

    async fn elect(&mut self) -> Result<(), io::Error> {
        self.do_elect().await
    }

    async fn do_elect(&mut self) -> Result<(), io::Error> {
        let last_clock = self.storage.get_now();
        let now = self.next_now(last_clock).await;

        self.leader = Some(LeaderState {
            epoch: now,
            granted_votes: std::iter::once(0).collect(), // grant self vote
            established: false,
            replications: Default::default(),
            committed_log_id: None,
        });

        self.storage.update_now(now);
        let last_history = self.storage.last();

        self.spawn_prepare_rpcs(now, last_history).await?;

        Ok(())
    }

    async fn next_now(&self, last_prepared: Epoch) -> Epoch {
        last_prepared + 1
    }

    async fn spawn_prepare_rpcs(&mut self, clock: Epoch, last_history_id: Option<LogId>) -> Result<(), io::Error> {
        for peer in self.membership.node_ids() {
            if peer == &self.id {
                continue;
            }

            let req = PrepareRequest {
                epoch: clock,
                last_log_id: last_history_id.clone(),
            };

            let network = Arc::clone(&self.network);
            let reply_tx = self.mailbox_tx.clone();

            let target = peer.clone();

            tokio::spawn(async move {
                match network.prepare(target, req).await {
                    Ok(reply) => {
                        let _ = reply_tx.send(Event::PrepareReply {
                            sending_clock: clock,
                            target,
                            reply,
                        });
                    }
                    Err(e) => {
                        eprintln!("failed to send PrepareRequest to peer {}: {}", target, e);
                    }
                }
            });
        }

        Ok(())
    }

    /// Decide an inbound [`PrepareRequest`] per `DESIGN.md` §8.3.
    ///
    /// Grant iff both:
    /// 1. `req.epoch >= local.epoch` — the candidate's epoch is at
    ///    least our current epoch.
    /// 2. `req.last_log_id > local.last_log_id` — the candidate's
    ///    last [`LogId`] is strictly fresher than our own.
    ///
    /// On grant, advance our current epoch to `req.epoch` and clear
    /// any leader/candidate state on this node.
    async fn handle_prepare(&mut self, req: PrepareRequest, reply_tx: oneshot::Sender<PrepareReply>) {
        let local_now = self.storage.get_now();
        let local_last_history_id = self.storage.last();

        if req.epoch < local_now {
            let _ = reply_tx.send(PrepareReply {
                granted: false,
                epoch: local_now,
                last_log_id: local_last_history_id,
            });
            return;
        }

        if req.last_log_id <= local_last_history_id {
            let _ = reply_tx.send(PrepareReply {
                granted: false,
                epoch: local_now,
                last_log_id: local_last_history_id,
            });
            return;
        }

        // reset all leader or candidate
        self.leader = None;

        let _len = self.storage.update_now(req.epoch);

        let _ = reply_tx.send(PrepareReply {
            granted: true,
            epoch: local_now,
            last_log_id: local_last_history_id,
        });
    }

    async fn handle_prepare_reply(&mut self, sending_clock: Epoch, target: NodeId, reply: PrepareReply) -> Option<()> {
        let leader = self.leader.as_mut()?;

        if leader.epoch != sending_clock {
            return None;
        }

        if reply.granted {
            leader.granted_votes.insert(target);
            let granted_votes = leader.granted_votes.iter().cloned().collect::<Vec<_>>();
            if self.membership.is_quorum(&granted_votes) {
                self.establish_leader().await;
            }
        } else {
            self.leader = None;
        }
        None
    }

    async fn establish_leader(&mut self) {
        let leader = self.leader.as_mut().unwrap();
        leader.established = true;

        // a new history node, with the highest history, can be used to commit.
        self.storage.append(leader.epoch, 0);

        for target in self.membership.node_ids().iter().cloned() {
            if target == self.id {
                continue;
            }

            let replication = ReplicationState::new(target);

            leader.replications.insert(target, replication);
        }

        self.try_initialize_replication().await;
    }

    async fn try_initialize_replication(&mut self) {
        let Some(leader) = self.leader.as_mut() else {
            return;
        };
        let clock = leader.epoch.clone();

        for replication in leader.replications.values_mut() {
            let permit = replication.inflight.clone().try_acquire_owned();

            let permit = match permit {
                Ok(permit) => permit,
                Err(_) => continue, // already inflight; skip
            };

            let target = replication.target.clone();

            let to_send = if let Some(matched) = replication.matched_log_id.clone() {
                self.storage.get_next_to_send(matched)
            } else {
                self.storage.first()
            };

            let Some(to_send) = to_send else {
                // nothing to send, skip
                continue;
            };

            let net = self.network.clone();
            let tx = self.mailbox_tx.clone();

            let append_request = AppendRequest {
                epoch: clock.clone(),
                prev_log_id: replication.matched_log_id.clone(),
                log_id: to_send,
            };

            tokio::spawn(async move {
                let _x = permit;

                if let Some(reply) = net.append(target.clone(), append_request).await.ok() {
                    tx.send(Event::AppendReply {
                        sending_clock: clock.clone(),
                        target,
                        reply,
                    })
                    .ok();
                }
            });
        }
    }

    async fn handle_append(&mut self, append: AppendRequest) -> Result<AppendReply, io::Error> {
        // if prev clock equals history_node.clock, it is the same history node,
        // replace instead of append.
        let local_clock = self.storage.get_now();

        if append.epoch > local_clock {
            self.storage.update_now(append.epoch);
        } else if append.epoch < local_clock {
            return Ok(AppendReply {
                epoch: local_clock,
                matched_log_id: None,
            });
        } else {
            // equal
        }

        // get the latest value if it is updated.
        let local_clock = self.storage.get_now();

        // if the next is not the same as the one to append, it is conflict, delete all following.

        let local_next = self.storage.get_next(append.prev_log_id.as_ref().map(|prev| prev.epoch.clone()));

        if let Some(next) = local_next {
            if next.epoch != append.log_id.epoch {
                self.storage.truncate(next.epoch);
            }
        }

        let h = append.log_id;
        self.storage.append(h.epoch, h.index);

        Ok(AppendReply {
            epoch: local_clock,
            matched_log_id: Some(h),
        })
    }

    async fn handle_append_reply(&mut self, sending_clock: Epoch, target: NodeId, reply: AppendReply) -> Option<()> {
        let leader = self.leader.as_mut()?;
        if sending_clock != leader.epoch {
            // Leader changed
            return None;
        }

        if sending_clock != reply.epoch {
            // can only be `<`

            // Rejected, revert to following mode
            self.leader = None;
            return None;
        }

        let replication = leader.replications.get_mut(&target)?;

        if reply.matched_log_id.is_some() {
            replication.matched_log_id = reply.matched_log_id;
            self.try_update_commit().await;
        }

        None
    }

    async fn try_update_commit(&mut self) -> Option<()> {
        let leader = self.leader.as_mut()?;
        let replications = &leader.replications;

        let mut values = vec![];

        for replication in replications.values() {
            let Some(matched) = &replication.matched_log_id else {
                continue;
            };

            if matched.epoch != leader.epoch {
                // not big enough, can not be chosen by next leader.
                continue;
            }

            values.push((matched.index, replication.target));
        }

        values.sort();

        let mut max = None;
        while values.len() > 0 {
            let (v, _) = values.first().unwrap();
            let ids = values.iter().map(|(_, id)| id).cloned().collect::<Vec<_>>();
            if self.membership.is_quorum(&ids) {
                max = Some(*v);
            }

            values.remove(0);
        }

        if let Some(max) = max {
            if leader.committed_log_id.as_ref() < Some(&LogId::new(leader.epoch, max)) {
                leader.committed_log_id = Some(LogId::new(leader.epoch, max));
            }
        }
        None
    }

    /// Handle an application write request per `DESIGN.md` §9.
    ///
    /// Only an *established* leader serves writes. A node is an
    /// established leader iff it holds a [`LeaderState`] **and**
    /// that state's `established` flag is set. Anything else
    /// (follower, or candidate still gathering votes) returns an
    /// `io::Error` — the application interprets that as "talk to a
    /// different node".
    async fn handle_write(&mut self, req: WriteRequest, reply_tx: oneshot::Sender<io::Result<WriteReply>>) {
        let is_established_leader = self.leader.as_ref().is_some_and(|state| state.established);

        if !is_established_leader {
            let _ = reply_tx.send(Err(io::Error::other("not a leader; cannot handle write requests")));
            return;
        }

        self.dispatch_leader_write(req, reply_tx).await;
    }

    /// Leader-side write handling — placeholder.
    ///
    /// TODO: implement leader-side write replication. Will:
    /// (1) allocate a new [`LogId`] under the current epoch,
    /// (2) replicate it to peers via [`AppendRequest`],
    /// (3) advance the leader's `committed_log_id` once a quorum
    ///     acks,
    /// (4) reply with the committed [`LogId`].
    async fn dispatch_leader_write(&mut self, _req: WriteRequest, reply_tx: oneshot::Sender<io::Result<WriteReply>>) {
        let _ = reply_tx.send(Err(io::Error::other(
            "leader-side write replication not yet implemented",
        )));
    }
}
