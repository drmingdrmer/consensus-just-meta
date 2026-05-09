use std::collections::BTreeMap;

use crate::LogIndex;
use crate::NodeId;
use crate::epoch::Epoch;
use crate::log_id::LogId;

#[derive(Debug, Clone)]
pub struct Storage {
    /// self node id
    id: NodeId,

    /// Forbid write requests with a smaller epoch than this.
    epoch: Epoch,

    history: BTreeMap<Epoch, LogIndex>,
}

impl Storage {
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            epoch: Epoch::default(),
            history: BTreeMap::new(),
        }
    }

    pub fn first(&self) -> Option<LogId> {
        self.history.iter().next().map(|(clock, index)| LogId::new(clock.clone(), index.clone()))
    }

    pub fn get_prev(&self, clock: Epoch) -> Option<LogId> {
        self.history
            .range(..clock)
            .rev()
            .next()
            .map(|(clock, index)| LogId::new(clock.clone(), index.clone()))
    }

    pub fn get_next(&self, clock: Option<Epoch>) -> Option<LogId> {
        if let Some(clock) = clock {
            let mut it = self.history.range(clock..).skip_while(|(clock, _)| *clock <= clock);
            it.next().map(|(clock, index)| LogId::new(clock.clone(), index.clone()))
        } else {
            self.history.iter().next().map(|(clock, index)| LogId::new(clock.clone(), index.clone()))
        }
    }

    pub fn get_next_to_send(&self, matched: LogId) -> Option<LogId> {
        let matched_clock = matched.epoch.clone();
        let mut it = self.history.range(matched_clock..);
        let stored = it.next().map(|(clock, index)| LogId::new(clock.clone(), index.clone()));

        if stored.as_ref() == Some(&matched) {
            // send next history node or send nothing.
            let next = it.next().map(|(clock, index)| LogId::new(clock.clone(), index.clone()));
            return next;
        }

        // this history node has more data to send.

        stored
    }

    pub fn get_id(&self) -> NodeId {
        self.id.clone()
    }

    pub fn len(&self) -> u64 {
        self.history.len() as u64
    }

    pub fn update_now(&mut self, clock: Epoch) {
        self.epoch = clock;
    }

    pub fn get_now(&self) -> Epoch {
        self.epoch.clone()
    }

    pub fn append(&mut self, clock: Epoch, end: LogIndex) {
        self.history.insert(clock, end);
    }

    pub fn truncate(&mut self, at: Epoch) {
        self.history = self.history.split_off(&at);
    }

    pub fn read(&self, clock: Epoch) -> Option<LogIndex> {
        self.history.get(&clock).cloned()
    }

    pub fn last(&self) -> Option<LogId> {
        let last = self.history.iter().last().map(|(clock, index)| LogId::new(clock.clone(), index.clone()));
        last
    }
}
