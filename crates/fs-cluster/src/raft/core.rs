use fs_core::{FsError, FsResult, NodeId, ShardId};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeSet, HashMap, HashSet};

use crate::raft::storage::{RaftHardState, RaftLogEntry, RaftSnapshot, RaftSnapshotMeta};
use crate::transport::{RaftRpcKind, RaftWireEntry, RaftWireEntryKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub node_id: NodeId,
    pub shard_id: ShardId,
    pub election_timeout_base_ticks: usize,
    pub heartbeat_interval_ticks: usize,
    pub snapshot_interval_entries: u64,
    pub leader_lease_ticks: usize,
    pub seed: u64,
}

impl RaftConfig {
    pub fn new(node_id: NodeId, shard_id: ShardId) -> Self {
        Self {
            node_id,
            shard_id,
            election_timeout_base_ticks: 10,
            heartbeat_interval_ticks: 3,
            snapshot_interval_entries: 64,
            leader_lease_ticks: 8,
            seed: 0x7A7F_0000 ^ node_id.0 ^ (shard_id.0 << 16),
        }
    }
}

#[derive(Debug, Clone)]
pub enum RaftEvent {
    Tick,
    ClientPropose {
        proposal_id: u64,
        kind: RaftWireEntryKind,
    },
    ClientReadIndex {
        read_id: u64,
    },
    Rpc {
        from: NodeId,
        payload: RaftRpcKind,
    },
    SnapshotBuilt {
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
    },
}

#[derive(Debug, Clone)]
pub enum RaftAction {
    SendRpc {
        to: NodeId,
        payload: RaftRpcKind,
    },
    PersistHardState(RaftHardState),
    PersistLog(Vec<RaftLogEntry>),
    PersistSnapshot(RaftSnapshot),
    ApplyCommitted(Vec<RaftLogEntry>),
    InstallSnapshotState(Vec<u8>),
    RequestSnapshotBuild {
        last_included_index: u64,
        last_included_term: u64,
    },
    CompleteProposal {
        proposal_id: u64,
        result: FsResult<u64>,
    },
    CompleteReadIndex {
        read_id: u64,
        result: FsResult<u64>,
    },
    LeadershipChanged {
        new_leader: Option<NodeId>,
        term: u64,
    },
}

#[derive(Debug, Clone)]
struct PendingRead {
    read_id: u64,
    read_index: u64,
    acks: HashSet<NodeId>,
}

/// Self-contained deterministic Sans-I/O Raft core (`ADR-0018`):
/// `PreVote`, election, `AppendEntries`, fast backtrack, `InstallSnapshot`,
/// `ReadIndex`/leader lease, and single-step membership changes.
pub struct RaftCore {
    cfg: RaftConfig,
    rng: ChaCha8Rng,
    role: Role,
    leader_id: Option<NodeId>,
    voters: BTreeSet<NodeId>,
    hard_state: RaftHardState,
    entries: Vec<RaftLogEntry>,
    snapshot: Option<RaftSnapshot>,
    last_applied: u64,

    ticks_since_heartbeat: usize,
    randomized_election_timeout: usize,
    heartbeat_tick: usize,
    leader_lease_ticks_left: usize,

    votes_received: HashSet<NodeId>,
    next_index: HashMap<NodeId, u64>,
    match_index: HashMap<NodeId, u64>,

    pending_proposals: HashMap<u64, u64>, // log_index -> proposal_id
    pending_reads: Vec<PendingRead>,
    pending_conf_index: Option<u64>,
    snapshot_building: bool,
}

impl RaftCore {
    pub fn new(
        cfg: RaftConfig,
        initial_voters: Vec<NodeId>,
        hard_state: RaftHardState,
        entries: Vec<RaftLogEntry>,
        snapshot: Option<RaftSnapshot>,
    ) -> Self {
        let mut voters: BTreeSet<NodeId> = initial_voters.into_iter().collect();
        if let Some(ref s) = snapshot {
            if !s.meta.membership.is_empty() {
                voters = s.meta.membership.iter().copied().collect();
            }
        }
        // Apply any committed membership entries already present in loaded log
        for e in &entries {
            if e.index <= hard_state.commit_index {
                match &e.kind {
                    RaftWireEntryKind::AddNode(id) => {
                        voters.insert(*id);
                    }
                    RaftWireEntryKind::RemoveNode(id) => {
                        voters.remove(id);
                    }
                    _ => {}
                }
            }
        }

        let last_applied = snapshot
            .as_ref()
            .map(|s| s.meta.last_included_index)
            .unwrap_or(0);
        let rng = ChaCha8Rng::seed_from_u64(cfg.seed);
        let mut core = Self {
            cfg,
            rng,
            role: Role::Follower,
            leader_id: None,
            voters,
            hard_state,
            entries,
            snapshot,
            last_applied,
            ticks_since_heartbeat: 0,
            randomized_election_timeout: 10,
            heartbeat_tick: 0,
            leader_lease_ticks_left: 0,
            votes_received: HashSet::new(),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            pending_proposals: HashMap::new(),
            pending_reads: Vec::new(),
            pending_conf_index: None,
            snapshot_building: false,
        };
        core.reset_election_timer();
        core
    }

    pub fn node_id(&self) -> NodeId {
        self.cfg.node_id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn current_term(&self) -> u64 {
        self.hard_state.current_term
    }

    pub fn commit_index(&self) -> u64 {
        self.hard_state.commit_index
    }

    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn voters(&self) -> Vec<NodeId> {
        self.voters.iter().copied().collect()
    }

    pub fn has_valid_leader_lease(&self) -> bool {
        self.role == Role::Leader
            && (self.voters.len() <= 1 || self.leader_lease_ticks_left > 0)
    }

    pub fn snapshot_last_index(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map(|s| s.meta.last_included_index)
            .unwrap_or(0)
    }

    pub fn snapshot_last_term(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map(|s| s.meta.last_included_term)
            .unwrap_or(0)
    }

    pub fn last_log_index(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or_else(|| self.snapshot_last_index())
    }

    pub fn last_log_term(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.term)
            .unwrap_or_else(|| self.snapshot_last_term())
    }

    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        let snap_idx = self.snapshot_last_index();
        if index == snap_idx {
            return Some(self.snapshot_last_term());
        }
        if index < snap_idx {
            return None;
        }
        let offset = (index - snap_idx - 1) as usize;
        self.entries.get(offset).map(|e| e.term)
    }

    fn quorum_size(&self) -> usize {
        (self.voters.len() / 2) + 1
    }

    fn reset_election_timer(&mut self) {
        self.ticks_since_heartbeat = 0;
        let base = self.cfg.election_timeout_base_ticks.max(4);
        let jitter = self.rng.gen_range(0..base);
        self.randomized_election_timeout = base + jitter;
    }

    fn is_log_up_to_date(&self, cand_last_term: u64, cand_last_idx: u64) -> bool {
        let my_term = self.last_log_term();
        let my_idx = self.last_log_index();
        (cand_last_term, cand_last_idx) >= (my_term, my_idx)
    }

    pub fn step(&mut self, event: RaftEvent) -> Vec<RaftAction> {
        let mut actions = Vec::new();
        match event {
            RaftEvent::Tick => self.on_tick(&mut actions),
            RaftEvent::ClientPropose { proposal_id, kind } => {
                self.on_propose(proposal_id, kind, &mut actions);
            }
            RaftEvent::ClientReadIndex { read_id } => {
                self.on_read_index(read_id, &mut actions);
            }
            RaftEvent::Rpc { from, payload } => {
                self.on_rpc(from, payload, &mut actions);
            }
            RaftEvent::SnapshotBuilt {
                last_included_index,
                last_included_term,
                data,
            } => {
                self.on_snapshot_built(last_included_index, last_included_term, data, &mut actions);
            }
        }
        actions
    }

    fn fail_pending_proposals(&mut self, actions: &mut Vec<RaftAction>) {
        let err = FsError::NotLeader {
            leader_hint: self.leader_id.map(|n| n.0),
            term: self.hard_state.current_term,
        };
        for (_, pid) in self.pending_proposals.drain() {
            actions.push(RaftAction::CompleteProposal {
                proposal_id: pid,
                result: Err(err.clone()),
            });
        }
        for pr in self.pending_reads.drain(..) {
            actions.push(RaftAction::CompleteReadIndex {
                read_id: pr.read_id,
                result: Err(err.clone()),
            });
        }
    }

    fn become_follower(&mut self, term: u64, leader: Option<NodeId>, actions: &mut Vec<RaftAction>) {
        let old_role = self.role;
        let old_leader = self.leader_id;
        let mut changed_hs = false;
        if term > self.hard_state.current_term {
            self.hard_state.current_term = term;
            self.hard_state.voted_for = None;
            changed_hs = true;
        }
        self.role = Role::Follower;
        self.leader_id = leader;
        self.votes_received.clear();
        self.leader_lease_ticks_left = 0;
        if old_role == Role::Leader {
            self.fail_pending_proposals(actions);
        }
        if changed_hs {
            actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
        }
        if old_leader != self.leader_id || old_role == Role::Leader {
            actions.push(RaftAction::LeadershipChanged {
                new_leader: self.leader_id,
                term: self.hard_state.current_term,
            });
        }
    }

    fn on_tick(&mut self, actions: &mut Vec<RaftAction>) {
        if !self.voters.contains(&self.cfg.node_id) {
            return;
        }
        match self.role {
            Role::Leader => {
                self.heartbeat_tick += 1;
                if self.leader_lease_ticks_left > 0 {
                    self.leader_lease_ticks_left -= 1;
                }
                if self.heartbeat_tick >= self.cfg.heartbeat_interval_ticks.max(1) {
                    self.heartbeat_tick = 0;
                    self.broadcast_append_entries(actions);
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                self.ticks_since_heartbeat += 1;
                if self.ticks_since_heartbeat >= self.randomized_election_timeout {
                    self.start_pre_vote(actions);
                }
            }
        }
    }

    fn start_pre_vote(&mut self, actions: &mut Vec<RaftAction>) {
        if !self.voters.contains(&self.cfg.node_id) {
            return;
        }
        self.role = Role::PreCandidate;
        self.leader_id = None;
        self.votes_received.clear();
        self.votes_received.insert(self.cfg.node_id);
        self.reset_election_timer();

        if self.votes_received.len() >= self.quorum_size() {
            self.start_election(actions);
            return;
        }

        let next_term = self.hard_state.current_term + 1;
        let last_idx = self.last_log_index();
        let last_term = self.last_log_term();
        let peers: Vec<NodeId> = self
            .voters
            .iter()
            .copied()
            .filter(|&id| id != self.cfg.node_id)
            .collect();
        for peer in peers {
            actions.push(RaftAction::SendRpc {
                to: peer,
                payload: RaftRpcKind::RequestVote {
                    term: next_term,
                    candidate_id: self.cfg.node_id,
                    last_log_index: last_idx,
                    last_log_term: last_term,
                    pre_vote: true,
                },
            });
        }
    }

    fn start_election(&mut self, actions: &mut Vec<RaftAction>) {
        if !self.voters.contains(&self.cfg.node_id) {
            return;
        }
        self.role = Role::Candidate;
        self.leader_id = None;
        self.hard_state.current_term += 1;
        self.hard_state.voted_for = Some(self.cfg.node_id);
        self.votes_received.clear();
        self.votes_received.insert(self.cfg.node_id);
        self.reset_election_timer();
        actions.push(RaftAction::PersistHardState(self.hard_state.clone()));

        if self.votes_received.len() >= self.quorum_size() {
            self.become_leader(actions);
            return;
        }

        let term = self.hard_state.current_term;
        let last_idx = self.last_log_index();
        let last_term = self.last_log_term();
        let peers: Vec<NodeId> = self
            .voters
            .iter()
            .copied()
            .filter(|&id| id != self.cfg.node_id)
            .collect();
        for peer in peers {
            actions.push(RaftAction::SendRpc {
                to: peer,
                payload: RaftRpcKind::RequestVote {
                    term,
                    candidate_id: self.cfg.node_id,
                    last_log_index: last_idx,
                    last_log_term: last_term,
                    pre_vote: false,
                },
            });
        }
    }

    fn become_leader(&mut self, actions: &mut Vec<RaftAction>) {
        self.role = Role::Leader;
        self.leader_id = Some(self.cfg.node_id);
        self.heartbeat_tick = 0;
        self.leader_lease_ticks_left = self.cfg.leader_lease_ticks;
        let next_idx = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &p in &self.voters {
            if p != self.cfg.node_id {
                self.next_index.insert(p, next_idx);
                self.match_index.insert(p, 0);
            }
        }
        // Append no-op entry in current term (Raft §5.4.2)
        let entry = RaftLogEntry {
            index: next_idx,
            term: self.hard_state.current_term,
            kind: RaftWireEntryKind::Noop,
        };
        self.entries.push(entry);
        actions.push(RaftAction::PersistLog(self.entries.clone()));
        actions.push(RaftAction::LeadershipChanged {
            new_leader: Some(self.cfg.node_id),
            term: self.hard_state.current_term,
        });
        self.advance_commit_index(actions);
        self.broadcast_append_entries(actions);
    }

    fn broadcast_append_entries(&mut self, actions: &mut Vec<RaftAction>) {
        let peers: Vec<NodeId> = self
            .voters
            .iter()
            .copied()
            .filter(|&id| id != self.cfg.node_id)
            .collect();
        let snap_idx = self.snapshot_last_index();
        for peer in peers {
            let next = *self.next_index.get(&peer).unwrap_or(&(self.last_log_index() + 1));
            if next <= snap_idx {
                if let Some(ref snap) = self.snapshot {
                    actions.push(RaftAction::SendRpc {
                        to: peer,
                        payload: RaftRpcKind::InstallSnapshot {
                            term: self.hard_state.current_term,
                            leader_id: self.cfg.node_id,
                            last_included_index: snap.meta.last_included_index,
                            last_included_term: snap.meta.last_included_term,
                            membership: snap.meta.membership.clone(),
                            data: snap.data.clone(),
                        },
                    });
                }
                continue;
            }
            let prev_idx = next.saturating_sub(1);
            let prev_term = self.term_at(prev_idx).unwrap_or(0);
            let slice_start = (next - snap_idx - 1) as usize;
            let wire_entries: Vec<RaftWireEntry> = self.entries[slice_start..]
                .iter()
                .map(|e| RaftWireEntry {
                    index: e.index,
                    term: e.term,
                    kind: e.kind.clone(),
                })
                .collect();
            actions.push(RaftAction::SendRpc {
                to: peer,
                payload: RaftRpcKind::AppendEntries {
                    term: self.hard_state.current_term,
                    leader_id: self.cfg.node_id,
                    prev_log_index: prev_idx,
                    prev_log_term: prev_term,
                    entries: wire_entries,
                    leader_commit: self.hard_state.commit_index,
                },
            });
        }
    }

    fn on_propose(
        &mut self,
        proposal_id: u64,
        kind: RaftWireEntryKind,
        actions: &mut Vec<RaftAction>,
    ) {
        if self.role != Role::Leader {
            actions.push(RaftAction::CompleteProposal {
                proposal_id,
                result: Err(FsError::NotLeader {
                    leader_hint: self.leader_id.map(|n| n.0),
                    term: self.hard_state.current_term,
                }),
            });
            return;
        }
        let is_conf = matches!(
            kind,
            RaftWireEntryKind::AddNode(_) | RaftWireEntryKind::RemoveNode(_)
        );
        if is_conf && self.pending_conf_index.is_some() {
            actions.push(RaftAction::CompleteProposal {
                proposal_id,
                result: Err(FsError::Conflict(
                    "previous membership change still in progress".into(),
                )),
            });
            return;
        }
        let idx = self.last_log_index() + 1;
        if is_conf {
            self.pending_conf_index = Some(idx);
            if let RaftWireEntryKind::AddNode(id) = kind {
                if !self.voters.contains(&id) {
                    self.next_index.insert(id, idx);
                    self.match_index.insert(id, 0);
                }
            }
        }
        self.entries.push(RaftLogEntry {
            index: idx,
            term: self.hard_state.current_term,
            kind,
        });
        self.pending_proposals.insert(idx, proposal_id);
        actions.push(RaftAction::PersistLog(self.entries.clone()));
        self.advance_commit_index(actions);
        self.broadcast_append_entries(actions);
    }

    fn on_read_index(&mut self, read_id: u64, actions: &mut Vec<RaftAction>) {
        if self.role != Role::Leader {
            actions.push(RaftAction::CompleteReadIndex {
                read_id,
                result: Err(FsError::NotLeader {
                    leader_hint: self.leader_id.map(|n| n.0),
                    term: self.hard_state.current_term,
                }),
            });
            return;
        }
        let ri = self.hard_state.commit_index;
        if self.voters.len() <= 1 {
            actions.push(RaftAction::CompleteReadIndex {
                read_id,
                result: Ok(ri),
            });
            return;
        }
        let mut acks = HashSet::new();
        acks.insert(self.cfg.node_id);
        self.pending_reads.push(PendingRead {
            read_id,
            read_index: ri,
            acks,
        });
        self.broadcast_append_entries(actions);
    }

    fn on_rpc(&mut self, from: NodeId, payload: RaftRpcKind, actions: &mut Vec<RaftAction>) {
        match payload {
            RaftRpcKind::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                pre_vote,
            } => {
                if pre_vote {
                    // Reject pre-vote if we recently heard from a valid leader (prevents partitioned minority disruption)
                    let leader_fresh = self.leader_id.is_some()
                        && self.ticks_since_heartbeat < self.cfg.election_timeout_base_ticks;
                    let granted = !leader_fresh
                        && term > self.hard_state.current_term
                        && self.is_log_up_to_date(last_log_term, last_log_index);
                    actions.push(RaftAction::SendRpc {
                        to: from,
                        payload: RaftRpcKind::RequestVoteReply {
                            term: self.hard_state.current_term,
                            vote_granted: granted,
                            pre_vote: true,
                        },
                    });
                    return;
                }

                if term > self.hard_state.current_term {
                    self.become_follower(term, None, actions);
                }
                let can_vote = term == self.hard_state.current_term
                    && (self.hard_state.voted_for.is_none()
                        || self.hard_state.voted_for == Some(candidate_id))
                    && self.is_log_up_to_date(last_log_term, last_log_index);
                if can_vote {
                    self.hard_state.voted_for = Some(candidate_id);
                    self.reset_election_timer();
                    actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                }
                actions.push(RaftAction::SendRpc {
                    to: from,
                    payload: RaftRpcKind::RequestVoteReply {
                        term: self.hard_state.current_term,
                        vote_granted: can_vote,
                        pre_vote: false,
                    },
                });
            }
            RaftRpcKind::RequestVoteReply {
                term,
                vote_granted,
                pre_vote,
            } => {
                if pre_vote {
                    if self.role != Role::PreCandidate {
                        return;
                    }
                    if term > self.hard_state.current_term {
                        self.become_follower(term, None, actions);
                        return;
                    }
                    if vote_granted {
                        self.votes_received.insert(from);
                        if self.votes_received.len() >= self.quorum_size() {
                            self.start_election(actions);
                        }
                    }
                    return;
                }

                if term > self.hard_state.current_term {
                    self.become_follower(term, None, actions);
                    return;
                }
                if self.role == Role::Candidate && term == self.hard_state.current_term && vote_granted {
                    self.votes_received.insert(from);
                    if self.votes_received.len() >= self.quorum_size() {
                        self.become_leader(actions);
                    }
                }
            }
            RaftRpcKind::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                if term < self.hard_state.current_term {
                    actions.push(RaftAction::SendRpc {
                        to: from,
                        payload: RaftRpcKind::AppendEntriesReply {
                            term: self.hard_state.current_term,
                            success: false,
                            match_index: 0,
                            conflict_index: None,
                            conflict_term: None,
                        },
                    });
                    return;
                }

                if term > self.hard_state.current_term || self.role != Role::Follower {
                    self.become_follower(term, Some(leader_id), actions);
                } else if self.leader_id != Some(leader_id) {
                    self.leader_id = Some(leader_id);
                    actions.push(RaftAction::LeadershipChanged {
                        new_leader: Some(leader_id),
                        term: self.hard_state.current_term,
                    });
                }
                self.reset_election_timer();

                let snap_idx = self.snapshot_last_index();
                if prev_log_index < snap_idx {
                    actions.push(RaftAction::SendRpc {
                        to: from,
                        payload: RaftRpcKind::AppendEntriesReply {
                            term: self.hard_state.current_term,
                            success: false,
                            match_index: snap_idx,
                            conflict_index: Some(snap_idx + 1),
                            conflict_term: None,
                        },
                    });
                    return;
                }

                match self.term_at(prev_log_index) {
                    None => {
                        actions.push(RaftAction::SendRpc {
                            to: from,
                            payload: RaftRpcKind::AppendEntriesReply {
                                term: self.hard_state.current_term,
                                success: false,
                                match_index: self.last_log_index(),
                                conflict_index: Some(self.last_log_index() + 1),
                                conflict_term: None,
                            },
                        });
                        return;
                    }
                    Some(t) if t != prev_log_term => {
                        let first_of_term = self
                            .entries
                            .iter()
                            .find(|e| e.term == t)
                            .map(|e| e.index)
                            .unwrap_or(prev_log_index);
                        actions.push(RaftAction::SendRpc {
                            to: from,
                            payload: RaftRpcKind::AppendEntriesReply {
                                term: self.hard_state.current_term,
                                success: false,
                                match_index: 0,
                                conflict_index: Some(first_of_term.max(snap_idx + 1)),
                                conflict_term: Some(t),
                            },
                        });
                        return;
                    }
                    _ => {}
                }

                let mut log_modified = false;
                for we in entries {
                    let pos = (we.index - snap_idx - 1) as usize;
                    if pos < self.entries.len() {
                        if self.entries[pos].term != we.term {
                            self.entries.truncate(pos);
                            self.entries.push(RaftLogEntry {
                                index: we.index,
                                term: we.term,
                                kind: we.kind,
                            });
                            log_modified = true;
                        }
                    } else if pos == self.entries.len() {
                        self.entries.push(RaftLogEntry {
                            index: we.index,
                            term: we.term,
                            kind: we.kind,
                        });
                        log_modified = true;
                    }
                }
                if log_modified {
                    actions.push(RaftAction::PersistLog(self.entries.clone()));
                }

                if leader_commit > self.hard_state.commit_index {
                    let new_commit = leader_commit.min(self.last_log_index());
                    if new_commit > self.hard_state.commit_index {
                        self.hard_state.commit_index = new_commit;
                        actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                        self.apply_committed_entries(actions);
                    }
                }

                actions.push(RaftAction::SendRpc {
                    to: from,
                    payload: RaftRpcKind::AppendEntriesReply {
                        term: self.hard_state.current_term,
                        success: true,
                        match_index: self.last_log_index(),
                        conflict_index: None,
                        conflict_term: None,
                    },
                });
            }
            RaftRpcKind::AppendEntriesReply {
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
            } => {
                if term > self.hard_state.current_term {
                    self.become_follower(term, None, actions);
                    return;
                }
                if self.role != Role::Leader || term != self.hard_state.current_term {
                    return;
                }
                if success {
                    let cur_match = self.match_index.get(&from).copied().unwrap_or(0);
                    if match_index > cur_match {
                        self.match_index.insert(from, match_index);
                    }
                    self.next_index
                        .insert(from, match_index.max(cur_match) + 1);

                    // Refresh leader lease and ReadIndex quorum acks
                    self.leader_lease_ticks_left = self.cfg.leader_lease_ticks;
                    let q = self.quorum_size();
                    let mut ready_reads = Vec::new();
                    self.pending_reads.retain_mut(|pr| {
                        pr.acks.insert(from);
                        if pr.acks.len() >= q {
                            ready_reads.push((pr.read_id, pr.read_index));
                            false
                        } else {
                            true
                        }
                    });
                    for (rid, ridx) in ready_reads {
                        actions.push(RaftAction::CompleteReadIndex {
                            read_id: rid,
                            result: Ok(ridx),
                        });
                    }
                    self.advance_commit_index(actions);
                } else {
                    let next = if let Some(ct) = conflict_term {
                        if let Some(last_of_t) =
                            self.entries.iter().rev().find(|e| e.term == ct)
                        {
                            last_of_t.index + 1
                        } else {
                            conflict_index.unwrap_or(1)
                        }
                    } else if let Some(ci) = conflict_index {
                        ci
                    } else {
                        self.next_index
                            .get(&from)
                            .copied()
                            .unwrap_or(1)
                            .saturating_sub(1)
                            .max(1)
                    };
                    self.next_index.insert(from, next.max(1));
                }
            }
            RaftRpcKind::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                membership,
                data,
            } => {
                if term < self.hard_state.current_term {
                    actions.push(RaftAction::SendRpc {
                        to: from,
                        payload: RaftRpcKind::InstallSnapshotReply {
                            term: self.hard_state.current_term,
                            success: false,
                            last_included_index: self.snapshot_last_index(),
                        },
                    });
                    return;
                }
                if term > self.hard_state.current_term || self.role != Role::Follower {
                    self.become_follower(term, Some(leader_id), actions);
                }
                self.leader_id = Some(leader_id);
                self.reset_election_timer();

                if last_included_index <= self.hard_state.commit_index
                    || last_included_index <= self.snapshot_last_index()
                {
                    actions.push(RaftAction::SendRpc {
                        to: from,
                        payload: RaftRpcKind::InstallSnapshotReply {
                            term: self.hard_state.current_term,
                            success: true,
                            last_included_index: self.hard_state.commit_index.max(self.snapshot_last_index()),
                        },
                    });
                    return;
                }

                // Discard log covered by snapshot; keep suffix only if matching term at boundary
                let keep_suffix = self
                    .term_at(last_included_index)
                    .is_some_and(|t| t == last_included_term);
                if keep_suffix {
                    self.entries.retain(|e| e.index > last_included_index);
                } else {
                    self.entries.clear();
                }

                let snap = RaftSnapshot {
                    meta: RaftSnapshotMeta {
                        last_included_index,
                        last_included_term,
                        membership: membership.clone(),
                    },
                    data: data.clone(),
                };
                self.snapshot = Some(snap.clone());
                self.voters = membership.into_iter().collect();
                self.hard_state.commit_index = last_included_index;
                self.last_applied = last_included_index;

                actions.push(RaftAction::PersistSnapshot(snap));
                actions.push(RaftAction::PersistLog(self.entries.clone()));
                actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                actions.push(RaftAction::InstallSnapshotState(data));
                actions.push(RaftAction::SendRpc {
                    to: from,
                    payload: RaftRpcKind::InstallSnapshotReply {
                        term: self.hard_state.current_term,
                        success: true,
                        last_included_index,
                    },
                });
            }
            RaftRpcKind::InstallSnapshotReply {
                term,
                success,
                last_included_index,
            } => {
                if term > self.hard_state.current_term {
                    self.become_follower(term, None, actions);
                    return;
                }
                if self.role == Role::Leader && success {
                    let cur = self.match_index.get(&from).copied().unwrap_or(0);
                    let new_m = cur.max(last_included_index);
                    self.match_index.insert(from, new_m);
                    self.next_index.insert(from, new_m + 1);
                    self.advance_commit_index(actions);
                }
            }
        }
    }

    fn advance_commit_index(&mut self, actions: &mut Vec<RaftAction>) {
        if self.role != Role::Leader {
            return;
        }
        let mut indices: Vec<u64> = self
            .voters
            .iter()
            .map(|id| {
                if *id == self.cfg.node_id {
                    self.last_log_index()
                } else {
                    self.match_index.get(id).copied().unwrap_or(0)
                }
            })
            .collect();
        indices.sort_unstable();
        if indices.is_empty() {
            return;
        }
        let majority_pos = indices.len() - self.quorum_size();
        let candidate_commit = indices[majority_pos];
        if candidate_commit > self.hard_state.commit_index {
            if let Some(t) = self.term_at(candidate_commit) {
                if t == self.hard_state.current_term {
                    self.hard_state.commit_index = candidate_commit;
                    actions.push(RaftAction::PersistHardState(self.hard_state.clone()));
                    self.apply_committed_entries(actions);
                }
            }
        }
    }

    fn apply_committed_entries(&mut self, actions: &mut Vec<RaftAction>) {
        let snap_idx = self.snapshot_last_index();
        let mut to_apply = Vec::new();
        while self.last_applied < self.hard_state.commit_index {
            let next_idx = self.last_applied + 1;
            if next_idx <= snap_idx {
                self.last_applied = snap_idx;
                continue;
            }
            let pos = (next_idx - snap_idx - 1) as usize;
            let Some(entry) = self.entries.get(pos).cloned() else {
                break;
            };
            self.last_applied = next_idx;
            match &entry.kind {
                RaftWireEntryKind::AddNode(id) => {
                    self.voters.insert(*id);
                    if self.role == Role::Leader && *id != self.cfg.node_id {
                        let init_next = self.last_log_index() + 1;
                        self.next_index.entry(*id).or_insert(init_next);
                        self.match_index.entry(*id).or_insert(0);
                    }
                    if self.pending_conf_index == Some(next_idx) {
                        self.pending_conf_index = None;
                    }
                }
                RaftWireEntryKind::RemoveNode(id) => {
                    self.voters.remove(id);
                    self.next_index.remove(id);
                    self.match_index.remove(id);
                    if self.pending_conf_index == Some(next_idx) {
                        self.pending_conf_index = None;
                    }
                    if *id == self.cfg.node_id && self.role == Role::Leader {
                        self.become_follower(self.hard_state.current_term, None, actions);
                    }
                }
                RaftWireEntryKind::WalOp(_) | RaftWireEntryKind::Noop => {}
            }
            if let Some(pid) = self.pending_proposals.remove(&next_idx) {
                actions.push(RaftAction::CompleteProposal {
                    proposal_id: pid,
                    result: Ok(next_idx),
                });
            }
            to_apply.push(entry);
        }
        if !to_apply.is_empty() {
            actions.push(RaftAction::ApplyCommitted(to_apply));
        }

        // Trigger log compaction if uncompacted log exceeds threshold
        let uncompacted = self.last_applied.saturating_sub(self.snapshot_last_index());
        if !self.snapshot_building
            && self.cfg.snapshot_interval_entries > 0
            && uncompacted >= self.cfg.snapshot_interval_entries
        {
            if let Some(term) = self.term_at(self.last_applied) {
                self.snapshot_building = true;
                actions.push(RaftAction::RequestSnapshotBuild {
                    last_included_index: self.last_applied,
                    last_included_term: term,
                });
            }
        }
    }

    fn on_snapshot_built(
        &mut self,
        last_included_index: u64,
        last_included_term: u64,
        data: Vec<u8>,
        actions: &mut Vec<RaftAction>,
    ) {
        self.snapshot_building = false;
        if last_included_index <= self.snapshot_last_index() {
            return;
        }
        let snap = RaftSnapshot {
            meta: RaftSnapshotMeta {
                last_included_index,
                last_included_term,
                membership: self.voters(),
            },
            data,
        };
        self.entries.retain(|e| e.index > last_included_index);
        self.snapshot = Some(snap.clone());
        actions.push(RaftAction::PersistSnapshot(snap));
        actions.push(RaftAction::PersistLog(self.entries.clone()));
    }
}
