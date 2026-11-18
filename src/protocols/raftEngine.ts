/**
 * Chronos Multiverse — Raft Consensus State Machine
 *
 * Implements deterministic Raft consensus over DESKernel + DeterministicPRNG:
 *   - Staggered deterministic election timeouts (12..24 ticks) & 4-tick heartbeats
 *   - Optional Pre-Vote phase (enablePreVote) preventing partitioned term-inflation storms
 *   - Election safety & log-up-to-date restriction
 *   - Figure 8 commit rule (commitIndex advances only via current-term majority entries)
 *   - Monotonic cluster-wide Fencing Tokens + FENCING_LEASE_RENEW to shards
 *   - ReadIndex linearizable quorum reads vs stale follower/lease reads (allowStaleRead)
 *   - Crash/Recover & SIGSTOP Pause/Resume lifecycle
 *   - Adversarial bug toggles (allowSplitBrainVoting, allowOutOfOrderApply, disableFencingTokens)
 */

import { HybridLogicalClock, VectorClock } from '../core/clocks';
import { VirtualNetworkFabric } from '../core/desKernel';
import type { DESKernel } from '../core/desKernel';
import type { DeterministicPRNG } from '../core/prng';
import type {
  ClusterSnapshot,
  HLCState,
  JsonValue,
  LinearizabilityOp,
  RaftCommand,
  RaftLogEntry,
  RaftNodeState,
  ShardId,
  VirtualPacket,
} from '../core/types';
import {
  applyDirectFencedCommand,
  recoverShardsForNode,
  reschedulePendingCoordinatorTimeouts,
  resolveAccountShard,
} from './shardedLedger2PC';

export const RAFT_MIN_ELECTION_TIMEOUT = 12;
export const RAFT_MAX_ELECTION_TIMEOUT = 24;
export const RAFT_HEARTBEAT_INTERVAL = 4;

function compareStrings(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function isNodePaused(snapshot: ClusterSnapshot, nodeId: string): boolean {
  const pause = snapshot.network.pausedNodes[nodeId];
  if (!pause) return false;
  if (pause.pausedUntilTick === null) return true;
  return snapshot.tick < pause.pausedUntilTick;
}

function isNodeAlive(snapshot: ClusterSnapshot, nodeId: string): boolean {
  const node = snapshot.raftNodes[nodeId];
  if (!node) return false;
  if (node.role === 'crashed' || node.role === 'paused') return false;
  if (snapshot.network.crashedNodes[nodeId]) return false;
  if (isNodePaused(snapshot, nodeId)) return false;
  return true;
}

function getMajorityCount(snapshot: ClusterSnapshot): number {
  const totalNodes = Math.max(1, Object.keys(snapshot.raftNodes).length);
  return Math.floor(totalNodes / 2) + 1;
}

function getLastLogIndex(node: RaftNodeState): number {
  if (node.log.length === 0) return 0;
  return node.log[node.log.length - 1]!.index;
}

function getLastLogTerm(node: RaftNodeState): number {
  if (node.log.length === 0) return 0;
  return node.log[node.log.length - 1]!.term;
}

function getLogEntry(node: RaftNodeState, index: number): RaftLogEntry | undefined {
  if (index < 1) return undefined;
  const direct = node.log[index - 1];
  if (direct && direct.index === index) {
    return direct;
  }
  return node.log.find((e) => e.index === index);
}

function isLogUpToDate(
  candidateLastIndex: number,
  candidateLastTerm: number,
  voter: RaftNodeState
): boolean {
  const localLastTerm = getLastLogTerm(voter);
  if (candidateLastTerm !== localLastTerm) {
    return candidateLastTerm > localLastTerm;
  }
  return candidateLastIndex >= getLastLogIndex(voter);
}

function cloneCommand(cmd: RaftCommand): RaftCommand {
  return {
    id: cmd.id,
    kind: cmd.kind,
    ...(cmd.key !== undefined ? { key: cmd.key } : {}),
    ...(cmd.value !== undefined ? { value: cmd.value } : {}),
    ...(cmd.txId !== undefined ? { txId: cmd.txId } : {}),
    ...(cmd.fromAccount !== undefined ? { fromAccount: cmd.fromAccount } : {}),
    ...(cmd.toAccount !== undefined ? { toAccount: cmd.toAccount } : {}),
    ...(cmd.amount !== undefined ? { amount: cmd.amount } : {}),
    ...(cmd.clientId !== undefined ? { clientId: cmd.clientId } : {}),
    ...(cmd.clientSeq !== undefined ? { clientSeq: cmd.clientSeq } : {}),
    ...(cmd.fencingToken !== undefined ? { fencingToken: cmd.fencingToken } : {}),
  };
}

function cloneEntry(entry: RaftLogEntry, committedOverride?: boolean, appliedOverride?: boolean): RaftLogEntry {
  return {
    index: entry.index,
    term: entry.term,
    command: cloneCommand(entry.command),
    committed: committedOverride ?? entry.committed,
    applied: appliedOverride ?? entry.applied,
    proposerId: entry.proposerId,
    createdTick: entry.createdTick,
    hlc: HybridLogicalClock.clone(entry.hlc),
  };
}

function advanceNodeLocalClock(snapshot: ClusterSnapshot, nodeId: string): HLCState {
  const clock = snapshot.clocks[nodeId];
  if (clock) {
    clock.hlc = HybridLogicalClock.tickLocal(clock.hlc, clock.localPhysicalMs);
    clock.vectorClock = VectorClock.increment(clock.vectorClock, nodeId);
    return HybridLogicalClock.clone(clock.hlc);
  }
  return HybridLogicalClock.create(nodeId, snapshot.globalPhysicalMs);
}

function scheduleElectionTimer(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  nodeId: string,
  targetTick: number
): void {
  const scheduledTick = Math.max(snapshot.tick + 1, targetTick);
  const exists = snapshot.pendingEvents.some(
    (ev) =>
      ev.kind === 'RAFT_ELECTION_TIMEOUT' &&
      ev.targetNodeId === nodeId &&
      ev.scheduledTick === scheduledTick
  );
  if (!exists) {
    kernel.scheduleEvent(snapshot, {
      scheduledTick,
      kind: 'RAFT_ELECTION_TIMEOUT',
      targetNodeId: nodeId,
      description: `Raft election timeout check for ${nodeId}`,
    });
  }
}

function scheduleHeartbeatTimer(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  nodeId: string,
  targetTick: number
): void {
  const scheduledTick = Math.max(snapshot.tick + 1, targetTick);
  const exists = snapshot.pendingEvents.some(
    (ev) =>
      ev.kind === 'RAFT_HEARTBEAT_TICK' &&
      ev.targetNodeId === nodeId &&
      ev.scheduledTick === scheduledTick
  );
  if (!exists) {
    kernel.scheduleEvent(snapshot, {
      scheduledTick,
      kind: 'RAFT_HEARTBEAT_TICK',
      targetNodeId: nodeId,
      description: `Raft leader heartbeat tick for ${nodeId}`,
    });
  }
}

function computeNextFencingToken(snapshot: ClusterSnapshot): number {
  let maxToken = 0;
  for (const n of Object.values(snapshot.raftNodes)) {
    if (n.fencingToken > maxToken) maxToken = n.fencingToken;
  }
  for (const s of Object.values(snapshot.shards)) {
    if (s.highestFencingTokenSeen > maxToken) maxToken = s.highestFencingTokenSeen;
  }
  return maxToken + 1;
}

function hasMajorityConnectivity(snapshot: ClusterSnapshot, leaderId: string): boolean {
  const allIds = Object.keys(snapshot.raftNodes);
  const majority = getMajorityCount(snapshot);
  let reachable = isNodeAlive(snapshot, leaderId) ? 1 : 0;
  for (const peerId of allIds) {
    if (peerId === leaderId) continue;
    if (
      isNodeAlive(snapshot, peerId) &&
      VirtualNetworkFabric.isLinkUp(snapshot.network, leaderId, peerId)
    ) {
      reachable += 1;
    }
  }
  return reachable >= majority;
}

function failoverUnreachableShards(snapshot: ClusterSnapshot, leaderId: string): void {
  if (!hasMajorityConnectivity(snapshot, leaderId)) return;

  const shardIds: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
  for (const shardId of shardIds) {
    const shard = snapshot.shards[shardId];
    if (!shard) continue;
    const currentAlive = isNodeAlive(snapshot, shard.leaderNodeId);
    const reachable =
      currentAlive && VirtualNetworkFabric.isLinkUp(snapshot.network, leaderId, shard.leaderNodeId);
    if (!reachable) {
      shard.leaderNodeId = leaderId;
    }
  }
}

function failPendingReadIndexOps(
  snapshot: ClusterSnapshot,
  node: RaftNodeState
): void {
  if (!node.readIndexQueue || node.readIndexQueue.length === 0) return;
  for (const req of node.readIndexQueue) {
    const linOp = snapshot.linearizabilityHistory.find(
      (op) => op.id === req.requestId && op.completeTick === null
    );
    if (linOp) {
      linOp.completeTick = snapshot.tick;
      linOp.ok = false;
    }
  }
  node.readIndexQueue = [];
}

function stepDownToFollower(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  node: RaftNodeState,
  newTerm: number,
  leaderId: string | null = null
): void {
  const termChanged = newTerm > node.currentTerm;
  node.currentTerm = Math.max(node.currentTerm, newTerm);
  node.role = 'follower';
  if (termChanged) {
    node.votedFor = null;
  }
  node.leaderId = leaderId;
  node.votesReceived = [];
  node.isPreVotePhase = false;
  node.preVotesReceived = [];
  failPendingReadIndexOps(snapshot, node);
  node.electionTimeoutTicks = prng.nextInt(RAFT_MIN_ELECTION_TIMEOUT, RAFT_MAX_ELECTION_TIMEOUT + 1);
  node.electionDeadlineTick = snapshot.tick + node.electionTimeoutTicks;
  scheduleElectionTimer(snapshot, kernel, node.nodeId, node.electionDeadlineTick);
}

function flushReadyReadIndexOps(snapshot: ClusterSnapshot, leader: RaftNodeState): void {
  if (leader.role !== 'leader' || !leader.readIndexQueue || leader.readIndexQueue.length === 0) {
    return;
  }
  const majority = getMajorityCount(snapshot);
  const remaining: NonNullable<RaftNodeState['readIndexQueue']> = [];

  for (const req of leader.readIndexQueue) {
    if (req.acks.length >= majority && leader.lastApplied >= req.readIndex) {
      const linOp = snapshot.linearizabilityHistory.find(
        (op) => op.id === req.requestId && op.completeTick === null
      );
      if (linOp) {
        linOp.completeTick = snapshot.tick;
        linOp.ok = true;
        linOp.outputValue = leader.kvState[req.key] ?? null;
      }
    } else {
      remaining.push(req);
    }
  }

  leader.readIndexQueue = remaining;
}

function applyCommandState(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  node: RaftNodeState,
  entry: RaftLogEntry,
  isLeader: boolean
): void {
  const cmd = entry.command;
  if (cmd.kind === 'SET_KV' && cmd.key !== undefined) {
    const val: JsonValue = cmd.value !== undefined ? cmd.value : null;
    node.kvState[cmd.key] = val;
    if (isLeader) {
      const linOp = snapshot.linearizabilityHistory.find(
        (op) => op.id === cmd.id && op.completeTick === null
      );
      if (linOp) {
        linOp.completeTick = snapshot.tick;
        linOp.ok = true;
        linOp.outputValue = val;
      }
    }
  } else if (cmd.kind === 'LEASE_ACQUIRE' && isLeader) {
    const token = cmd.fencingToken ?? node.fencingToken;
    const shardIds: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
    for (const shardId of shardIds) {
      kernel.sendPacket(snapshot, prng, {
        protocol: '2pc',
        type: 'FENCING_LEASE_RENEW',
        from: node.nodeId,
        to: shardId,
        payload: {
          kind: 'raft_client_cmd',
          command: {
            id: `${cmd.id}-${shardId}`,
            kind: 'LEASE_ACQUIRE',
            fencingToken: token,
          },
        },
      });
    }
  } else if (cmd.kind === 'TRANSFER' && isLeader) {
    const targetShard: ShardId =
      (cmd.fromAccount ? resolveAccountShard(snapshot, cmd.fromAccount) : null) ?? 'Shard-Alpha';
    applyDirectFencedCommand(
      snapshot,
      targetShard,
      cmd,
      cmd.fencingToken ?? node.fencingToken
    );
  }
}

function applyCommittedEntries(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  node: RaftNodeState
): void {
  const isLeader = node.role === 'leader';

  if (snapshot.protocolFlags.allowOutOfOrderApply) {
    // Bug pathology: apply uncommitted entries out of order (newest first) without waiting for commitIndex.
    for (let i = node.log.length - 1; i >= 0; i--) {
      const entry = node.log[i];
      if (!entry || entry.applied) continue;
      entry.applied = true;
      applyCommandState(snapshot, kernel, prng, node, entry, isLeader);
    }
    if (node.commitIndex > node.lastApplied) {
      node.lastApplied = node.commitIndex;
    }
    if (isLeader) {
      flushReadyReadIndexOps(snapshot, node);
    }
    return;
  }

  while (node.lastApplied < node.commitIndex) {
    const nextIdx = node.lastApplied + 1;
    const entry = getLogEntry(node, nextIdx);
    if (!entry) break;
    if (!entry.applied) {
      entry.applied = true;
      applyCommandState(snapshot, kernel, prng, node, entry, isLeader);
    }
    node.lastApplied = nextIdx;
  }

  if (isLeader) {
    flushReadyReadIndexOps(snapshot, node);
  }
}

function broadcastAppendEntries(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  leader: RaftNodeState,
  targetPeerId?: string
): void {
  if (leader.role !== 'leader' || !isNodeAlive(snapshot, leader.nodeId)) return;

  const peers = targetPeerId
    ? [targetPeerId]
    : Object.keys(snapshot.raftNodes)
        .filter((id) => id !== leader.nodeId)
        .sort(compareStrings);

  for (const peerId of peers) {
    const nextIdx = Math.max(1, leader.nextIndex[peerId] ?? getLastLogIndex(leader) + 1);
    const prevLogIndex = nextIdx - 1;
    const prevEntry = prevLogIndex > 0 ? getLogEntry(leader, prevLogIndex) : undefined;
    const prevLogTerm = prevEntry ? prevEntry.term : 0;

    const entriesToSend: RaftLogEntry[] = [];
    for (let i = nextIdx; i <= leader.log.length; i++) {
      const e = getLogEntry(leader, i);
      if (e) {
        entriesToSend.push(cloneEntry(e, false, false));
      }
    }

    kernel.sendPacket(snapshot, prng, {
      protocol: 'raft',
      type: 'RAFT_APPEND_ENTRIES',
      from: leader.nodeId,
      to: peerId,
      payload: {
        kind: 'raft_append_req',
        term: leader.currentTerm,
        leaderId: leader.nodeId,
        prevLogIndex,
        prevLogTerm,
        entries: entriesToSend,
        leaderCommit: leader.commitIndex,
        fencingToken: leader.fencingToken,
      },
    });
  }
}

function becomeLeader(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  node: RaftNodeState
): void {
  const newToken = computeNextFencingToken(snapshot);

  node.role = 'leader';
  node.leaderId = node.nodeId;
  node.fencingToken = newToken;
  node.isPreVotePhase = false;
  node.preVotesReceived = [];
  node.lastHeartbeatTick = snapshot.tick;
  node.leaseExpiresTick = snapshot.tick + node.electionTimeoutTicks;

  const lastIdx = getLastLogIndex(node);
  for (const peerId of Object.keys(snapshot.raftNodes)) {
    if (peerId === node.nodeId) {
      node.matchIndex[peerId] = lastIdx;
      node.nextIndex[peerId] = lastIdx + 1;
    } else {
      node.nextIndex[peerId] = lastIdx + 1;
      node.matchIndex[peerId] = 0;
    }
  }

  // Fail over unreachable shards if this leader holds a connected majority.
  failoverUnreachableShards(snapshot, node.nodeId);

  // Append leader lease acquisition entry in currentTerm (enables Figure 8 indirect commits & fencing propagation).
  const hlc = advanceNodeLocalClock(snapshot, node.nodeId);
  const leaseIndex = getLastLogIndex(node) + 1;
  const leaseEntry: RaftLogEntry = {
    index: leaseIndex,
    term: node.currentTerm,
    command: {
      id: `lease-${node.nodeId}-t${node.currentTerm}-f${newToken}`,
      kind: 'LEASE_ACQUIRE',
      fencingToken: newToken,
    },
    committed: false,
    applied: false,
    proposerId: node.nodeId,
    createdTick: snapshot.tick,
    hlc,
  };
  node.log.push(leaseEntry);
  node.matchIndex[node.nodeId] = leaseIndex;
  node.nextIndex[node.nodeId] = leaseIndex + 1;

  if (getMajorityCount(snapshot) === 1) {
    node.commitIndex = leaseIndex;
    leaseEntry.committed = true;
    applyCommittedEntries(snapshot, kernel, prng, node);
  }

  broadcastAppendEntries(snapshot, kernel, prng, node);
  scheduleHeartbeatTimer(snapshot, kernel, node.nodeId, snapshot.tick + node.heartbeatIntervalTicks);
}

function startRealElection(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  node: RaftNodeState
): void {
  node.currentTerm += 1;
  node.role = 'candidate';
  node.votedFor = node.nodeId;
  node.leaderId = null;
  node.isPreVotePhase = false;
  node.preVotesReceived = [];
  node.votesReceived = [node.nodeId];

  const majority = getMajorityCount(snapshot);
  if (node.votesReceived.length >= majority) {
    becomeLeader(snapshot, kernel, prng, node);
    return;
  }

  const lastLogIndex = getLastLogIndex(node);
  const lastLogTerm = getLastLogTerm(node);

  const peers = Object.keys(snapshot.raftNodes)
    .filter((id) => id !== node.nodeId)
    .sort(compareStrings);

  for (const peerId of peers) {
    kernel.sendPacket(snapshot, prng, {
      protocol: 'raft',
      type: 'RAFT_REQUEST_VOTE',
      from: node.nodeId,
      to: peerId,
      payload: {
        kind: 'raft_vote_req',
        term: node.currentTerm,
        candidateId: node.nodeId,
        lastLogIndex,
        lastLogTerm,
        fencingToken: node.fencingToken,
      },
    });
  }
}

/**
 * Initializes Raft consensus state machines with staggered deterministic election timeouts (12..24 ticks).
 */
export function createInitialRaftNodes(
  nodeIds: readonly string[],
  prng: DeterministicPRNG,
  baseTick: number = 0
): Record<string, RaftNodeState> {
  const nodes: Record<string, RaftNodeState> = {};

  for (let i = 0; i < nodeIds.length; i++) {
    const nodeId = nodeIds[i]!;
    // Stagger node-1 in [12..13] and peers in [15..24] so initial bootstrap elects cleanly without split-vote waste.
    const electionTimeoutTicks =
      i === 0
        ? prng.nextInt(RAFT_MIN_ELECTION_TIMEOUT, RAFT_MIN_ELECTION_TIMEOUT + 2)
        : prng.nextInt(RAFT_MIN_ELECTION_TIMEOUT + 3, RAFT_MAX_ELECTION_TIMEOUT + 1);

    nodes[nodeId] = {
      nodeId,
      role: 'follower',
      currentTerm: 0,
      votedFor: null,
      leaderId: null,
      log: [],
      commitIndex: 0,
      lastApplied: 0,
      nextIndex: {},
      matchIndex: {},
      votesReceived: [],
      electionDeadlineTick: baseTick + electionTimeoutTicks,
      electionTimeoutTicks,
      heartbeatIntervalTicks: RAFT_HEARTBEAT_INTERVAL,
      lastHeartbeatTick: baseTick,
      fencingToken: 0,
      leaseExpiresTick: 0,
      kvState: {},
      isPreVotePhase: false,
      preVotesReceived: [],
      readIndexQueue: [],
    };
  }

  return nodes;
}

/**
 * Schedules initial `RAFT_ELECTION_TIMEOUT` events for all initialized Raft nodes.
 */
export function scheduleInitialRaftElections(
  snapshot: ClusterSnapshot,
  kernel: DESKernel
): void {
  for (const node of Object.values(snapshot.raftNodes)) {
    scheduleElectionTimer(snapshot, kernel, node.nodeId, node.electionDeadlineTick);
  }
}

/**
 * Processes a scheduled `RAFT_ELECTION_TIMEOUT` event on `nodeId`.
 */
export function handleRaftElectionTimeout(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  nodeId: string
): void {
  const node = snapshot.raftNodes[nodeId];
  if (!node || !isNodeAlive(snapshot, nodeId)) return;
  if (node.role === 'leader') return;

  if (snapshot.tick < node.electionDeadlineTick) {
    scheduleElectionTimer(snapshot, kernel, nodeId, node.electionDeadlineTick);
    return;
  }

  advanceNodeLocalClock(snapshot, nodeId);

  node.electionTimeoutTicks = prng.nextInt(RAFT_MIN_ELECTION_TIMEOUT, RAFT_MAX_ELECTION_TIMEOUT + 1);
  node.electionDeadlineTick = snapshot.tick + node.electionTimeoutTicks;
  scheduleElectionTimer(snapshot, kernel, nodeId, node.electionDeadlineTick);

  if (snapshot.protocolFlags.enablePreVote && node.role === 'follower') {
    node.isPreVotePhase = true;
    node.preVotesReceived = [nodeId];
    node.leaderId = null;

    if (node.preVotesReceived.length >= getMajorityCount(snapshot)) {
      startRealElection(snapshot, kernel, prng, node);
      return;
    }

    const lastLogIndex = getLastLogIndex(node);
    const lastLogTerm = getLastLogTerm(node);
    const peers = Object.keys(snapshot.raftNodes)
      .filter((id) => id !== nodeId)
      .sort(compareStrings);

    for (const peerId of peers) {
      kernel.sendPacket(snapshot, prng, {
        protocol: 'raft',
        type: 'RAFT_PRE_VOTE',
        from: nodeId,
        to: peerId,
        payload: {
          kind: 'raft_prevote_req',
          term: node.currentTerm + 1,
          candidateId: nodeId,
          lastLogIndex,
          lastLogTerm,
          fencingToken: node.fencingToken,
        },
      });
    }
    return;
  }

  startRealElection(snapshot, kernel, prng, node);
}

/**
 * Processes a leader `RAFT_HEARTBEAT_TICK`, broadcasting AppendEntries and scheduling the next tick.
 */
export function handleRaftHeartbeatTick(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  nodeId: string
): void {
  const node = snapshot.raftNodes[nodeId];
  if (!node || node.role !== 'leader' || !isNodeAlive(snapshot, nodeId)) return;

  node.lastHeartbeatTick = snapshot.tick;
  node.leaseExpiresTick = snapshot.tick + node.electionTimeoutTicks;
  broadcastAppendEntries(snapshot, kernel, prng, node);
  scheduleHeartbeatTimer(snapshot, kernel, nodeId, snapshot.tick + node.heartbeatIntervalTicks);
}

/**
 * Handles all Raft RPC packets (`RAFT_PRE_VOTE*`, `RAFT_REQUEST_VOTE*`, `RAFT_APPEND_ENTRIES*`,
 * `RAFT_CLIENT_COMMAND`, `RAFT_READ_INDEX*`, and `FENCING_LEASE_RENEW`).
 */
export function handleRaftPacket(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  packet: VirtualPacket
): void {
  if (packet.corrupted) return;

  if (packet.type === 'FENCING_LEASE_RENEW') {
    const shard = snapshot.shards[packet.to as ShardId];
    if (shard && packet.payload.kind === 'raft_client_cmd') {
      const token = packet.payload.command.fencingToken ?? 0;
      if (token > shard.highestFencingTokenSeen) {
        shard.highestFencingTokenSeen = token;
      }
      if (snapshot.raftNodes[packet.from] && isNodeAlive(snapshot, packet.from)) {
        shard.leaderNodeId = packet.from;
      }
    }
    return;
  }

  const target = snapshot.raftNodes[packet.to];
  if (!target || !isNodeAlive(snapshot, target.nodeId)) return;

  const majority = getMajorityCount(snapshot);

  switch (packet.type) {
    case 'RAFT_PRE_VOTE': {
      if (packet.payload.kind !== 'raft_prevote_req') return;
      const req = packet.payload;
      const hasValidLeader =
        target.leaderId !== null &&
        target.leaderId !== req.candidateId &&
        snapshot.tick < target.electionDeadlineTick &&
        !snapshot.network.crashedNodes[target.leaderId];
      const logOk = isLogUpToDate(req.lastLogIndex, req.lastLogTerm, target);
      const grant = !hasValidLeader && req.term >= target.currentTerm && logOk;

      kernel.sendPacket(snapshot, prng, {
        protocol: 'raft',
        type: 'RAFT_PRE_VOTE_RESPONSE',
        from: target.nodeId,
        to: req.candidateId,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'raft_prevote_res',
          term: target.currentTerm,
          voterId: target.nodeId,
          voteGranted: grant,
        },
      });
      return;
    }

    case 'RAFT_PRE_VOTE_RESPONSE': {
      if (packet.payload.kind !== 'raft_prevote_res') return;
      const res = packet.payload;
      if (res.term > target.currentTerm) {
        stepDownToFollower(snapshot, kernel, prng, target, res.term);
        return;
      }
      if (!target.isPreVotePhase || target.role !== 'follower') return;
      if (res.voteGranted) {
        const preVotes = target.preVotesReceived ?? [];
        if (!preVotes.includes(res.voterId)) {
          preVotes.push(res.voterId);
        }
        target.preVotesReceived = preVotes;
        if (preVotes.length >= majority) {
          startRealElection(snapshot, kernel, prng, target);
        }
      }
      return;
    }

    case 'RAFT_REQUEST_VOTE': {
      if (packet.payload.kind !== 'raft_vote_req') return;
      const req = packet.payload;

      if (req.term < target.currentTerm) {
        kernel.sendPacket(snapshot, prng, {
          protocol: 'raft',
          type: 'RAFT_REQUEST_VOTE_RESPONSE',
          from: target.nodeId,
          to: req.candidateId,
          causalParentEventId: packet.causalParentEventId,
          payload: {
            kind: 'raft_vote_res',
            term: target.currentTerm,
            voterId: target.nodeId,
            voteGranted: false,
          },
        });
        return;
      }

      if (req.term > target.currentTerm) {
        stepDownToFollower(snapshot, kernel, prng, target, req.term);
      }

      let grant = false;
      if (snapshot.protocolFlags.allowSplitBrainVoting) {
        // Bug pathology: allow a follower to vote multiple times in the same term regardless of votedFor.
        grant = req.term >= target.currentTerm;
      } else {
        const canVote = target.votedFor === null || target.votedFor === req.candidateId;
        const logOk = isLogUpToDate(req.lastLogIndex, req.lastLogTerm, target);
        grant = canVote && logOk;
      }

      if (grant) {
        target.votedFor = req.candidateId;
        target.electionDeadlineTick = snapshot.tick + target.electionTimeoutTicks;
        scheduleElectionTimer(snapshot, kernel, target.nodeId, target.electionDeadlineTick);
      }

      kernel.sendPacket(snapshot, prng, {
        protocol: 'raft',
        type: 'RAFT_REQUEST_VOTE_RESPONSE',
        from: target.nodeId,
        to: req.candidateId,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'raft_vote_res',
          term: target.currentTerm,
          voterId: target.nodeId,
          voteGranted: grant,
        },
      });
      return;
    }

    case 'RAFT_REQUEST_VOTE_RESPONSE': {
      if (packet.payload.kind !== 'raft_vote_res') return;
      const res = packet.payload;
      if (res.term > target.currentTerm) {
        stepDownToFollower(snapshot, kernel, prng, target, res.term);
        return;
      }
      if (target.role !== 'candidate' || res.term !== target.currentTerm) return;
      if (res.voteGranted) {
        if (!target.votesReceived.includes(res.voterId)) {
          target.votesReceived.push(res.voterId);
        }
        if (target.votesReceived.length >= majority) {
          becomeLeader(snapshot, kernel, prng, target);
        }
      }
      return;
    }

    case 'RAFT_APPEND_ENTRIES': {
      if (packet.payload.kind !== 'raft_append_req') return;
      const req = packet.payload;

      if (req.term < target.currentTerm) {
        kernel.sendPacket(snapshot, prng, {
          protocol: 'raft',
          type: 'RAFT_APPEND_ENTRIES_RESPONSE',
          from: target.nodeId,
          to: req.leaderId,
          causalParentEventId: packet.causalParentEventId,
          payload: {
            kind: 'raft_append_res',
            term: target.currentTerm,
            followerId: target.nodeId,
            success: false,
            matchIndex: getLastLogIndex(target),
          },
        });
        return;
      }

      if (
        req.term > target.currentTerm ||
        target.role === 'candidate' ||
        (target.role === 'leader' && !snapshot.protocolFlags.allowSplitBrainVoting && req.leaderId !== target.nodeId)
      ) {
        stepDownToFollower(snapshot, kernel, prng, target, req.term, req.leaderId);
      } else {
        target.leaderId = req.leaderId;
        target.isPreVotePhase = false;
        target.preVotesReceived = [];
        target.lastHeartbeatTick = snapshot.tick;
        target.electionDeadlineTick = snapshot.tick + target.electionTimeoutTicks;
        scheduleElectionTimer(snapshot, kernel, target.nodeId, target.electionDeadlineTick);
      }

      if (req.prevLogIndex > 0) {
        const prevEntry = getLogEntry(target, req.prevLogIndex);
        if (!prevEntry || prevEntry.term !== req.prevLogTerm) {
          kernel.sendPacket(snapshot, prng, {
            protocol: 'raft',
            type: 'RAFT_APPEND_ENTRIES_RESPONSE',
            from: target.nodeId,
            to: req.leaderId,
            causalParentEventId: packet.causalParentEventId,
            payload: {
              kind: 'raft_append_res',
              term: target.currentTerm,
              followerId: target.nodeId,
              success: false,
              matchIndex: Math.min(getLastLogIndex(target), Math.max(0, req.prevLogIndex - 1)),
            },
          });
          return;
        }
      }

      for (const incoming of req.entries) {
        const existing = getLogEntry(target, incoming.index);
        if (existing) {
          if (existing.term !== incoming.term || existing.command.id !== incoming.command.id) {
            target.log = target.log.slice(0, incoming.index - 1);
            target.log.push(cloneEntry(incoming, false, false));
          }
        } else if (incoming.index === target.log.length + 1) {
          target.log.push(cloneEntry(incoming, false, false));
        }
      }

      const lastNewEntryIndex =
        req.entries.length > 0
          ? req.entries[req.entries.length - 1]!.index
          : req.prevLogIndex;

      if (req.leaderCommit > target.commitIndex) {
        target.commitIndex = Math.min(
          req.leaderCommit,
          lastNewEntryIndex,
          getLastLogIndex(target)
        );
        for (let i = 1; i <= target.commitIndex; i++) {
          const e = getLogEntry(target, i);
          if (e) e.committed = true;
        }
      }

      applyCommittedEntries(snapshot, kernel, prng, target);

      kernel.sendPacket(snapshot, prng, {
        protocol: 'raft',
        type: 'RAFT_APPEND_ENTRIES_RESPONSE',
        from: target.nodeId,
        to: req.leaderId,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'raft_append_res',
          term: target.currentTerm,
          followerId: target.nodeId,
          success: true,
          matchIndex: Math.min(lastNewEntryIndex, getLastLogIndex(target)),
        },
      });
      return;
    }

    case 'RAFT_APPEND_ENTRIES_RESPONSE': {
      if (packet.payload.kind !== 'raft_append_res') return;
      const res = packet.payload;
      if (res.term > target.currentTerm) {
        stepDownToFollower(snapshot, kernel, prng, target, res.term);
        return;
      }
      if (target.role !== 'leader' || res.term !== target.currentTerm) return;

      if (res.success) {
        const prevMatch = target.matchIndex[res.followerId] ?? 0;
        const newMatch = Math.max(prevMatch, res.matchIndex);
        target.matchIndex[res.followerId] = newMatch;
        target.nextIndex[res.followerId] = newMatch + 1;

        // Figure 8 commit rule: advance commitIndex only for entries from currentTerm on a strict majority.
        const maxIdx = getLastLogIndex(target);
        for (let n = maxIdx; n > target.commitIndex; n--) {
          const entry = getLogEntry(target, n);
          if (!entry || entry.term !== target.currentTerm) continue;

          let replicatedCount = 1; // leader itself
          for (const peerId of Object.keys(snapshot.raftNodes)) {
            if (peerId === target.nodeId) continue;
            if ((target.matchIndex[peerId] ?? 0) >= n) {
              replicatedCount += 1;
            }
          }

          if (replicatedCount >= majority) {
            target.commitIndex = n;
            for (let k = 1; k <= n; k++) {
              const committedEntry = getLogEntry(target, k);
              if (committedEntry) committedEntry.committed = true;
            }
            applyCommittedEntries(snapshot, kernel, prng, target);
            break;
          }
        }
      } else {
        const minAllowedNext = (target.matchIndex[res.followerId] ?? 0) + 1;
        const prevNext = target.nextIndex[res.followerId] ?? getLastLogIndex(target) + 1;
        target.nextIndex[res.followerId] = Math.max(minAllowedNext, prevNext - 1);
        if (target.nextIndex[res.followerId]! < prevNext) {
          broadcastAppendEntries(snapshot, kernel, prng, target, res.followerId);
        }
      }
      return;
    }

    case 'RAFT_CLIENT_COMMAND': {
      if (packet.payload.kind !== 'raft_client_cmd') return;
      submitRaftWrite(snapshot, kernel, prng, packet.payload.command, target.nodeId);
      return;
    }

    case 'RAFT_READ_INDEX': {
      if (packet.payload.kind !== 'raft_read_index_req') return;
      const req = packet.payload;
      if (req.term > target.currentTerm) {
        stepDownToFollower(snapshot, kernel, prng, target, req.term, req.requesterId ?? packet.from);
      }
      const ok = req.term >= target.currentTerm;
      kernel.sendPacket(snapshot, prng, {
        protocol: 'raft',
        type: 'RAFT_READ_INDEX_RESPONSE',
        from: target.nodeId,
        to: packet.from,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'raft_read_index_res',
          requestId: req.requestId,
          clientId: req.clientId,
          key: req.key,
          term: target.currentTerm,
          readIndex: req.readIndex,
          voterId: target.nodeId,
          success: ok,
        },
      });
      return;
    }

    case 'RAFT_READ_INDEX_RESPONSE': {
      if (packet.payload.kind !== 'raft_read_index_res') return;
      const res = packet.payload;
      if (res.term > target.currentTerm) {
        stepDownToFollower(snapshot, kernel, prng, target, res.term);
        return;
      }
      if (target.role !== 'leader' || res.term !== target.currentTerm || !res.success) return;
      if (!target.readIndexQueue) return;

      const pendingReq = target.readIndexQueue.find((r) => r.requestId === res.requestId);
      if (!pendingReq) return;
      if (!pendingReq.acks.includes(res.voterId)) {
        pendingReq.acks.push(res.voterId);
      }
      flushReadyReadIndexOps(snapshot, target);
      return;
    }

    default:
      return;
  }
}

function selectWriteTargetLeader(
  snapshot: ClusterSnapshot,
  command: RaftCommand,
  targetNodeId?: string
): { leader: RaftNodeState | null; isExplicitZombie: boolean } {
  if (targetNodeId) {
    const explicit = snapshot.raftNodes[targetNodeId];
    return {
      leader: explicit && isNodeAlive(snapshot, explicit.nodeId) ? explicit : null,
      isExplicitZombie: command.clientId?.startsWith('zombie:') ?? false,
    };
  }

  if (command.clientId?.startsWith('zombie:')) {
    const requestedId = command.clientId.slice('zombie:'.length);
    if (requestedId && snapshot.raftNodes[requestedId]) {
      const n = snapshot.raftNodes[requestedId]!;
      return {
        leader: isNodeAlive(snapshot, n.nodeId) ? n : null,
        isExplicitZombie: true,
      };
    }
    const staleLeader = Object.values(snapshot.raftNodes)
      .filter((n) => n.role === 'leader' && isNodeAlive(snapshot, n.nodeId))
      .sort((a, b) => a.fencingToken - b.fencingToken || compareStrings(a.nodeId, b.nodeId))[0];
    return { leader: staleLeader ?? null, isExplicitZombie: true };
  }

  const leaders = Object.values(snapshot.raftNodes)
    .filter((n) => n.role === 'leader' && isNodeAlive(snapshot, n.nodeId))
    .sort(
      (a, b) =>
        b.currentTerm - a.currentTerm ||
        b.fencingToken - a.fencingToken ||
        compareStrings(a.nodeId, b.nodeId)
    );

  return {
    leader: leaders[0] ?? null,
    isExplicitZombie: false,
  };
}

/**
 * Submits a client write command to Raft.
 * Routes to the active leader, or when targeting a stale/partitioned Zombie Leader
 * (e.g. `clientId: 'zombie:node-1'` or isolated leader with `disableFencingTokens`),
 * allows the zombie leader to attempt a direct fenced command to storage shards.
 */
export function submitRaftWrite(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  command: RaftCommand,
  targetNodeId?: string
): { accepted: boolean; leaderId: string | null; logIndex?: number; fencingToken?: number } {
  const { leader, isExplicitZombie } = selectWriteTargetLeader(snapshot, command, targetNodeId);
  if (!leader) {
    return { accepted: false, leaderId: null };
  }

  if (leader.role !== 'leader' && !isExplicitZombie) {
    if (leader.leaderId && isNodeAlive(snapshot, leader.leaderId)) {
      return submitRaftWrite(snapshot, kernel, prng, command, leader.leaderId);
    }
    return { accepted: false, leaderId: null };
  }

  const hlc = advanceNodeLocalClock(snapshot, leader.nodeId);
  const fencingToken = command.fencingToken ?? leader.fencingToken;
  const taggedCommand: RaftCommand = {
    ...cloneCommand(command),
    fencingToken,
  };

  const maxToken = Math.max(
    ...Object.values(snapshot.raftNodes).map((n) => n.fencingToken),
    ...Object.values(snapshot.shards).map((s) => s.highestFencingTokenSeen)
  );
  const isPartitionedOrStale =
    isExplicitZombie ||
    !hasMajorityConnectivity(snapshot, leader.nodeId) ||
    fencingToken < maxToken;

  const entryIndex = getLastLogIndex(leader) + 1;
  const newEntry: RaftLogEntry = {
    index: entryIndex,
    term: leader.currentTerm,
    command: taggedCommand,
    committed: false,
    applied: false,
    proposerId: leader.nodeId,
    createdTick: snapshot.tick,
    hlc,
  };
  leader.log.push(newEntry);
  leader.matchIndex[leader.nodeId] = entryIndex;
  leader.nextIndex[leader.nodeId] = entryIndex + 1;

  if (taggedCommand.kind === 'SET_KV' && taggedCommand.key !== undefined) {
    const existingLinOp = snapshot.linearizabilityHistory.some((op) => op.id === taggedCommand.id);
    if (!existingLinOp) {
      const linOp: LinearizabilityOp = {
        id: taggedCommand.id,
        clientId: taggedCommand.clientId ?? `client-${leader.nodeId}`,
        kind: 'write',
        key: taggedCommand.key,
        invokeTick: snapshot.tick,
        completeTick: null,
        inputValue: taggedCommand.value ?? null,
        ok: false,
        branchId: snapshot.branchId,
        nodeId: leader.nodeId,
      };
      snapshot.linearizabilityHistory.push(linOp);
    }
  }

  // If this is an isolated/stale Zombie Leader write (or explicitly routed zombie write),
  // attempt to push directly to storage shard with its old fencing token.
  // Safe mode (disableFencingTokens=false) rejects stale tokens; buggy mode accepts & exposes WAL regression.
  if (isPartitionedOrStale && (isExplicitZombie || snapshot.protocolFlags.disableFencingTokens)) {
    const targetShard: ShardId =
      (taggedCommand.fromAccount ? resolveAccountShard(snapshot, taggedCommand.fromAccount) : null) ??
      'Shard-Alpha';
    const res = applyDirectFencedCommand(snapshot, targetShard, taggedCommand, fencingToken);
    if (taggedCommand.kind === 'SET_KV') {
      const linOp = snapshot.linearizabilityHistory.find(
        (op) => op.id === taggedCommand.id && op.completeTick === null
      );
      if (linOp) {
        linOp.completeTick = snapshot.tick;
        linOp.ok = res.accepted && !isExplicitZombie;
        if (linOp.ok) {
          linOp.outputValue = taggedCommand.value ?? null;
        }
      }
    }
    broadcastAppendEntries(snapshot, kernel, prng, leader);
    return {
      accepted: res.accepted,
      leaderId: leader.nodeId,
      logIndex: entryIndex,
      fencingToken,
    };
  }

  if (getMajorityCount(snapshot) === 1) {
    leader.commitIndex = entryIndex;
    newEntry.committed = true;
    applyCommittedEntries(snapshot, kernel, prng, leader);
  } else {
    if (snapshot.protocolFlags.allowOutOfOrderApply) {
      applyCommittedEntries(snapshot, kernel, prng, leader);
    }
    broadcastAppendEntries(snapshot, kernel, prng, leader);
  }

  return {
    accepted: true,
    leaderId: leader.nodeId,
    logIndex: entryIndex,
    fencingToken,
  };
}

/**
 * Submits a client read for `key`.
 * When `allowStaleRead` is true, responds immediately from `targetNodeId`'s local `kvState`
 * (exposing non-linearizable stale reads). When false, enforces ReadIndex quorum confirmation.
 */
export function submitRaftRead(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  key: string,
  targetNodeId?: string,
  clientId?: string
): { requestId: string; value: JsonValue | null; stale: boolean; pending: boolean } {
  const opSeq = snapshot.linearizabilityHistory.length + 1;
  const requestId = `lin-read-${snapshot.tick}-${opSeq}`;

  const activeLeader = Object.values(snapshot.raftNodes)
    .filter((n) => n.role === 'leader' && isNodeAlive(snapshot, n.nodeId))
    .sort((a, b) => b.currentTerm - a.currentTerm || b.fencingToken - a.fencingToken)[0];

  const explicitTarget = targetNodeId ? snapshot.raftNodes[targetNodeId] : undefined;
  const target = explicitTarget ?? activeLeader ?? Object.values(snapshot.raftNodes)[0];

  if (!target || !isNodeAlive(snapshot, target.nodeId)) {
    snapshot.linearizabilityHistory.push({
      id: requestId,
      clientId: clientId ?? 'client-read',
      kind: 'read',
      key,
      invokeTick: snapshot.tick,
      completeTick: snapshot.tick,
      outputValue: null,
      ok: false,
      branchId: snapshot.branchId,
      nodeId: targetNodeId ?? 'node-1',
    });
    return { requestId, value: null, stale: false, pending: false };
  }

  if (snapshot.protocolFlags.allowStaleRead) {
    const val = target.kvState[key] ?? null;
    snapshot.linearizabilityHistory.push({
      id: requestId,
      clientId: clientId ?? `client-${target.nodeId}`,
      kind: 'read',
      key,
      invokeTick: snapshot.tick,
      completeTick: snapshot.tick,
      outputValue: val,
      ok: true,
      branchId: snapshot.branchId,
      nodeId: target.nodeId,
    });
    return { requestId, value: val, stale: true, pending: false };
  }

  // Linearizable ReadIndex quorum path: must be served by a leader confirming quorum heartbeat.
  const readLeader = target.role === 'leader' ? target : activeLeader;
  if (!readLeader || !isNodeAlive(snapshot, readLeader.nodeId)) {
    snapshot.linearizabilityHistory.push({
      id: requestId,
      clientId: clientId ?? `client-${target.nodeId}`,
      kind: 'read',
      key,
      invokeTick: snapshot.tick,
      completeTick: snapshot.tick,
      outputValue: null,
      ok: false,
      branchId: snapshot.branchId,
      nodeId: target.nodeId,
    });
    return { requestId, value: null, stale: false, pending: false };
  }

  const readIndex = readLeader.commitIndex;
  const effectiveClientId = clientId ?? `client-${readLeader.nodeId}`;

  snapshot.linearizabilityHistory.push({
    id: requestId,
    clientId: effectiveClientId,
    kind: 'read',
    key,
    invokeTick: snapshot.tick,
    completeTick: null,
    ok: false,
    branchId: snapshot.branchId,
    nodeId: readLeader.nodeId,
  });

  if (getMajorityCount(snapshot) === 1 && readLeader.lastApplied >= readIndex) {
    const val = readLeader.kvState[key] ?? null;
    const linOp = snapshot.linearizabilityHistory[snapshot.linearizabilityHistory.length - 1]!;
    linOp.completeTick = snapshot.tick;
    linOp.ok = true;
    linOp.outputValue = val;
    return { requestId, value: val, stale: false, pending: false };
  }

  if (!readLeader.readIndexQueue) {
    readLeader.readIndexQueue = [];
  }
  readLeader.readIndexQueue.push({
    requestId,
    readIndex,
    acks: [readLeader.nodeId],
    clientId: effectiveClientId,
    key,
  });

  const peers = Object.keys(snapshot.raftNodes)
    .filter((id) => id !== readLeader.nodeId)
    .sort(compareStrings);
  for (const peerId of peers) {
    kernel.sendPacket(snapshot, prng, {
      protocol: 'raft',
      type: 'RAFT_READ_INDEX',
      from: readLeader.nodeId,
      to: peerId,
      payload: {
        kind: 'raft_read_index_req',
        requestId,
        clientId: effectiveClientId,
        key,
        term: readLeader.currentTerm,
        readIndex,
        requesterId: readLeader.nodeId,
      },
    });
  }

  return { requestId, value: null, stale: false, pending: true };
}

/**
 * Crashes a Raft node immediately, halting event processing and marking volatile election state down.
 */
export function crashRaftNode(snapshot: ClusterSnapshot, nodeId: string): void {
  snapshot.network.crashedNodes[nodeId] = true;
  const node = snapshot.raftNodes[nodeId];
  if (!node) return;
  node.role = 'crashed';
  node.votesReceived = [];
  node.preVotesReceived = [];
  node.isPreVotePhase = false;
  failPendingReadIndexOps(snapshot, node);
}

/**
 * Recovers a crashed Raft node, replaying WAL/2PC durable state and scheduling fresh election timers.
 */
export function recoverRaftNode(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  nodeId: string
): void {
  snapshot.network.crashedNodes[nodeId] = false;
  delete snapshot.network.pausedNodes[nodeId];

  const node = snapshot.raftNodes[nodeId];
  if (node) {
    node.role = 'follower';
    node.leaderId = null;
    node.votesReceived = [];
    node.preVotesReceived = [];
    node.isPreVotePhase = false;
    node.electionTimeoutTicks = prng.nextInt(
      RAFT_MIN_ELECTION_TIMEOUT,
      RAFT_MAX_ELECTION_TIMEOUT + 1
    );
    node.electionDeadlineTick = snapshot.tick + node.electionTimeoutTicks;
    scheduleElectionTimer(snapshot, kernel, nodeId, node.electionDeadlineTick);
  }

  recoverShardsForNode(snapshot, kernel, prng, nodeId);

  if (snapshot.crdtNodes[nodeId]) {
    kernel.scheduleEvent(snapshot, {
      scheduledTick: snapshot.tick + 2,
      kind: 'CRDT_GOSSIP_TICK',
      targetNodeId: nodeId,
      description: `Resume CRDT gossip after recovery on ${nodeId}`,
    });
  }
}

/**
 * Pauses a Raft node (SIGSTOP / GC stop-the-world pause) until `untilTick`.
 * Preserves `leaderId` so a paused leader resumes believing it still holds leadership & fencingToken.
 */
export function pauseRaftNode(
  snapshot: ClusterSnapshot,
  nodeId: string,
  untilTick: number | null
): void {
  snapshot.network.pausedNodes[nodeId] = {
    pausedUntilTick: untilTick,
    reason: 'SIGSTOP / GC stop-the-world pause',
  };
  const node = snapshot.raftNodes[nodeId];
  if (!node || node.role === 'crashed') return;
  node.role = 'paused';
}

/**
 * Resumes a paused Raft node. If it was leader prior to pause (`leaderId === nodeId`),
 * it resumes as `'leader'` with its old term and fencing token (creating a GC-pause Zombie Leader).
 */
export function resumeRaftNode(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  nodeId: string
): void {
  delete snapshot.network.pausedNodes[nodeId];
  reschedulePendingCoordinatorTimeouts(snapshot, kernel, nodeId);
  const node = snapshot.raftNodes[nodeId];
  if (!node || snapshot.network.crashedNodes[nodeId]) return;

  if (node.leaderId === nodeId && node.fencingToken > 0) {
    node.role = 'leader';
    node.lastHeartbeatTick = snapshot.tick;
    broadcastAppendEntries(snapshot, kernel, prng, node);
    scheduleHeartbeatTimer(snapshot, kernel, nodeId, snapshot.tick + node.heartbeatIntervalTicks);
    return;
  }

  node.role = 'follower';
  node.electionTimeoutTicks = prng.nextInt(RAFT_MIN_ELECTION_TIMEOUT, RAFT_MAX_ELECTION_TIMEOUT + 1);
  node.electionDeadlineTick = snapshot.tick + node.electionTimeoutTicks;
  scheduleElectionTimer(snapshot, kernel, nodeId, node.electionDeadlineTick);
}
