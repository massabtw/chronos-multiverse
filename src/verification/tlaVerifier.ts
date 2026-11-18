/**
 * Chronos Multiverse — Formal TLA+ Temporal Invariant Prover
 *
 * Pure deterministic invariant verification engine (Node.js & Browser safe).
 * Continuously evaluates 6 formal safety and liveness properties over
 * ClusterSnapshot:
 *   1. INV_ELECTION_SAFETY (Safety)
 *   2. INV_LOG_MATCHING (Safety)
 *   3. INV_MONETARY_CONSERVATION (Safety)
 *   4. INV_FENCING_ISOLATION (Safety)
 *   5. INV_LINEARIZABILITY (Safety — Wing-Gong register interval checker)
 *   6. INV_DEADLOCK_FREEDOM (Liveness — Wait-For Graph DFS cycle & age check)
 */

import type {
  ClusterSnapshot,
  HLCState,
  IInvariantProver,
  InvariantId,
  InvariantReport,
  InvariantViolation,
  LinearizabilityOp,
  RaftLogEntry,
  ShardId,
  TwoPCTransaction,
  WALRecord,
  WaitForEdge,
} from '../core/types';

export const DEADLOCK_LIVENESS_THRESHOLD_TICKS = 8;
const MAX_LINEARIZABILITY_SEARCH_STEPS = 50_000;
const UNSET_REGISTER = '__CHRONOS_UNSET_REGISTER__';

export const ALL_INVARIANT_IDS: readonly InvariantId[] = [
  'INV_ELECTION_SAFETY',
  'INV_LOG_MATCHING',
  'INV_MONETARY_CONSERVATION',
  'INV_FENCING_ISOLATION',
  'INV_LINEARIZABILITY',
  'INV_DEADLOCK_FREEDOM',
];

interface InvariantMetadata {
  name: string;
  description: string;
}

export const INVARIANT_METADATA: Record<InvariantId, InvariantMetadata> = {
  INV_ELECTION_SAFETY: {
    name: 'Election Safety',
    description: 'At most one Raft leader may exist or propose entries in any given term.',
  },
  INV_LOG_MATCHING: {
    name: 'Log Matching',
    description:
      'If two Raft logs contain an entry with the same index and term, their prefixes through that index are identical.',
  },
  INV_MONETARY_CONSERVATION: {
    name: 'Monetary Conservation',
    description:
      'Total balance plus locked escrow across all shards must equal initialTotalBalance with zero negative balances.',
  },
  INV_FENCING_ISOLATION: {
    name: 'Fencing Isolation',
    description:
      'Storage shards must never apply WAL mutations with a fencing token lower than any higher token already observed.',
  },
  INV_LINEARIZABILITY: {
    name: 'Linearizability',
    description:
      'All read, write, and CAS operations must admit a valid sequential ordering respecting real-time precedence.',
  },
  INV_DEADLOCK_FREEDOM: {
    name: 'Deadlock Freedom',
    description:
      'Distributed Wait-For Graph must remain free of persistent circular lock-wait cycles.',
  },
};

export function createInitialInvariantReports(tick = 0): Record<InvariantId, InvariantReport> {
  return {
    INV_ELECTION_SAFETY: {
      id: 'INV_ELECTION_SAFETY',
      name: INVARIANT_METADATA.INV_ELECTION_SAFETY.name,
      description: INVARIANT_METADATA.INV_ELECTION_SAFETY.description,
      status: 'not_evaluated',
      lastCheckedTick: tick,
      checkCount: 0,
      violationCount: 0,
      latestViolation: null,
    },
    INV_LOG_MATCHING: {
      id: 'INV_LOG_MATCHING',
      name: INVARIANT_METADATA.INV_LOG_MATCHING.name,
      description: INVARIANT_METADATA.INV_LOG_MATCHING.description,
      status: 'not_evaluated',
      lastCheckedTick: tick,
      checkCount: 0,
      violationCount: 0,
      latestViolation: null,
    },
    INV_MONETARY_CONSERVATION: {
      id: 'INV_MONETARY_CONSERVATION',
      name: INVARIANT_METADATA.INV_MONETARY_CONSERVATION.name,
      description: INVARIANT_METADATA.INV_MONETARY_CONSERVATION.description,
      status: 'not_evaluated',
      lastCheckedTick: tick,
      checkCount: 0,
      violationCount: 0,
      latestViolation: null,
    },
    INV_FENCING_ISOLATION: {
      id: 'INV_FENCING_ISOLATION',
      name: INVARIANT_METADATA.INV_FENCING_ISOLATION.name,
      description: INVARIANT_METADATA.INV_FENCING_ISOLATION.description,
      status: 'not_evaluated',
      lastCheckedTick: tick,
      checkCount: 0,
      violationCount: 0,
      latestViolation: null,
    },
    INV_LINEARIZABILITY: {
      id: 'INV_LINEARIZABILITY',
      name: INVARIANT_METADATA.INV_LINEARIZABILITY.name,
      description: INVARIANT_METADATA.INV_LINEARIZABILITY.description,
      status: 'not_evaluated',
      lastCheckedTick: tick,
      checkCount: 0,
      violationCount: 0,
      latestViolation: null,
    },
    INV_DEADLOCK_FREEDOM: {
      id: 'INV_DEADLOCK_FREEDOM',
      name: INVARIANT_METADATA.INV_DEADLOCK_FREEDOM.name,
      description: INVARIANT_METADATA.INV_DEADLOCK_FREEDOM.description,
      status: 'not_evaluated',
      lastCheckedTick: tick,
      checkCount: 0,
      violationCount: 0,
      latestViolation: null,
    },
  };
}

/** Deterministic dual-32-bit FNV-1a digest for stable violation IDs across replays. */
function stableEvidenceHash(input: string): string {
  let h1 = 0x811c9dc5;
  let h2 = 0x9e3779b9;
  for (let i = 0; i < input.length; i++) {
    const code = input.charCodeAt(i);
    h1 ^= code;
    h1 = Math.imul(h1, 0x01000193) >>> 0;
    h2 ^= code + i;
    h2 = Math.imul(h2, 0x85ebca6b) >>> 0;
  }
  return `${h1.toString(16).padStart(8, '0')}${h2.toString(16).padStart(8, '0')}`;
}

function canonicalValueString(value: unknown): string {
  if (value === undefined) return 'undefined';
  if (value === null) return 'null';
  if (typeof value === 'boolean' || typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? JSON.stringify(value) : 'null';
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalValueString(item)).join(',')}]`;
  }
  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record).sort();
    const parts: string[] = [];
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i];
      if (k === undefined) continue;
      const v = record[k];
      if (v === undefined) continue;
      parts.push(`${JSON.stringify(k)}:${canonicalValueString(v)}`);
    }
    return `{${parts.join(',')}}`;
  }
  return String(value);
}

function registerValuesEqual(currentVal: unknown, targetVal: unknown): boolean {
  if (currentVal === UNSET_REGISTER) {
    return targetVal === undefined || targetVal === null;
  }
  return canonicalValueString(currentVal) === canonicalValueString(targetVal);
}

function firstAvailableHLC(snapshot: ClusterSnapshot, nodeIds: readonly string[]): HLCState | undefined {
  for (let i = 0; i < nodeIds.length; i++) {
    const nodeId = nodeIds[i];
    if (nodeId === undefined) continue;
    const clock = snapshot.clocks[nodeId];
    if (clock !== undefined) {
      return clock.hlc;
    }
  }
  return undefined;
}

function buildViolation(params: {
  snapshot: ClusterSnapshot;
  invariantId: InvariantId;
  evidenceKey: string;
  severity: 'critical' | 'warning';
  summary: string;
  details: string;
  involvedNodeIds?: string[];
  involvedTxIds?: string[];
  involvedPacketIds?: string[];
  causalChainEventIds?: string[];
}): InvariantViolation {
  const involvedNodeIds = params.involvedNodeIds ?? [];
  const hlc = firstAvailableHLC(params.snapshot, involvedNodeIds);
  const digest = stableEvidenceHash(
    `${params.snapshot.branchId}:${params.invariantId}:${params.evidenceKey}`
  );
  return {
    id: `viol-${params.invariantId}-${digest}`,
    invariantId: params.invariantId,
    tick: params.snapshot.tick,
    branchId: params.snapshot.branchId,
    merkleRoot: params.snapshot.merkleRoot,
    severity: params.severity,
    summary: params.summary,
    details: params.details,
    involvedNodeIds,
    involvedTxIds: params.involvedTxIds ?? [],
    involvedPacketIds: params.involvedPacketIds ?? [],
    causalChainEventIds: params.causalChainEventIds ?? [],
    ...(hlc !== undefined ? { hlc } : {}),
  };
}

// ============================================================================
// Invariant 1: INV_ELECTION_SAFETY
// ============================================================================

function checkElectionSafety(snapshot: ClusterSnapshot): InvariantViolation | null {
  const leadersByTerm = new Map<number, Set<string>>();
  const packetIdsByTerm = new Map<number, Set<string>>();

  const addLeaderTerm = (term: number, leaderId: string): void => {
    if (leaderId.length === 0) return;
    let set = leadersByTerm.get(term);
    if (set === undefined) {
      set = new Set<string>();
      leadersByTerm.set(term, set);
    }
    set.add(leaderId);
  };

  const raftNodes = Object.values(snapshot.raftNodes);
  for (let i = 0; i < raftNodes.length; i++) {
    const node = raftNodes[i];
    if (node === undefined) continue;
    if (node.role === 'leader') {
      addLeaderTerm(node.currentTerm, node.nodeId);
    }
    for (let j = 0; j < node.log.length; j++) {
      const entry = node.log[j];
      if (entry === undefined) continue;
      if (entry.proposerId.length > 0) {
        addLeaderTerm(entry.term, entry.proposerId);
      }
    }
  }

  const allPackets = [
    ...snapshot.network.packetHistory,
    ...snapshot.network.packetsInFlight,
  ];
  for (let i = 0; i < allPackets.length; i++) {
    const pkt = allPackets[i];
    if (pkt === undefined || pkt.corrupted) continue;
    if (pkt.payload.kind === 'raft_append_req') {
      const { term, leaderId } = pkt.payload;
      addLeaderTerm(term, leaderId);
      let pktSet = packetIdsByTerm.get(term);
      if (pktSet === undefined) {
        pktSet = new Set<string>();
        packetIdsByTerm.set(term, pktSet);
      }
      if (pktSet.size < 12) {
        pktSet.add(pkt.id);
      }
    }
  }

  const sortedTerms = Array.from(leadersByTerm.keys()).sort((a, b) => b - a);
  for (let i = 0; i < sortedTerms.length; i++) {
    const term = sortedTerms[i];
    if (term === undefined) continue;
    const leaders = leadersByTerm.get(term);
    if (leaders !== undefined && leaders.size > 1) {
      const leaderList = Array.from(leaders).sort();
      const packets = Array.from(packetIdsByTerm.get(term) ?? []);
      return buildViolation({
        snapshot,
        invariantId: 'INV_ELECTION_SAFETY',
        evidenceKey: `term=${term};leaders=${leaderList.join(',')}`,
        severity: 'critical',
        summary: `Multiple Raft leaders elected in term ${term}: [${leaderList.join(', ')}]`,
        details:
          `Raft Election Safety requires at most one leader per term, but term ${term} ` +
          `observed ${leaderList.length} distinct leaders (${leaderList.join(', ')}).`,
        involvedNodeIds: leaderList,
        involvedPacketIds: packets,
      });
    }
  }

  return null;
}

// ============================================================================
// Invariant 2: INV_LOG_MATCHING
// ============================================================================

function checkLogMatching(snapshot: ClusterSnapshot): InvariantViolation | null {
  const nodes = Object.values(snapshot.raftNodes).sort((a, b) =>
    a.nodeId.localeCompare(b.nodeId)
  );
  if (nodes.length < 2) {
    return null;
  }

  const logMaps: Array<Map<number, RaftLogEntry>> = [];
  for (let i = 0; i < nodes.length; i++) {
    const node = nodes[i];
    const map = new Map<number, RaftLogEntry>();
    if (node !== undefined) {
      for (let j = 0; j < node.log.length; j++) {
        const entry = node.log[j];
        if (entry === undefined) continue;
        const existing = map.get(entry.index);
        if (
          existing !== undefined &&
          (existing.term !== entry.term || existing.command.id !== entry.command.id)
        ) {
          return buildViolation({
            snapshot,
            invariantId: 'INV_LOG_MATCHING',
            evidenceKey: `self:${node.nodeId}:idx=${entry.index}`,
            severity: 'critical',
            summary: `Duplicate conflicting log index ${entry.index} on ${node.nodeId}`,
            details:
              `Node ${node.nodeId} contains two conflicting entries at index ${entry.index}: ` +
              `(term=${existing.term}, cmd=${existing.command.id}) vs (term=${entry.term}, cmd=${entry.command.id}).`,
            involvedNodeIds: [node.nodeId],
          });
        }
        map.set(entry.index, entry);
      }
    }
    logMaps.push(map);
  }

  for (let i = 0; i < nodes.length; i++) {
    const nodeA = nodes[i];
    const mapA = logMaps[i];
    if (nodeA === undefined || mapA === undefined) continue;

    for (let j = i + 1; j < nodes.length; j++) {
      const nodeB = nodes[j];
      const mapB = logMaps[j];
      if (nodeB === undefined || mapB === undefined) continue;

      const sharedMatchingIndices: number[] = [];
      mapA.forEach((entryA, idx) => {
        const entryB = mapB.get(idx);
        if (entryB !== undefined && entryA.term === entryB.term) {
          sharedMatchingIndices.push(idx);
        }
      });

      if (sharedMatchingIndices.length === 0) {
        continue;
      }

      sharedMatchingIndices.sort((a, b) => a - b);
      const unionIndicesSet = new Set<number>();
      mapA.forEach((_, idx) => unionIndicesSet.add(idx));
      mapB.forEach((_, idx) => unionIndicesSet.add(idx));
      const unionIndices = Array.from(unionIndicesSet).sort((a, b) => a - b);

      for (let m = 0; m < sharedMatchingIndices.length; m++) {
        const matchIdx = sharedMatchingIndices[m];
        if (matchIdx === undefined) continue;
        const matchEntryA = mapA.get(matchIdx);
        if (matchEntryA === undefined) continue;

        for (let u = 0; u < unionIndices.length; u++) {
          const k = unionIndices[u];
          if (k === undefined || k > matchIdx) break;
          const pA = mapA.get(k);
          const pB = mapB.get(k);

          if (pA === undefined || pB === undefined) {
            return buildViolation({
              snapshot,
              invariantId: 'INV_LOG_MATCHING',
              evidenceKey: `${nodeA.nodeId}:${nodeB.nodeId}:match=${matchIdx}:gap=${k}`,
              severity: 'critical',
              summary: `Log Matching violated between ${nodeA.nodeId} and ${nodeB.nodeId} at prefix index ${k}`,
              details:
                `${nodeA.nodeId} and ${nodeB.nodeId} share (index=${matchIdx}, term=${matchEntryA.term}), ` +
                `but preceding index ${k} is missing on ${pA === undefined ? nodeA.nodeId : nodeB.nodeId}.`,
              involvedNodeIds: [nodeA.nodeId, nodeB.nodeId],
            });
          }

          if (
            pA.term !== pB.term ||
            pA.command.id !== pB.command.id ||
            pA.command.kind !== pB.command.kind
          ) {
            return buildViolation({
              snapshot,
              invariantId: 'INV_LOG_MATCHING',
              evidenceKey: `${nodeA.nodeId}:${nodeB.nodeId}:match=${matchIdx}:diff=${k}`,
              severity: 'critical',
              summary: `Log prefix divergence between ${nodeA.nodeId} and ${nodeB.nodeId} at index ${k}`,
              details:
                `${nodeA.nodeId} and ${nodeB.nodeId} share (index=${matchIdx}, term=${matchEntryA.term}), ` +
                `yet entry ${k} differs: ${nodeA.nodeId}=(term=${pA.term}, cmd=${pA.command.id}, kind=${pA.command.kind}) ` +
                `vs ${nodeB.nodeId}=(term=${pB.term}, cmd=${pB.command.id}, kind=${pB.command.kind}).`,
              involvedNodeIds: [nodeA.nodeId, nodeB.nodeId],
            });
          }
        }
      }
    }
  }

  return null;
}

// ============================================================================
// Invariant 3: INV_MONETARY_CONSERVATION
// ============================================================================

function checkMonetaryConservation(snapshot: ClusterSnapshot): InvariantViolation | null {
  const canonicalShards: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
  const extraShards = (Object.keys(snapshot.shards) as ShardId[]).filter(
    (s) => !canonicalShards.includes(s)
  );
  const shardOrder: ShardId[] = [...canonicalShards, ...extraShards.sort()];

  let totalBalance = 0;
  let totalEscrow = 0;
  const perShardBreakdown: string[] = [];
  const negativeAnomalies: string[] = [];
  const involvedNodes = new Set<string>();

  for (let i = 0; i < shardOrder.length; i++) {
    const shardId = shardOrder[i];
    if (shardId === undefined) continue;
    const shard = snapshot.shards[shardId];
    if (shard === undefined) continue;

    let shardBalance = 0;
    let shardEscrow = 0;
    const accounts = Object.values(shard.accounts).sort((a, b) =>
      a.accountId.localeCompare(b.accountId)
    );
    for (let j = 0; j < accounts.length; j++) {
      const acct = accounts[j];
      if (acct === undefined) continue;
      const escrow = acct.escrowLocked ?? 0;

      if (!Number.isFinite(acct.balance) || acct.balance < 0) {
        negativeAnomalies.push(`${shardId}/${acct.accountId} balance=${acct.balance}`);
        involvedNodes.add(shard.leaderNodeId);
        involvedNodes.add(shardId);
      }
      if (!Number.isFinite(escrow) || escrow < 0) {
        negativeAnomalies.push(`${shardId}/${acct.accountId} escrowLocked=${escrow}`);
        involvedNodes.add(shard.leaderNodeId);
        involvedNodes.add(shardId);
      }

      shardBalance += acct.balance;
      shardEscrow += escrow;
    }

    totalBalance += shardBalance;
    totalEscrow += shardEscrow;
    perShardBreakdown.push(`${shardId}: ${shardBalance}+escrow(${shardEscrow})`);
  }

  const totalAccounted = totalBalance + totalEscrow;
  const expectedTotal = snapshot.initialTotalBalance;
  const delta = totalAccounted - expectedTotal;

  if (negativeAnomalies.length > 0 || Math.abs(delta) > 1e-6) {
    const activeTxIds = Object.values(snapshot.transactions)
      .filter((tx) => tx.status !== 'committed' && tx.status !== 'aborted')
      .map((tx) => tx.txId)
      .slice(0, 8);
    if (involvedNodes.size === 0) {
      for (let i = 0; i < shardOrder.length; i++) {
        const sId = shardOrder[i];
        if (sId === undefined) continue;
        const s = snapshot.shards[sId];
        if (s !== undefined) {
          involvedNodes.add(sId);
        }
      }
    }

    const negKey = negativeAnomalies.join('|');
    const summaryParts: string[] = [];
    if (Math.abs(delta) > 1e-6) {
      summaryParts.push(
        `Total monetary supply drifted to ${totalAccounted} (expected ${expectedTotal}, delta ${delta > 0 ? `+${delta}` : delta})`
      );
    }
    if (negativeAnomalies.length > 0) {
      summaryParts.push(`Negative balance/escrow detected: ${negativeAnomalies.join(', ')}`);
    }

    return buildViolation({
      snapshot,
      invariantId: 'INV_MONETARY_CONSERVATION',
      evidenceKey: `total=${totalAccounted};expected=${expectedTotal};neg=${negKey}`,
      severity: 'critical',
      summary: summaryParts.join('; '),
      details:
        `Monetary Conservation requires sum(balance + escrowLocked) === ${expectedTotal} with non-negative balances. ` +
        `Observed balance=${totalBalance}, escrow=${totalEscrow}, sum=${totalAccounted}. ` +
        `Shards: [${perShardBreakdown.join(', ')}].`,
      involvedNodeIds: Array.from(involvedNodes).sort(),
      involvedTxIds: activeTxIds,
    });
  }

  return null;
}

// ============================================================================
// Invariant 4: INV_FENCING_ISOLATION
// ============================================================================

function getPacketFencingToken(payload: ClusterSnapshot['network']['packetHistory'][number]['payload']): number | null {
  switch (payload.kind) {
    case 'twopc_prepare':
    case 'twopc_decision':
    case 'raft_append_req':
    case 'raft_vote_req':
    case 'raft_prevote_req':
      return payload.fencingToken;
    case 'raft_client_cmd':
      return payload.command.fencingToken ?? null;
    default:
      return null;
  }
}

function checkFencingIsolation(snapshot: ClusterSnapshot): InvariantViolation | null {
  const shardIds = (Object.keys(snapshot.shards) as ShardId[]).sort();

  // Index earliest delivery tick of higher fencing tokens delivered to each shard.
  const deliveredTokensByShard = new Map<ShardId, Array<{ token: number; tick: number; packetId: string }>>();
  for (let i = 0; i < snapshot.network.packetHistory.length; i++) {
    const pkt = snapshot.network.packetHistory[i];
    if (pkt === undefined || pkt.corrupted || pkt.status !== 'delivered') continue;
    const tok = getPacketFencingToken(pkt.payload);
    if (tok === null || tok <= 0) continue;
    const targetShard = pkt.to as ShardId;
    if (snapshot.shards[targetShard] === undefined) continue;
    let list = deliveredTokensByShard.get(targetShard);
    if (list === undefined) {
      list = [];
      deliveredTokensByShard.set(targetShard, list);
    }
    list.push({
      token: tok,
      tick: pkt.deliveredTick ?? pkt.deliverTick,
      packetId: pkt.id,
    });
  }

  for (let s = 0; s < shardIds.length; s++) {
    const shardId = shardIds[s];
    if (shardId === undefined) continue;
    const shard = snapshot.shards[shardId];
    if (shard === undefined) continue;

    // 1. WAL token regression check (ordered stably by LSN).
    const indexedWal = shard.wal.map((rec, idx) => ({ rec, idx }));
    indexedWal.sort((a, b) => a.rec.lsn - b.rec.lsn || a.idx - b.idx);

    let runningMaxToken = 0;
    let runningMaxRecord: WALRecord | null = null;
    const maxTokenByAccount = new Map<string, number>();

    for (let i = 0; i < indexedWal.length; i++) {
      const item = indexedWal[i];
      if (item === undefined) continue;
      const rec = item.rec;

      if (runningMaxToken > 0 && rec.fencingToken < runningMaxToken) {
        return buildViolation({
          snapshot,
          invariantId: 'INV_FENCING_ISOLATION',
          evidenceKey: `wal:${shardId}:lsn=${rec.lsn}:tok=${rec.fencingToken}<${runningMaxToken}`,
          severity: 'critical',
          summary:
            `Stale fencing token ${rec.fencingToken} accepted on ${shardId} ` +
            `(highest seen ${runningMaxToken}) for ${rec.accountId}`,
          details:
            `${shardId} appended WAL record LSN ${rec.lsn} (${rec.operation} on ${rec.accountId}, ` +
            `tx=${rec.txId}, delta=${rec.delta}, tick=${rec.tick}) with stale fencingToken=${rec.fencingToken} ` +
            `after WAL LSN ${runningMaxRecord?.lsn ?? '?'} (tick=${runningMaxRecord?.tick ?? '?'}) ` +
            `had already established fencingToken=${runningMaxToken}.`,
          involvedNodeIds: [shardId, shard.leaderNodeId],
          involvedTxIds: [rec.txId],
        });
      }

      if (rec.fencingToken > runningMaxToken) {
        runningMaxToken = rec.fencingToken;
        runningMaxRecord = rec;
      }

      if (rec.operation === 'TX_COMMIT') {
        const prevAcctMax = maxTokenByAccount.get(rec.accountId) ?? 0;
        if (rec.fencingToken > prevAcctMax) {
          maxTokenByAccount.set(rec.accountId, rec.fencingToken);
        }
      }

      // 2. Check against any higher token packet delivered to this shard strictly before rec.tick.
      const deliveredToShard = deliveredTokensByShard.get(shardId);
      if (deliveredToShard !== undefined) {
        for (let p = 0; p < deliveredToShard.length; p++) {
          const dPkt = deliveredToShard[p];
          if (dPkt === undefined) continue;
          if (dPkt.token > rec.fencingToken && dPkt.tick < rec.tick) {
            return buildViolation({
              snapshot,
              invariantId: 'INV_FENCING_ISOLATION',
              evidenceKey: `pkt:${shardId}:lsn=${rec.lsn}:tok=${rec.fencingToken}<${dPkt.token}`,
              severity: 'critical',
              summary:
                `Zombie write with stale token ${rec.fencingToken} applied on ${shardId} ` +
                `after token ${dPkt.token} was observed`,
              details:
                `${shardId} applied WAL LSN ${rec.lsn} (${rec.operation}, account=${rec.accountId}, ` +
                `tx=${rec.txId}) at tick ${rec.tick} with fencingToken=${rec.fencingToken}, ` +
                `even though packet ${dPkt.packetId} with higher fencingToken=${dPkt.token} had already ` +
                `reached ${shardId} at tick ${dPkt.tick}.`,
              involvedNodeIds: [shardId, shard.leaderNodeId],
              involvedTxIds: [rec.txId],
              involvedPacketIds: [dPkt.packetId],
            });
          }
        }
      }
    }

    // 3. Account lastFencingToken regression relative to its own WAL entries.
    const accounts = Object.values(shard.accounts).sort((a, b) =>
      a.accountId.localeCompare(b.accountId)
    );
    for (let a = 0; a < accounts.length; a++) {
      const acct = accounts[a];
      if (acct === undefined) continue;
      const acctWalMax = maxTokenByAccount.get(acct.accountId) ?? 0;
      if (acctWalMax > 0 && acct.lastFencingToken < acctWalMax) {
        return buildViolation({
          snapshot,
          invariantId: 'INV_FENCING_ISOLATION',
          evidenceKey: `acct:${shardId}:${acct.accountId}:${acct.lastFencingToken}<${acctWalMax}`,
          severity: 'critical',
          summary:
            `Account ${acct.accountId} fencing token regressed to ${acct.lastFencingToken} ` +
            `(prior WAL token ${acctWalMax})`,
          details:
            `Account ${acct.accountId} on ${shardId} holds lastFencingToken=${acct.lastFencingToken}, ` +
            `which is lower than prior WAL fencing token ${acctWalMax}.`,
          involvedNodeIds: [shardId, shard.leaderNodeId],
        });
      }
    }

    // 4. Committed 2PC transactions that updated after a higher WAL token on this shard.
    const txs: TwoPCTransaction[] = Object.values(snapshot.transactions);
    for (let t = 0; t < txs.length; t++) {
      const tx = txs[t];
      if (tx === undefined) continue;
      if (tx.fromShard !== shardId && tx.toShard !== shardId) continue;
      if (tx.status !== 'committed' && tx.status !== 'committing') continue;
      if (tx.fencingToken >= shard.highestFencingTokenSeen) continue;

      const earlierHigherWal = indexedWal.find(
        (item) => item.rec.fencingToken > tx.fencingToken && item.rec.tick < tx.updatedTick
      );
      if (earlierHigherWal !== undefined) {
        return buildViolation({
          snapshot,
          invariantId: 'INV_FENCING_ISOLATION',
          evidenceKey: `tx:${shardId}:${tx.txId}:${tx.fencingToken}<${earlierHigherWal.rec.fencingToken}`,
          severity: 'critical',
          summary:
            `Stale transaction ${tx.txId} (token ${tx.fencingToken}) committed on ${shardId} ` +
            `after token ${earlierHigherWal.rec.fencingToken}`,
          details:
            `Transaction ${tx.txId} (${tx.fromAccount} -> ${tx.toAccount}, amount=${tx.amount}) ` +
            `progressed to "${tx.status}" at tick ${tx.updatedTick} using fencingToken=${tx.fencingToken}, ` +
            `after ${shardId} already observed token=${earlierHigherWal.rec.fencingToken} at tick ${earlierHigherWal.rec.tick}.`,
          involvedNodeIds: [shardId, tx.coordinatorId],
          involvedTxIds: [tx.txId],
        });
      }
    }
  }

  return null;
}

// ============================================================================
// Invariant 5: INV_LINEARIZABILITY (Wing-Gong Interval Register Checker)
// ============================================================================

interface SingleKeyLinResult {
  linearizable: boolean;
  reason?: string;
  conflictingOpIds: string[];
}

function getWriteLikeValue(op: LinearizabilityOp): unknown {
  if (op.kind === 'transfer') {
    return op.outputValue !== undefined ? op.outputValue : op.inputValue;
  }
  return op.inputValue;
}

function checkSingleKeyLinearizability(
  key: string,
  opsForKey: readonly LinearizabilityOp[]
): SingleKeyLinResult {
  const requiredOps: LinearizabilityOp[] = [];
  const rawOptionalWrites: LinearizabilityOp[] = [];
  const observedReadAndExpectedValues = new Set<string>();

  for (let i = 0; i < opsForKey.length; i++) {
    const op = opsForKey[i];
    if (op === undefined) continue;

    if (op.completeTick === null) {
      if (op.kind === 'write' || op.kind === 'cas' || (op.kind === 'transfer' && op.outputValue !== undefined)) {
        rawOptionalWrites.push(op);
      }
      continue;
    }

    if (op.kind === 'read') {
      if (!op.ok) continue;
      requiredOps.push(op);
      observedReadAndExpectedValues.add(canonicalValueString(op.outputValue ?? null));
      continue;
    }

    if (op.kind === 'write') {
      if (!op.ok) continue;
      requiredOps.push(op);
      continue;
    }

    if (op.kind === 'cas') {
      requiredOps.push(op);
      if (op.expectedValue !== undefined) {
        observedReadAndExpectedValues.add(canonicalValueString(op.expectedValue));
      }
      continue;
    }

    if (op.kind === 'transfer') {
      if (!op.ok || op.outputValue === undefined) continue;
      requiredOps.push(op);
    }
  }

  // Only keep requiredOps if there is at least one read or CAS to constrain values.
  const hasObservation = requiredOps.some((op) => op.kind === 'read' || op.kind === 'cas');
  if (!hasObservation) {
    return { linearizable: true, conflictingOpIds: [] };
  }

  // Filter optional in-flight writes to only those whose value is actually observed.
  const optionalWrites = rawOptionalWrites.filter((op) =>
    observedReadAndExpectedValues.has(canonicalValueString(getWriteLikeValue(op)))
  );

  requiredOps.sort(
    (a, b) =>
      a.invokeTick - b.invokeTick ||
      (a.completeTick ?? Number.MAX_SAFE_INTEGER) - (b.completeTick ?? Number.MAX_SAFE_INTEGER) ||
      a.id.localeCompare(b.id)
  );
  optionalWrites.sort((a, b) => a.invokeTick - b.invokeTick || a.id.localeCompare(b.id));

  const nReq = requiredOps.length;
  const nOpt = optionalWrites.length;
  const reqRemaining = new Array<boolean>(nReq).fill(true);
  const optRemaining = new Array<boolean>(nOpt).fill(true);

  const failedMemo = new Set<string>();
  let searchSteps = 0;
  let bestConsumedCount = -1;
  let bestStuckOpIds: string[] = [];
  let bestLastWriteId: string | null = null;
  let bestRegisterValue: unknown = UNSET_REGISTER;

  const buildStateKey = (currentVal: unknown): string => {
    let reqBits = '';
    for (let i = 0; i < nReq; i++) {
      reqBits += reqRemaining[i] ? '1' : '0';
    }
    let optBits = '';
    for (let i = 0; i < nOpt; i++) {
      optBits += optRemaining[i] ? '1' : '0';
    }
    const valSig = currentVal === UNSET_REGISTER ? UNSET_REGISTER : canonicalValueString(currentVal);
    return `${reqBits}|${optBits}|${valSig}`;
  };

  const getMinRequiredCompleteTick = (): number => {
    let minComplete = Number.POSITIVE_INFINITY;
    for (let i = 0; i < nReq; i++) {
      if (!reqRemaining[i]) continue;
      const op = requiredOps[i];
      if (op !== undefined && op.completeTick !== null && op.completeTick < minComplete) {
        minComplete = op.completeTick;
      }
    }
    return minComplete;
  };

  const search = (
    currentVal: unknown,
    consumedCount: number,
    lastWriteId: string | null
  ): boolean => {
    searchSteps += 1;
    if (searchSteps > MAX_LINEARIZABILITY_SEARCH_STEPS) {
      return false;
    }

    // Greedily consume all currently available reads (and failed CAS) matching currentVal.
    // By the Register Lemma, consuming matching available reads does not change state and strictly
    // relaxes real-time blockers for remaining operations.
    const autoConsumedReqIndices: number[] = [];
    let progressed = true;
    while (progressed) {
      progressed = false;
      const minComplete = getMinRequiredCompleteTick();
      for (let i = 0; i < nReq; i++) {
        if (!reqRemaining[i]) continue;
        const op = requiredOps[i];
        if (op === undefined || op.invokeTick > minComplete) continue;

        if (op.kind === 'read' && registerValuesEqual(currentVal, op.outputValue)) {
          reqRemaining[i] = false;
          autoConsumedReqIndices.push(i);
          consumedCount += 1;
          progressed = true;
        } else if (
          op.kind === 'cas' &&
          !op.ok &&
          !registerValuesEqual(currentVal, op.expectedValue)
        ) {
          reqRemaining[i] = false;
          autoConsumedReqIndices.push(i);
          consumedCount += 1;
          progressed = true;
        }
      }
    }

    // Check if all required operations are linearized.
    let anyRemaining = false;
    for (let i = 0; i < nReq; i++) {
      if (reqRemaining[i]) {
        anyRemaining = true;
        break;
      }
    }
    if (!anyRemaining) {
      return true;
    }

    const memoKey = buildStateKey(currentVal);
    if (failedMemo.has(memoKey)) {
      for (let i = 0; i < autoConsumedReqIndices.length; i++) {
        const idx = autoConsumedReqIndices[i];
        if (idx !== undefined) reqRemaining[idx] = true;
      }
      return false;
    }

    const minComplete = getMinRequiredCompleteTick();

    // Record deepest stuck state for accurate conflict diagnostics if no path succeeds.
    if (consumedCount > bestConsumedCount) {
      bestConsumedCount = consumedCount;
      bestLastWriteId = lastWriteId;
      bestRegisterValue = currentVal;
      const stuckIds: string[] = [];
      for (let i = 0; i < nReq; i++) {
        if (!reqRemaining[i]) continue;
        const op = requiredOps[i];
        if (op !== undefined && op.invokeTick <= minComplete) {
          stuckIds.push(op.id);
        }
      }
      bestStuckOpIds = stuckIds;
    }

    // Gather candidate state-mutating operations available before minComplete.
    const candidates: Array<{ isOptional: boolean; index: number; op: LinearizabilityOp; sortDeadline: number }> = [];

    for (let i = 0; i < nReq; i++) {
      if (!reqRemaining[i]) continue;
      const op = requiredOps[i];
      if (op === undefined || op.invokeTick > minComplete) continue;

      if (op.kind === 'write' || op.kind === 'transfer') {
        candidates.push({
          isOptional: false,
          index: i,
          op,
          sortDeadline: op.completeTick ?? Number.MAX_SAFE_INTEGER,
        });
      } else if (
        op.kind === 'cas' &&
        op.ok &&
        registerValuesEqual(currentVal, op.expectedValue)
      ) {
        candidates.push({
          isOptional: false,
          index: i,
          op,
          sortDeadline: op.completeTick ?? Number.MAX_SAFE_INTEGER,
        });
      }
    }

    for (let i = 0; i < nOpt; i++) {
      if (!optRemaining[i]) continue;
      const op = optionalWrites[i];
      if (op === undefined || op.invokeTick > minComplete) continue;

      if (op.kind === 'write' || op.kind === 'transfer') {
        candidates.push({
          isOptional: true,
          index: i,
          op,
          sortDeadline: Number.MAX_SAFE_INTEGER,
        });
      } else if (op.kind === 'cas' && registerValuesEqual(currentVal, op.expectedValue)) {
        candidates.push({
          isOptional: true,
          index: i,
          op,
          sortDeadline: Number.MAX_SAFE_INTEGER,
        });
      }
    }

    // Earliest-deadline-first ordering finds valid serializations rapidly.
    candidates.sort((a, b) => a.sortDeadline - b.sortDeadline || a.op.invokeTick - b.op.invokeTick);

    for (let c = 0; c < candidates.length; c++) {
      const cand = candidates[c];
      if (cand === undefined) continue;

      const nextVal = getWriteLikeValue(cand.op);
      if (cand.isOptional) {
        optRemaining[cand.index] = false;
      } else {
        reqRemaining[cand.index] = false;
      }

      const solved = search(
        nextVal,
        consumedCount + (cand.isOptional ? 0 : 1),
        cand.op.id
      );
      if (solved) {
        return true;
      }

      if (cand.isOptional) {
        optRemaining[cand.index] = true;
      } else {
        reqRemaining[cand.index] = true;
      }
    }

    failedMemo.add(memoKey);
    for (let i = 0; i < autoConsumedReqIndices.length; i++) {
      const idx = autoConsumedReqIndices[i];
      if (idx !== undefined) reqRemaining[idx] = true;
    }
    return false;
  };

  const linearizable = search(UNSET_REGISTER, 0, null);
  if (linearizable) {
    return { linearizable: true, conflictingOpIds: [] };
  }

  const conflictingSet = new Set<string>(bestStuckOpIds);
  if (bestLastWriteId !== null) {
    conflictingSet.add(bestLastWriteId);
  }
  const conflictingOpIds = Array.from(conflictingSet);

  const primaryStuckOp = opsForKey.find((op) => bestStuckOpIds.includes(op.id));
  const currentStr =
    bestRegisterValue === UNSET_REGISTER ? '<unset>' : canonicalValueString(bestRegisterValue);

  const reason =
    primaryStuckOp !== undefined
      ? `Key "${key}": ${primaryStuckOp.kind} op ${primaryStuckOp.id} ` +
        `[${primaryStuckOp.invokeTick}, ${primaryStuckOp.completeTick ?? 'inflight'}] ` +
        `observed ${canonicalValueString(primaryStuckOp.outputValue ?? primaryStuckOp.expectedValue)} ` +
        `while linearizable register state was ${currentStr}` +
        (bestLastWriteId !== null ? ` (after write ${bestLastWriteId})` : '')
      : `Key "${key}": no valid real-time linearization exists across ${requiredOps.length} completed operations.`;

  return {
    linearizable: false,
    reason,
    conflictingOpIds,
  };
}

function checkLinearizabilityInvariant(
  prover: IInvariantProver,
  snapshot: ClusterSnapshot
): InvariantViolation | null {
  const result = prover.checkLinearizability(snapshot.linearizabilityHistory);
  if (result.linearizable) {
    return null;
  }

  const conflictOps = snapshot.linearizabilityHistory.filter((op) =>
    result.conflictingOpIds.includes(op.id)
  );
  const involvedNodes = Array.from(new Set(conflictOps.map((op) => op.nodeId))).sort();
  const keys = Array.from(new Set(conflictOps.map((op) => op.key))).sort();

  return buildViolation({
    snapshot,
    invariantId: 'INV_LINEARIZABILITY',
    evidenceKey: `keys=${keys.join(',')};ops=${result.conflictingOpIds.slice().sort().join(',')}`,
    severity: 'critical',
    summary: result.reason ?? 'Linearizability violation detected in operation history',
    details:
      `Wing-Gong interval-graph checker found a non-linearizable execution sequence. ` +
      `${result.reason ?? ''} Conflicting operations: [${result.conflictingOpIds.join(', ')}].`,
    involvedNodeIds: involvedNodes,
  });
}

// ============================================================================
// Invariant 6: INV_DEADLOCK_FREEDOM
// ============================================================================

function checkDeadlockFreedom(snapshot: ClusterSnapshot): InvariantViolation | null {
  const edges = snapshot.waitForGraph;
  if (edges.length === 0) {
    return null;
  }

  const adj = new Map<string, WaitForEdge[]>();
  const allTxIdsSet = new Set<string>();

  for (let i = 0; i < edges.length; i++) {
    const edge = edges[i];
    if (edge === undefined) continue;
    allTxIdsSet.add(edge.waitingTxId);
    allTxIdsSet.add(edge.holdingTxId);
    let list = adj.get(edge.waitingTxId);
    if (list === undefined) {
      list = [];
      adj.set(edge.waitingTxId, list);
    }
    list.push(edge);
  }

  adj.forEach((list) => {
    list.sort(
      (a, b) =>
        a.holdingTxId.localeCompare(b.holdingTxId) ||
        a.resourceAccountId.localeCompare(b.resourceAccountId) ||
        a.sinceTick - b.sinceTick
    );
  });

  const sortedNodes = Array.from(allTxIdsSet).sort();
  const color = new Map<string, 0 | 1 | 2>();
  const stackNodes: string[] = [];
  const stackEdges: WaitForEdge[] = [];

  let detectedViolation: InvariantViolation | null = null;

  const evaluateCycle = (cycleEdges: WaitForEdge[]): InvariantViolation | null => {
    let cycleFormedTick = 0;
    const txOrder: string[] = [];
    const shardSet = new Set<string>();
    const resourceSet = new Set<string>();

    for (let i = 0; i < cycleEdges.length; i++) {
      const e = cycleEdges[i];
      if (e === undefined) continue;
      if (e.sinceTick > cycleFormedTick) {
        cycleFormedTick = e.sinceTick;
      }
      txOrder.push(e.waitingTxId);
      shardSet.add(e.shardId);
      const shardLeader = snapshot.shards[e.shardId]?.leaderNodeId;
      if (shardLeader !== undefined && shardLeader.length > 0) {
        shardSet.add(shardLeader);
      }
      resourceSet.add(`${e.shardId}/${e.resourceAccountId}`);
    }

    const ageTicks = Math.max(0, snapshot.tick - cycleFormedTick);
    const detectorDisabled = !snapshot.protocolFlags.enableDeadlockDetector;

    if (!detectorDisabled && ageTicks < DEADLOCK_LIVENESS_THRESHOLD_TICKS) {
      return null;
    }

    const normalizedTxIds = Array.from(new Set(txOrder)).sort();
    const cycleDesc = cycleEdges
      .map((e) => `${e.waitingTxId} --(${e.shardId}/${e.resourceAccountId})--> ${e.holdingTxId}`)
      .join(' | ');

    return buildViolation({
      snapshot,
      invariantId: 'INV_DEADLOCK_FREEDOM',
      evidenceKey: `cycle=${normalizedTxIds.join(',')};det=${detectorDisabled ? 'off' : 'on'}`,
      severity: 'critical',
      summary: detectorDisabled
        ? `Unresolvable distributed deadlock cycle (detector disabled): [${txOrder.join(' -> ')}]`
        : `Persistent distributed deadlock cycle unresolved for ${ageTicks} ticks: [${txOrder.join(' -> ')}]`,
      details:
        `Wait-For Graph DFS discovered circular lock dependency: ${cycleDesc}. ` +
        `Cycle formed at tick ${cycleFormedTick} (age=${ageTicks} ticks, threshold=${DEADLOCK_LIVENESS_THRESHOLD_TICKS}, ` +
        `enableDeadlockDetector=${snapshot.protocolFlags.enableDeadlockDetector}). ` +
        `Contended resources: [${Array.from(resourceSet).join(', ')}].`,
      involvedNodeIds: Array.from(shardSet).sort(),
      involvedTxIds: normalizedTxIds,
    });
  };

  const dfs = (u: string): void => {
    if (detectedViolation !== null) return;
    color.set(u, 1);
    stackNodes.push(u);

    const outgoing = adj.get(u) ?? [];
    for (let i = 0; i < outgoing.length; i++) {
      if (detectedViolation !== null) return;
      const edge = outgoing[i];
      if (edge === undefined) continue;
      const v = edge.holdingTxId;
      const vColor = color.get(v) ?? 0;

      if (vColor === 1) {
        const startIdx = stackNodes.indexOf(v);
        if (startIdx >= 0) {
          const cycleEdges = [...stackEdges.slice(startIdx), edge];
          const viol = evaluateCycle(cycleEdges);
          if (viol !== null) {
            detectedViolation = viol;
            return;
          }
        }
      } else if (vColor === 0) {
        stackEdges.push(edge);
        dfs(v);
        stackEdges.pop();
      }
    }

    stackNodes.pop();
    color.set(u, 2);
  };

  for (let i = 0; i < sortedNodes.length; i++) {
    const txId = sortedNodes[i];
    if (txId === undefined) continue;
    if ((color.get(txId) ?? 0) === 0) {
      dfs(txId);
      if (detectedViolation !== null) {
        return detectedViolation;
      }
    }
  }

  return null;
}

// ============================================================================
// TLAInvariantProver Implementation
// ============================================================================

export class TLAInvariantProver implements IInvariantProver {
  checkLinearizability(ops: readonly LinearizabilityOp[]): {
    linearizable: boolean;
    reason?: string;
    conflictingOpIds: string[];
  } {
    if (ops.length === 0) {
      return { linearizable: true, conflictingOpIds: [] };
    }

    const opsByKey = new Map<string, LinearizabilityOp[]>();
    for (let i = 0; i < ops.length; i++) {
      const op = ops[i];
      if (op === undefined) continue;
      let list = opsByKey.get(op.key);
      if (list === undefined) {
        list = [];
        opsByKey.set(op.key, list);
      }
      list.push(op);
    }

    const sortedKeys = Array.from(opsByKey.keys()).sort();
    for (let i = 0; i < sortedKeys.length; i++) {
      const key = sortedKeys[i];
      if (key === undefined) continue;
      const keyOps = opsByKey.get(key);
      if (keyOps === undefined) continue;

      const res = checkSingleKeyLinearizability(key, keyOps);
      if (!res.linearizable) {
        return res;
      }
    }

    return { linearizable: true, conflictingOpIds: [] };
  }

  evaluateSingle(snapshot: ClusterSnapshot, invariantId: InvariantId): InvariantViolation | null {
    switch (invariantId) {
      case 'INV_ELECTION_SAFETY':
        return checkElectionSafety(snapshot);
      case 'INV_LOG_MATCHING':
        return checkLogMatching(snapshot);
      case 'INV_MONETARY_CONSERVATION':
        return checkMonetaryConservation(snapshot);
      case 'INV_FENCING_ISOLATION':
        return checkFencingIsolation(snapshot);
      case 'INV_LINEARIZABILITY':
        return checkLinearizabilityInvariant(this, snapshot);
      case 'INV_DEADLOCK_FREEDOM':
        return checkDeadlockFreedom(snapshot);
    }
  }

  evaluateAll(snapshot: ClusterSnapshot): {
    reports: Record<InvariantId, InvariantReport>;
    newViolations: InvariantViolation[];
  } {
    const defaults = createInitialInvariantReports(snapshot.tick);
    if (snapshot.invariantReports === undefined) {
      snapshot.invariantReports = defaults;
    }

    const existingViolationIds = new Set<string>(snapshot.violations.map((v) => v.id));
    const newViolations: InvariantViolation[] = [];

    for (let i = 0; i < ALL_INVARIANT_IDS.length; i++) {
      const invId = ALL_INVARIANT_IDS[i];
      if (invId === undefined) continue;

      let report = snapshot.invariantReports[invId];
      if (report === undefined) {
        report = defaults[invId];
        snapshot.invariantReports[invId] = report;
      }

      report.lastCheckedTick = snapshot.tick;
      report.checkCount += 1;

      const violation = this.evaluateSingle(snapshot, invId);
      if (violation !== null) {
        report.status = 'violated';
        const alreadyRecorded =
          existingViolationIds.has(violation.id) ||
          report.latestViolation?.id === violation.id;
        if (!alreadyRecorded) {
          existingViolationIds.add(violation.id);
          report.violationCount += 1;
          report.latestViolation = violation;
          newViolations.push(violation);
        }
      } else if (report.violationCount === 0) {
        report.status = 'holding';
      }
    }

    return {
      reports: snapshot.invariantReports,
      newViolations,
    };
  }
}

export const tlaProver: TLAInvariantProver = new TLAInvariantProver();
