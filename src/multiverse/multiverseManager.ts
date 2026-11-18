/**
 * Chronos Multiverse — Deterministic Multiverse Manager & Copy-on-Write Time-Travel Engine
 *
 * Orchestrates the Discrete-Event Simulation (DES) kernel, xoshiro256** PRNG,
 * Hybrid Logical & Vector Clocks, Virtual Network Fabric, Raft Consensus,
 * Sharded 2PC Ledger, OR-Set/PN-Counter CRDT Gossip, TLA+ Invariant Prover,
 * Canonical Merkle State Hashing, and Deterministic Replay Capsules.
 */

import { HybridLogicalClock, VectorClock } from '../core/clocks';
import {
  DEFAULT_NODE_IDS,
  DEFAULT_SHARD_IDS,
  DEFAULT_TICK_MS,
  DESKernel,
  VirtualNetworkFabric,
} from '../core/desKernel';
import { merkleVerifier } from '../core/merkle';
import { DeterministicPRNG } from '../core/prng';
import type {
  BranchColorAccent,
  ChronosCapsule,
  ClusterSnapshot,
  DiscreteEvent,
  FaultAction,
  FaultScheduleItem,
  IMultiverseEngine,
  InvariantId,
  InvariantViolation,
  JsonValue,
  ProtocolFlags,
  ScenarioPreset,
  ShardId,
  ShardState,
  UniverseBranch,
  VirtualPacket,
} from '../core/types';
import {
  CRDT_GOSSIP_INTERVAL_TICKS,
  applyLocalCRDTOperation,
  createInitialCRDTNodes,
  handleCRDTGossipTick,
  handleCRDTPacket,
} from '../protocols/crdtGossip';
import {
  crashRaftNode,
  createInitialRaftNodes,
  handleRaftElectionTimeout,
  handleRaftHeartbeatTick,
  handleRaftPacket,
  pauseRaftNode,
  recoverRaftNode,
  resumeRaftNode,
  scheduleInitialRaftElections,
  submitRaftRead,
  submitRaftWrite,
} from '../protocols/raftEngine';
import {
  TOTAL_INITIAL_SUPPLY,
  createInitialShards,
  detectAndResolveDeadlocks,
  handleTwoPCPacket,
  handleTwoPCTimeout,
  startCrossShardTransfer,
} from '../protocols/shardedLedger2PC';
import { DEFAULT_SAFE_PROTOCOL_FLAGS } from '../scenarios/presets';
import { decodeCapsule, encodeCapsule } from '../storage/capsuleCodec';
import { createInitialInvariantReports, tlaProver } from '../verification/tlaVerifier';

const BRANCH_COLOR_CYCLE: readonly BranchColorAccent[] = [
  'cyan',
  'violet',
  'emerald',
  'amber',
  'rose',
];

export interface MultiverseEngineOptions {
  seed?: string;
  preset?: ScenarioPreset;
  protocolFlags?: Partial<ProtocolFlags>;
  faultSchedule?: FaultScheduleItem[];
  initialTotalSupply?: number;
  snapshotInterval?: number;
  skipIntermediateMerkle?: boolean;
  capsuleId?: string;
  title?: string;
  description?: string;
}

export interface ForkBranchParams {
  sourceBranchId: string;
  forkTick: number;
  newBranchName: string;
  colorAccent?: BranchColorAccent;
  patchedFlags?: Partial<ProtocolFlags>;
  additionalFaults?: FaultScheduleItem[];
  healPartitions?: boolean;
  description?: string;
}

/**
 * Fast, lossless recursive deep clone for JSON-serializable simulation snapshots.
 * Omits transient `merkleTree` if undefined and keeps plain arrays/objects strictly isolated.
 */
export function deepClone<T>(value: T): T {
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (Array.isArray(value)) {
    const arr = value as unknown[];
    const out = new Array<unknown>(arr.length);
    for (let i = 0; i < arr.length; i++) {
      out[i] = deepClone(arr[i]);
    }
    return out as unknown as T;
  }
  const source = value as Record<string, unknown>;
  const copy: Record<string, unknown> = {};
  const keys = Object.keys(source);
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    const prop = source[k];
    if (prop !== undefined) {
      copy[k] = deepClone(prop);
    }
  }
  return copy as unknown as T;
}

export function cloneSnapshot(snapshot: ClusterSnapshot): ClusterSnapshot {
  const copy = deepClone(snapshot);
  if (copy.merkleTree !== undefined) {
    delete copy.merkleTree;
  }

  // Preserve object aliasing between network.packetHistory and network.packetsInFlight
  // so markPacketDelivered / drop mutations update packetHistory entries identically across replays & forks.
  if (copy.network.packetsInFlight.length > 0 && copy.network.packetHistory.length > 0) {
    const byId = new Map<string, VirtualPacket>();
    for (let i = 0; i < copy.network.packetHistory.length; i++) {
      const p = copy.network.packetHistory[i];
      if (p) {
        byId.set(p.id, p);
      }
    }
    for (let i = 0; i < copy.network.packetsInFlight.length; i++) {
      const inFlight = copy.network.packetsInFlight[i];
      if (inFlight) {
        const histRef = byId.get(inFlight.id);
        if (histRef) {
          copy.network.packetsInFlight[i] = histRef;
        }
      }
    }
  }

  return copy;
}

function cloneFaultItemReset(item: FaultScheduleItem): FaultScheduleItem {
  return {
    id: item.id,
    triggerTick: Math.max(0, Math.floor(item.triggerTick)),
    applied: false,
    description: item.description,
    action: deepClone(item.action),
  };
}

function sortFaultScheduleStable(items: readonly FaultScheduleItem[]): FaultScheduleItem[] {
  return items
    .map((item, idx) => ({ item, idx }))
    .sort((a, b) => a.item.triggerTick - b.item.triggerTick || a.idx - b.idx)
    .map((entry) => entry.item);
}

function isPlainObject(value: JsonValue | undefined): value is { [key: string]: JsonValue } {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function describeFaultAction(action: FaultAction): string {
  switch (action.type) {
    case 'PARTITION_ISOLATE':
      return `Isolate ${action.targetNodeId}${action.label ? ` (${action.label})` : ''}`;
    case 'PARTITION_SPLIT':
      return `${action.asymmetric ? 'Asymmetric' : 'Symmetric'} split [${action.groupA.join(',')}] | [${action.groupB.join(',')}]`;
    case 'PARTITION_HEAL':
      return action.targetNodeIds
        ? `Heal partition on [${action.targetNodeIds.join(',')}]`
        : 'Heal all network partitions';
    case 'LINK_DEGRADE':
      return `Degrade link ${action.from} -> ${action.to}`;
    case 'LINK_HEAL':
      return `Heal link ${action.from} -> ${action.to}`;
    case 'NODE_CRASH':
      return `Crash ${action.nodeId}`;
    case 'NODE_RECOVER':
      return `Recover ${action.nodeId}`;
    case 'NODE_PAUSE':
      return `Pause ${action.nodeId} for ${action.durationTicks} ticks`;
    case 'NODE_RESUME':
      return `Resume ${action.nodeId}`;
    case 'CLOCK_SKEW':
      return `Clock skew ${action.nodeId} (${action.skewOffsetMs >= 0 ? '+' : ''}${action.skewOffsetMs}ms)`;
    case 'CLOCK_RESET':
      return `Reset clock on ${action.nodeId}`;
    case 'ENABLE_PROTOCOL_FLAG':
      return `Set ${action.flag} = ${String(action.enabled)}`;
    case 'DROP_INFLIGHT_PACKET':
      return `Drop in-flight packet ${action.packetId ?? action.packetType ?? 'matching'}`;
    case 'INJECT_TRANSFER':
      return `2PC transfer ${action.fromAccount} -> ${action.toAccount} (${action.amount})`;
    case 'CLIENT_RAFT_WRITE':
      return `Raft write ${action.key}`;
    case 'CLIENT_RAFT_READ':
      return `Raft read ${action.key}`;
    case 'CRDT_OP':
      return `CRDT ${action.op} on ${action.nodeId}`;
  }
}

function resolvePhysicalEndpoint(snapshot: ClusterSnapshot, endpointId: string): string {
  if (
    (endpointId === 'Shard-Alpha' || endpointId === 'Shard-Beta' || endpointId === 'Shard-Gamma') &&
    snapshot.shards[endpointId]
  ) {
    return snapshot.shards[endpointId].leaderNodeId;
  }
  return endpointId;
}

function scaleShardsToSupply(
  shards: Record<ShardId, ShardState>,
  targetSupply: number
): number {
  const safeTarget = Math.max(0, Math.round(targetSupply));
  if (safeTarget === TOTAL_INITIAL_SUPPLY) {
    return TOTAL_INITIAL_SUPPLY;
  }
  const accountsList = DEFAULT_SHARD_IDS.flatMap((sid) =>
    Object.values(shards[sid]?.accounts ?? {})
  );
  if (accountsList.length === 0) {
    return 0;
  }
  const currentTotal = accountsList.reduce((acc, a) => acc + a.balance, 0);
  if (currentTotal <= 0) {
    return 0;
  }
  let assigned = 0;
  for (let i = 0; i < accountsList.length; i++) {
    const acct = accountsList[i]!;
    if (i === accountsList.length - 1) {
      acct.balance = Math.max(0, safeTarget - assigned);
    } else {
      const scaled = Math.floor((acct.balance / currentTotal) * safeTarget);
      acct.balance = scaled;
      assigned += scaled;
    }
  }
  return accountsList.reduce((acc, a) => acc + a.balance, 0);
}

function buildFaultScheduleFromOptions(options: MultiverseEngineOptions): FaultScheduleItem[] {
  const baseItems: FaultScheduleItem[] = [];
  const seenIds = new Set<string>();

  const sourceList = options.faultSchedule ?? options.preset?.faultSchedule ?? [];
  for (const item of sourceList) {
    const cloned = cloneFaultItemReset(item);
    seenIds.add(cloned.id);
    baseItems.push(cloned);
  }

  if (options.preset?.initialTransactions) {
    options.preset.initialTransactions.forEach((txSpec, idx) => {
      const id = `preset-tx-${idx + 1}`;
      if (!seenIds.has(id)) {
        seenIds.add(id);
        baseItems.push({
          id,
          triggerTick: Math.max(0, Math.floor(txSpec.triggerTick)),
          applied: false,
          description: `Preset transfer ${txSpec.fromAccount} -> ${txSpec.toAccount} (${txSpec.amount})`,
          action: {
            type: 'INJECT_TRANSFER',
            fromAccount: txSpec.fromAccount,
            toAccount: txSpec.toAccount,
            amount: txSpec.amount,
          },
        });
      }
    });
  }

  if (options.preset?.crdtOperations) {
    options.preset.crdtOperations.forEach((opSpec, idx) => {
      const id = `preset-crdt-${idx + 1}`;
      if (!seenIds.has(id)) {
        seenIds.add(id);
        baseItems.push({
          id,
          triggerTick: Math.max(0, Math.floor(opSpec.triggerTick)),
          applied: false,
          description: `Preset CRDT ${opSpec.op} on ${opSpec.nodeId}`,
          action: {
            type: 'CRDT_OP',
            nodeId: opSpec.nodeId,
            op: opSpec.op,
            ...(opSpec.value !== undefined ? { value: opSpec.value } : {}),
            ...(opSpec.delta !== undefined ? { delta: opSpec.delta } : {}),
          },
        });
      }
    });
  }

  return sortFaultScheduleStable(baseItems);
}

function applyFaultActionToSnapshot(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  action: FaultAction,
  faultId?: string,
  description?: string
): void {
  const tick = snapshot.tick;

  switch (action.type) {
    case 'PARTITION_ISOLATE': {
      VirtualNetworkFabric.isolateNode(snapshot.network, action.targetNodeId);
      break;
    }
    case 'PARTITION_SPLIT': {
      VirtualNetworkFabric.setPartitionSplit(
        snapshot.network,
        action.groupA,
        action.groupB,
        action.asymmetric ?? false
      );
      break;
    }
    case 'PARTITION_HEAL': {
      VirtualNetworkFabric.healAllPartitions(snapshot.network, action.targetNodeIds);
      break;
    }
    case 'LINK_DEGRADE': {
      VirtualNetworkFabric.degradeLink(snapshot.network, action.from, action.to, {
        latencyTicks: action.latencyTicks,
        jitterTicks: action.jitterTicks,
        dropRate: action.dropRate,
        duplicateRate: action.duplicateRate,
        corruptRate: action.corruptRate,
        reorderRate: action.reorderRate,
      });
      break;
    }
    case 'LINK_HEAL': {
      VirtualNetworkFabric.healLink(snapshot.network, action.from, action.to);
      break;
    }
    case 'NODE_CRASH': {
      crashRaftNode(snapshot, action.nodeId);
      const clock = snapshot.clocks[action.nodeId];
      if (clock) {
        clock.frozen = true;
      }
      break;
    }
    case 'NODE_RECOVER': {
      recoverRaftNode(snapshot, kernel, prng, action.nodeId);
      const clock = snapshot.clocks[action.nodeId];
      if (clock) {
        clock.frozen = false;
      }
      break;
    }
    case 'NODE_PAUSE': {
      const duration = Math.max(1, Math.floor(action.durationTicks));
      pauseRaftNode(snapshot, action.nodeId, tick + duration);
      const clock = snapshot.clocks[action.nodeId];
      if (clock) {
        clock.frozen = true;
      }
      break;
    }
    case 'NODE_RESUME': {
      resumeRaftNode(snapshot, kernel, prng, action.nodeId);
      const clock = snapshot.clocks[action.nodeId];
      if (clock) {
        clock.frozen = false;
      }
      break;
    }
    case 'CLOCK_SKEW': {
      const clock = snapshot.clocks[action.nodeId];
      if (clock) {
        const prevSkew = clock.skewOffsetMs;
        clock.skewOffsetMs = action.skewOffsetMs;
        if (action.driftRate !== undefined) {
          clock.driftRate = action.driftRate;
        }
        if (action.skewOffsetMs === 0) {
          clock.driftRate = action.driftRate ?? 1.0;
          clock.localPhysicalMs = snapshot.globalPhysicalMs;
        } else {
          clock.localPhysicalMs += action.skewOffsetMs - prevSkew;
        }
      }
      break;
    }
    case 'CLOCK_RESET': {
      const clock = snapshot.clocks[action.nodeId];
      if (clock) {
        clock.skewOffsetMs = 0;
        clock.driftRate = 1.0;
        clock.localPhysicalMs = snapshot.globalPhysicalMs;
      }
      break;
    }
    case 'ENABLE_PROTOCOL_FLAG': {
      snapshot.protocolFlags[action.flag] = action.enabled;
      break;
    }
    case 'DROP_INFLIGHT_PACKET': {
      const matches = (pkt: VirtualPacket): boolean => {
        if (action.packetId !== undefined && pkt.id !== action.packetId) return false;
        if (action.packetType !== undefined && pkt.type !== action.packetType) return false;
        if (action.from !== undefined && pkt.from !== action.from) return false;
        if (action.to !== undefined && pkt.to !== action.to) return false;
        return true;
      };

      const remaining: VirtualPacket[] = [];
      for (const pkt of snapshot.network.packetsInFlight) {
        if (matches(pkt)) {
          pkt.status = 'dropped';
          snapshot.network.totalPacketsDropped += 1;
          const physFrom = resolvePhysicalEndpoint(snapshot, pkt.from);
          const physTo = resolvePhysicalEndpoint(snapshot, pkt.to);
          const link =
            VirtualNetworkFabric.getLink(snapshot.network, pkt.from, pkt.to) ??
            VirtualNetworkFabric.getLink(snapshot.network, physFrom, physTo);
          if (link) {
            link.droppedCount += 1;
          }
        } else {
          remaining.push(pkt);
        }
      }
      snapshot.network.packetsInFlight = remaining;
      break;
    }
    case 'INJECT_TRANSFER': {
      startCrossShardTransfer(snapshot, kernel, prng, {
        fromAccount: action.fromAccount,
        toAccount: action.toAccount,
        amount: action.amount,
      });
      break;
    }
    case 'CLIENT_RAFT_WRITE': {
      const cmdId = faultId
        ? `cmd-${faultId}`
        : `cmd-manual-${tick}-${snapshot.linearizabilityHistory.length + 1}`;
      submitRaftWrite(snapshot, kernel, prng, {
        id: cmdId,
        kind: 'SET_KV',
        key: action.key,
        value: action.value,
        ...(action.clientId !== undefined ? { clientId: action.clientId } : {}),
      });
      break;
    }
    case 'CLIENT_RAFT_READ': {
      submitRaftRead(
        snapshot,
        kernel,
        prng,
        action.key,
        action.targetNodeId,
        action.clientId
      );
      break;
    }
    case 'CRDT_OP': {
      applyLocalCRDTOperation(snapshot, {
        nodeId: action.nodeId,
        op: action.op,
        value: action.value,
        delta: action.delta,
      });
      break;
    }
  }

  const targetNodeId =
    'targetNodeId' in action && typeof action.targetNodeId === 'string'
      ? action.targetNodeId
      : 'nodeId' in action && typeof action.nodeId === 'string'
        ? action.nodeId
        : 'from' in action && typeof action.from === 'string'
          ? action.from
          : snapshot.network.nodeIds[0] ?? 'node-1';

  const clock = snapshot.clocks[targetNodeId];
  const logSeq = kernel.allocateEventSeq(snapshot);
  const logEvent: DiscreteEvent = {
    id: `ev-${logSeq}`,
    seq: logSeq,
    scheduledTick: tick,
    executedTick: tick,
    kind: 'FAULT_INJECT',
    targetNodeId,
    ...(faultId !== undefined ? { faultId } : {}),
    hlc: clock
      ? HybridLogicalClock.clone(clock.hlc)
      : HybridLogicalClock.create(targetNodeId, snapshot.globalPhysicalMs),
    vectorClock: clock ? VectorClock.clone(clock.vectorClock) : { [targetNodeId]: 0 },
    description: description ?? describeFaultAction(action),
  };
  snapshot.eventLog.push(logEvent);
}

function finalizeTickEvaluation(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  skipMerkle: boolean = false
): InvariantViolation[] {
  kernel.syncPendingToSnapshot(snapshot);
  snapshot.prng = prng.snapshot();

  const { newViolations } = tlaProver.evaluateAll(snapshot);
  if (newViolations.length > 0) {
    const preViolationRoot = merkleVerifier.computeSnapshotRoot(snapshot);
    for (let i = 0; i < newViolations.length; i++) {
      const v = newViolations[i];
      if (v) {
        v.merkleRoot = preViolationRoot;
      }
    }
    snapshot.violations.push(...newViolations);
    snapshot.merkleRoot = merkleVerifier.computeSnapshotRoot(snapshot);
  } else if (!skipMerkle) {
    snapshot.merkleRoot = merkleVerifier.computeSnapshotRoot(snapshot);
  }

  return newViolations;
}

function dispatchDiscreteEvent(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  event: DiscreteEvent
): void {
  const tick = snapshot.tick;

  switch (event.kind) {
    case 'PACKET_DELIVER': {
      if (!event.packetId) {
        return;
      }
      const pkt =
        snapshot.network.packetsInFlight.find((p) => p.id === event.packetId) ??
        snapshot.network.packetHistory.find((p) => p.id === event.packetId);

      if (!pkt || pkt.status === 'dropped' || pkt.status === 'delivered') {
        return;
      }

      const physTo = resolvePhysicalEndpoint(snapshot, pkt.to);
      const pauseTarget = snapshot.network.pausedNodes[pkt.to] ?? snapshot.network.pausedNodes[physTo];
      const toPaused =
        pauseTarget !== undefined &&
        (pauseTarget.pausedUntilTick === null || tick < pauseTarget.pausedUntilTick);
      if (snapshot.network.crashedNodes[pkt.to] || snapshot.network.crashedNodes[physTo] || toPaused) {
        const idx = snapshot.network.packetsInFlight.findIndex((p) => p.id === pkt.id);
        if (idx !== -1) {
          snapshot.network.packetsInFlight.splice(idx, 1);
        }
        pkt.status = 'dropped';
        snapshot.network.totalPacketsDropped += 1;
        return;
      }

      const delivered = kernel.markPacketDelivered(snapshot, pkt.id, tick);
      if (!delivered) {
        return;
      }

      if (delivered.protocol === 'raft') {
        handleRaftPacket(snapshot, kernel, prng, delivered);
      } else if (delivered.protocol === '2pc') {
        handleTwoPCPacket(snapshot, kernel, prng, delivered);
      } else if (delivered.protocol === 'crdt' || delivered.protocol === 'gossip') {
        handleCRDTPacket(snapshot, kernel, prng, delivered);
      }
      return;
    }

    case 'RAFT_ELECTION_TIMEOUT': {
      handleRaftElectionTimeout(snapshot, kernel, prng, event.targetNodeId);
      return;
    }

    case 'RAFT_HEARTBEAT_TICK': {
      handleRaftHeartbeatTick(snapshot, kernel, prng, event.targetNodeId);
      return;
    }

    case 'TWOPC_TX_TIMEOUT': {
      if (isPlainObject(event.data) && typeof event.data['txId'] === 'string') {
        handleTwoPCTimeout(snapshot, kernel, prng, event.data['txId']);
      }
      return;
    }

    case 'CRDT_GOSSIP_TICK': {
      handleCRDTGossipTick(snapshot, kernel, prng, event.targetNodeId);
      return;
    }

    case 'NODE_RECOVER': {
      recoverRaftNode(snapshot, kernel, prng, event.targetNodeId);
      return;
    }

    case 'TWOPC_TX_START': {
      if (
        isPlainObject(event.data) &&
        typeof event.data['fromAccount'] === 'string' &&
        typeof event.data['toAccount'] === 'string' &&
        typeof event.data['amount'] === 'number'
      ) {
        startCrossShardTransfer(snapshot, kernel, prng, {
          fromAccount: event.data['fromAccount'],
          toAccount: event.data['toAccount'],
          amount: event.data['amount'],
        });
      }
      return;
    }

    case 'CLIENT_COMMAND': {
      if (isPlainObject(event.data) && typeof event.data['key'] === 'string') {
        submitRaftWrite(
          snapshot,
          kernel,
          prng,
          {
            id: `cmd-ev-${event.seq}`,
            kind: 'SET_KV',
            key: event.data['key'],
            value: event.data['value'] ?? null,
          },
          event.targetNodeId
        );
      }
      return;
    }

    case 'FAULT_INJECT':
    case 'CLOCK_TICK':
    default:
      return;
  }
}

/**
 * Advances `snapshot` deterministically by exactly one discrete simulation tick.
 */
function advanceSnapshotOneTick(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  skipMerkle: boolean = false
): InvariantViolation[] {
  const tick = snapshot.tick + 1;
  snapshot.tick = tick;
  snapshot.globalPhysicalMs += DEFAULT_TICK_MS;

  // 1. Check pause expirations and update physical/HLC clocks for active nodes.
  const orderedNodeIds = [...snapshot.network.nodeIds];
  for (let i = 0; i < orderedNodeIds.length; i++) {
    const nodeId = orderedNodeIds[i]!;
    const pause = snapshot.network.pausedNodes[nodeId];
    if (pause && pause.pausedUntilTick !== null && tick >= pause.pausedUntilTick) {
      resumeRaftNode(snapshot, kernel, prng, nodeId);
    }

    const clock = snapshot.clocks[nodeId];
    if (!clock) continue;

    const crashed = Boolean(snapshot.network.crashedNodes[nodeId]);
    const pausedNow = Boolean(snapshot.network.pausedNodes[nodeId]);
    if (crashed || pausedNow) {
      clock.frozen = true;
    } else {
      clock.frozen = false;
      clock.localPhysicalMs += DEFAULT_TICK_MS * clock.driftRate;
      clock.hlc = HybridLogicalClock.tickLocal(clock.hlc, clock.localPhysicalMs);
    }
  }

  // 2. Apply due scheduled faults in deterministic order.
  for (let i = 0; i < snapshot.faultSchedule.length; i++) {
    const item = snapshot.faultSchedule[i]!;
    if (!item.applied && item.triggerTick <= tick) {
      item.applied = true;
      item.appliedTick = tick;
      applyFaultActionToSnapshot(snapshot, kernel, prng, item.action, item.id, item.description);
    }
  }

  // 3. Pop all DES events scheduled at or before `tick` and dispatch them.
  const dueEvents = kernel.popEventsAtOrBefore(tick, snapshot);
  for (let i = 0; i < dueEvents.length; i++) {
    const ev = dueEvents[i]!;
    ev.executedTick = tick;
    dispatchDiscreteEvent(snapshot, kernel, prng, ev);
    snapshot.eventLog.push(ev);
  }

  // 4. Run distributed Wait-For Graph deadlock detection & victim resolution.
  detectAndResolveDeadlocks(snapshot, kernel, prng);

  // 5. Evaluate formal TLA+ invariants & compute canonical Merkle root.
  return finalizeTickEvaluation(snapshot, kernel, prng, skipMerkle);
}

/**
 * Deterministic Multiverse Simulation Engine with Copy-on-Write Time-Travel,
 * Causal Branching, and Capsule Import/Export.
 */
export class MultiverseEngine implements IMultiverseEngine {
  private initialSeed: string;
  private snapshotInterval: number;
  private skipIntermediateMerkle: boolean;
  private presetId?: string;
  private capsuleTitle: string;
  private capsuleDescription: string;
  private expectedViolations?: InvariantId[];

  private branches: Map<string, UniverseBranch>;
  private branchOrder: string[];
  private branchInitialFlags: Map<string, ProtocolFlags>;
  private activeBranchId: string;
  private activeTick: number;
  private divergedFromHistory: boolean;

  private workingSnapshot: ClusterSnapshot;
  private kernel: DESKernel;
  private prng: DeterministicPRNG;

  constructor(options: MultiverseEngineOptions = {}) {
    this.initialSeed = options.seed ?? options.preset?.recommendedSeed ?? 'chronos-prime-01';
    this.snapshotInterval = Math.max(1, Math.floor(options.snapshotInterval ?? 1));
    this.skipIntermediateMerkle = Boolean(options.skipIntermediateMerkle);
    this.presetId = options.preset?.id;
    this.capsuleTitle = options.title ?? options.preset?.name ?? 'Chronos Multiverse Session';
    this.capsuleDescription =
      options.description ??
      options.preset?.description ??
      'Deterministic distributed systems multiverse trace';
    this.expectedViolations = options.preset?.expectedInvariantsTested;

    this.branches = new Map<string, UniverseBranch>();
    this.branchOrder = [];
    this.branchInitialFlags = new Map<string, ProtocolFlags>();
    this.activeBranchId = 'branch-u0';
    this.activeTick = 0;
    this.divergedFromHistory = false;

    const init = this.buildInitialUniverse(options);
    this.workingSnapshot = init.snapshot;
    this.kernel = init.kernel;
    this.prng = init.prng;
  }

  static fromPreset(
    preset: ScenarioPreset,
    seedOverride?: string,
    options?: { snapshotInterval?: number }
  ): MultiverseEngine {
    return new MultiverseEngine({
      preset,
      seed: seedOverride ?? preset.recommendedSeed,
      snapshotInterval: options?.snapshotInterval,
    });
  }

  private buildInitialUniverse(options: MultiverseEngineOptions): {
    snapshot: ClusterSnapshot;
    kernel: DESKernel;
    prng: DeterministicPRNG;
  } {
    const seed = options.seed ?? options.preset?.recommendedSeed ?? 'chronos-prime-01';
    this.initialSeed = seed;
    const prng = new DeterministicPRNG(seed);
    const nodeIds = [...DEFAULT_NODE_IDS];

    const protocolFlags: ProtocolFlags = {
      ...DEFAULT_SAFE_PROTOCOL_FLAGS,
      ...(options.preset?.protocolFlags ?? {}),
      ...(options.protocolFlags ?? {}),
    };

    const clocks: ClusterSnapshot['clocks'] = {};
    for (const nodeId of nodeIds) {
      clocks[nodeId] = {
        nodeId,
        driftRate: 1.0,
        skewOffsetMs: 0,
        localPhysicalMs: 0,
        hlc: HybridLogicalClock.create(nodeId, 0),
        vectorClock: VectorClock.create(nodeIds),
        frozen: false,
      };
    }

    const network = VirtualNetworkFabric.createInitialTopology(nodeIds, 2);
    const raftNodes = createInitialRaftNodes(nodeIds, prng, 0);
    const shards = createInitialShards(nodeIds);
    const targetSupply = options.initialTotalSupply ?? TOTAL_INITIAL_SUPPLY;
    const actualInitialSupply = scaleShardsToSupply(shards, targetSupply);
    const crdtNodes = createInitialCRDTNodes(nodeIds);
    const faultSchedule = buildFaultScheduleFromOptions(options);

    const branchId = 'branch-u0';
    const snapshot: ClusterSnapshot = {
      snapshotVersion: 1,
      branchId,
      tick: 0,
      globalPhysicalMs: 0,
      initialTotalBalance: actualInitialSupply,
      prng: prng.snapshot(),
      protocolFlags,
      clocks,
      network,
      raftNodes,
      shards,
      transactions: {},
      waitForGraph: [],
      crdtNodes,
      pendingEvents: [],
      eventLog: [],
      faultSchedule,
      linearizabilityHistory: [],
      invariantReports: createInitialInvariantReports(0),
      violations: [],
      merkleRoot: '',
    };

    const kernel = new DESKernel([], 1);
    scheduleInitialRaftElections(snapshot, kernel);

    for (let i = 0; i < nodeIds.length; i++) {
      const nodeId = nodeIds[i]!;
      kernel.scheduleEvent(snapshot, {
        scheduledTick: CRDT_GOSSIP_INTERVAL_TICKS + i,
        kind: 'CRDT_GOSSIP_TICK',
        targetNodeId: nodeId,
        description: `Initial CRDT anti-entropy gossip tick on ${nodeId}`,
      });
    }

    finalizeTickEvaluation(snapshot, kernel, prng);

    const storedTick0 = cloneSnapshot(snapshot);
    const primeBranch: UniverseBranch = {
      id: branchId,
      name: 'Universe Prime (U-0)',
      ...(options.preset ? { description: options.preset.subtitle } : {}),
      parentBranchId: null,
      forkTick: 0,
      headTick: 0,
      createdAtTick: 0,
      colorAccent: 'cyan',
      headMerkleRoot: snapshot.merkleRoot,
      hasViolations: snapshot.violations.length > 0,
      snapshotsByTick: { 0: storedTick0 },
      recordedTicks: [0],
    };

    this.branches.clear();
    this.branchOrder = [branchId];
    this.branches.set(branchId, primeBranch);
    this.branchInitialFlags.clear();
    this.branchInitialFlags.set(branchId, { ...protocolFlags });
    this.activeBranchId = branchId;
    this.activeTick = 0;
    this.divergedFromHistory = false;

    return { snapshot, kernel, prng };
  }

  private storeSnapshotForBranch(branch: UniverseBranch, snap: ClusterSnapshot): void {
    const tick = snap.tick;
    branch.snapshotsByTick[tick] = cloneSnapshot(snap);
    if (!branch.recordedTicks.includes(tick)) {
      branch.recordedTicks.push(tick);
      branch.recordedTicks.sort((a, b) => a - b);
    }
  }

  private truncateBranchAfterTick(branch: UniverseBranch, maxKeepTick: number): void {
    const keptTicks: number[] = [];
    for (const t of branch.recordedTicks) {
      if (t <= maxKeepTick) {
        keptTicks.push(t);
      } else {
        delete branch.snapshotsByTick[t];
      }
    }
    branch.recordedTicks = keptTicks;
    branch.headTick = maxKeepTick;
    this.storeSnapshotForBranch(branch, this.workingSnapshot);
    branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
    branch.hasViolations = this.workingSnapshot.violations.length > 0;
  }

  getActiveBranchId(): string {
    return this.activeBranchId;
  }

  getBranch(branchId: string): UniverseBranch | undefined {
    return this.branches.get(branchId);
  }

  listBranches(): UniverseBranch[] {
    return this.branchOrder
      .map((id) => this.branches.get(id))
      .filter((b): b is UniverseBranch => b !== undefined);
  }

  getCurrentSnapshot(): ClusterSnapshot {
    return this.workingSnapshot;
  }

  getSnapshotAtTick(branchId: string, tick: number): ClusterSnapshot | undefined {
    const branch = this.branches.get(branchId);
    if (!branch) {
      return undefined;
    }

    const safeTick = Math.max(0, Math.floor(tick));
    if (safeTick > branch.headTick) {
      return undefined;
    }

    if (branchId === this.activeBranchId && safeTick === this.activeTick && this.divergedFromHistory) {
      return cloneSnapshot(this.workingSnapshot);
    }

    const exact = branch.snapshotsByTick[safeTick];
    if (exact !== undefined) {
      return cloneSnapshot(exact);
    }

    // Find nearest prior stored snapshot and replay deterministically up to `safeTick`.
    let anchorTick: number | undefined;
    for (let i = branch.recordedTicks.length - 1; i >= 0; i--) {
      const candidate = branch.recordedTicks[i]!;
      if (candidate <= safeTick) {
        anchorTick = candidate;
        break;
      }
    }

    if (anchorTick === undefined) {
      return undefined;
    }

    const anchorSnap = branch.snapshotsByTick[anchorTick];
    if (!anchorSnap) {
      return undefined;
    }

    const replaySnap = cloneSnapshot(anchorSnap);
    const replayKernel = DESKernel.fromSnapshot(replaySnap);
    const replayPrng = DeterministicPRNG.fromState(replaySnap.prng);

    while (replaySnap.tick < safeTick) {
      const nextReplayTick = replaySnap.tick + 1;
      const skipIntermediate = nextReplayTick < safeTick;
      advanceSnapshotOneTick(replaySnap, replayKernel, replayPrng, skipIntermediate);
    }

    return replaySnap;
  }

  ensureCurrentMerkleRoot(): string {
    this.workingSnapshot.merkleRoot = merkleVerifier.computeSnapshotRoot(this.workingSnapshot);
    const branch = this.branches.get(this.activeBranchId);
    if (branch && this.activeTick === branch.headTick) {
      branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
    }
    return this.workingSnapshot.merkleRoot;
  }

  resetWithPreset(preset: ScenarioPreset, seedOverride?: string): ClusterSnapshot {
    this.presetId = preset.id;
    this.capsuleTitle = preset.name;
    this.capsuleDescription = preset.description;
    this.expectedViolations = preset.expectedInvariantsTested;

    const init = this.buildInitialUniverse({
      preset,
      seed: seedOverride ?? preset.recommendedSeed,
      snapshotInterval: this.snapshotInterval,
    });

    this.workingSnapshot = init.snapshot;
    this.kernel = init.kernel;
    this.prng = init.prng;
    return this.workingSnapshot;
  }

  setProtocolFlags(flags: Partial<ProtocolFlags>): ClusterSnapshot {
    const branch = this.branches.get(this.activeBranchId);
    if (!branch) {
      return this.workingSnapshot;
    }

    this.workingSnapshot.protocolFlags = {
      ...this.workingSnapshot.protocolFlags,
      ...flags,
    };

    if (this.activeTick < branch.headTick) {
      // Keep future history intact until stepping/mutating diverges, so UI users can
      // preview a flag toggle and fork a clean parallel branch without erasing parent future.
      this.divergedFromHistory = true;
      finalizeTickEvaluation(this.workingSnapshot, this.kernel, this.prng);
      return this.workingSnapshot;
    }

    finalizeTickEvaluation(this.workingSnapshot, this.kernel, this.prng);
    this.storeSnapshotForBranch(branch, this.workingSnapshot);
    branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
    branch.hasViolations = branch.hasViolations || this.workingSnapshot.violations.length > 0;
    if (this.workingSnapshot.tick === 0) {
      this.branchInitialFlags.set(branch.id, { ...this.workingSnapshot.protocolFlags });
    }
    return this.workingSnapshot;
  }

  stepTick(count = 1): ClusterSnapshot {
    const steps = Math.max(0, Math.floor(count));
    if (steps === 0) {
      return this.workingSnapshot;
    }

    const branch = this.branches.get(this.activeBranchId);
    if (!branch) {
      return this.workingSnapshot;
    }

    // If user modified flags while scrubbed to a past tick, diverge cleanly before advancing.
    if (this.activeTick < branch.headTick && this.divergedFromHistory) {
      this.truncateBranchAfterTick(branch, this.activeTick);
      this.divergedFromHistory = false;
    }

    for (let s = 0; s < steps; s++) {
      const nextTick = this.workingSnapshot.tick + 1;

      if (!this.divergedFromHistory && nextTick <= branch.headTick) {
        const storedNext = this.getSnapshotAtTick(branch.id, nextTick);
        if (storedNext) {
          this.workingSnapshot = storedNext;
          this.kernel = DESKernel.fromSnapshot(this.workingSnapshot);
          this.prng = DeterministicPRNG.fromState(this.workingSnapshot.prng);
          this.activeTick = nextTick;
          continue;
        }
      }

      const shouldStore =
        this.snapshotInterval === 1 ||
        nextTick % this.snapshotInterval === 0 ||
        (!this.skipIntermediateMerkle && s === steps - 1);
      const skipMerkle = this.skipIntermediateMerkle && nextTick % this.snapshotInterval !== 0;

      const newViolations = advanceSnapshotOneTick(
        this.workingSnapshot,
        this.kernel,
        this.prng,
        skipMerkle
      );
      this.activeTick = this.workingSnapshot.tick;
      branch.headTick = this.workingSnapshot.tick;
      branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
      if (this.workingSnapshot.violations.length > 0) {
        branch.hasViolations = true;
      }

      if (shouldStore || newViolations.length > 0) {
        if (skipMerkle && newViolations.length === 0) {
          this.workingSnapshot.merkleRoot = merkleVerifier.computeSnapshotRoot(this.workingSnapshot);
          branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
        }
        this.storeSnapshotForBranch(branch, this.workingSnapshot);
      }
    }

    return this.workingSnapshot;
  }

  stepUntilViolation(maxTicks: number): {
    snapshot: ClusterSnapshot;
    violation: InvariantViolation | null;
  } {
    const limit = Math.max(0, Math.floor(maxTicks));
    const priorCount = this.workingSnapshot.violations.length;

    for (let i = 0; i < limit; i++) {
      const prevCount = this.workingSnapshot.violations.length;
      this.stepTick(1);
      if (this.workingSnapshot.violations.length > prevCount) {
        const latest =
          this.workingSnapshot.violations[this.workingSnapshot.violations.length - 1] ?? null;
        return {
          snapshot: this.workingSnapshot,
          violation: latest,
        };
      }
    }

    const fallback =
      this.workingSnapshot.violations.length > priorCount
        ? this.workingSnapshot.violations[this.workingSnapshot.violations.length - 1] ?? null
        : this.workingSnapshot.violations[0] ?? null;

    return {
      snapshot: this.workingSnapshot,
      violation: fallback,
    };
  }

  timeTravelToTick(branchId: string, tick: number): ClusterSnapshot {
    const branch = this.branches.get(branchId);
    if (!branch) {
      throw new Error(`Unknown branch "${branchId}"`);
    }

    const clampedTick = Math.max(branch.forkTick, Math.min(branch.headTick, Math.floor(tick)));
    const prevDiverged = this.divergedFromHistory;
    this.divergedFromHistory = false;
    const targetSnap = this.getSnapshotAtTick(branchId, clampedTick);
    if (!targetSnap) {
      this.divergedFromHistory = prevDiverged;
      throw new Error(`Snapshot unavailable for branch "${branchId}" at tick ${clampedTick}`);
    }

    this.activeBranchId = branchId;
    this.activeTick = clampedTick;
    this.workingSnapshot = targetSnap;
    this.kernel = DESKernel.fromSnapshot(this.workingSnapshot);
    this.prng = DeterministicPRNG.fromState(this.workingSnapshot.prng);

    return this.workingSnapshot;
  }

  selectBranch(branchId: string, targetTick?: number): ClusterSnapshot {
    const branch = this.branches.get(branchId);
    if (!branch) {
      throw new Error(`Unknown branch "${branchId}"`);
    }
    const tick = targetTick !== undefined ? targetTick : branch.headTick;
    return this.timeTravelToTick(branchId, tick);
  }

  forkBranch(params: ForkBranchParams): UniverseBranch {
    const sourceBranch = this.branches.get(params.sourceBranchId);
    if (!sourceBranch) {
      throw new Error(`Cannot fork from unknown branch "${params.sourceBranchId}"`);
    }

    const clampedTick = Math.max(
      sourceBranch.forkTick,
      Math.min(sourceBranch.headTick, Math.floor(params.forkTick))
    );

    const baseSnap = this.getSnapshotAtTick(params.sourceBranchId, clampedTick);
    if (!baseSnap) {
      throw new Error(
        `Cannot fork branch "${params.sourceBranchId}" at tick ${clampedTick}: snapshot not found`
      );
    }

    let nextIdx = this.branchOrder.length;
    let newBranchId = `branch-u${nextIdx}`;
    while (this.branches.has(newBranchId)) {
      nextIdx += 1;
      newBranchId = `branch-u${nextIdx}`;
    }

    const forkedSnapshot = cloneSnapshot(baseSnap);
    forkedSnapshot.branchId = newBranchId;

    if (params.patchedFlags) {
      forkedSnapshot.protocolFlags = {
        ...forkedSnapshot.protocolFlags,
        ...params.patchedFlags,
      };
    }

    const kernel = DESKernel.fromSnapshot(forkedSnapshot);
    const prng = DeterministicPRNG.fromState(forkedSnapshot.prng);

    if (params.healPartitions) {
      VirtualNetworkFabric.healAllPartitions(forkedSnapshot.network);
    }

    if (params.additionalFaults && params.additionalFaults.length > 0) {
      for (const rawFault of params.additionalFaults) {
        const fault = cloneFaultItemReset(rawFault);
        if (fault.triggerTick <= clampedTick) {
          fault.triggerTick = clampedTick;
          fault.applied = true;
          fault.appliedTick = clampedTick;
          forkedSnapshot.faultSchedule.push(fault);
          applyFaultActionToSnapshot(
            forkedSnapshot,
            kernel,
            prng,
            fault.action,
            fault.id,
            fault.description
          );
        } else {
          forkedSnapshot.faultSchedule.push(fault);
        }
      }
      forkedSnapshot.faultSchedule = sortFaultScheduleStable(forkedSnapshot.faultSchedule);
    }

    finalizeTickEvaluation(forkedSnapshot, kernel, prng);

    const accent: BranchColorAccent =
      params.colorAccent ??
      (params.patchedFlags && forkedSnapshot.violations.length === 0
        ? 'emerald'
        : BRANCH_COLOR_CYCLE[this.branchOrder.length % BRANCH_COLOR_CYCLE.length] ?? 'violet');

    const childBranch: UniverseBranch = {
      id: newBranchId,
      name: params.newBranchName,
      ...(params.description !== undefined ? { description: params.description } : {}),
      parentBranchId: params.sourceBranchId,
      forkTick: clampedTick,
      headTick: clampedTick,
      createdAtTick: clampedTick,
      colorAccent: accent,
      headMerkleRoot: forkedSnapshot.merkleRoot,
      hasViolations: forkedSnapshot.violations.length > 0,
      snapshotsByTick: { [clampedTick]: cloneSnapshot(forkedSnapshot) },
      recordedTicks: [clampedTick],
    };

    this.branches.set(newBranchId, childBranch);
    this.branchOrder.push(newBranchId);
    this.branchInitialFlags.set(newBranchId, { ...forkedSnapshot.protocolFlags });

    this.activeBranchId = newBranchId;
    this.activeTick = clampedTick;
    this.divergedFromHistory = false;
    this.workingSnapshot = forkedSnapshot;
    this.kernel = kernel;
    this.prng = prng;

    return childBranch;
  }

  injectFault(action: FaultAction, description?: string): ClusterSnapshot {
    const branch = this.branches.get(this.activeBranchId);
    if (!branch) {
      return this.workingSnapshot;
    }

    if (this.activeTick < branch.headTick) {
      this.truncateBranchAfterTick(branch, this.activeTick);
      this.divergedFromHistory = false;
    }

    const tick = this.workingSnapshot.tick;
    const desc = description ?? describeFaultAction(action);
    const faultItem: FaultScheduleItem = {
      id: `live-fault-${tick}-${this.workingSnapshot.faultSchedule.length + 1}`,
      triggerTick: tick,
      applied: true,
      appliedTick: tick,
      description: desc,
      action: deepClone(action),
    };

    this.workingSnapshot.faultSchedule.push(faultItem);
    applyFaultActionToSnapshot(
      this.workingSnapshot,
      this.kernel,
      this.prng,
      faultItem.action,
      faultItem.id,
      desc
    );

    finalizeTickEvaluation(this.workingSnapshot, this.kernel, this.prng);
    this.storeSnapshotForBranch(branch, this.workingSnapshot);
    branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
    branch.hasViolations = branch.hasViolations || this.workingSnapshot.violations.length > 0;

    return this.workingSnapshot;
  }

  scheduleFault(item: FaultScheduleItem): void {
    const branch = this.branches.get(this.activeBranchId);
    if (!branch) {
      return;
    }

    if (this.activeTick < branch.headTick) {
      this.truncateBranchAfterTick(branch, this.activeTick);
      this.divergedFromHistory = false;
    }

    const cloned = cloneFaultItemReset(item);
    if (cloned.triggerTick <= this.workingSnapshot.tick) {
      cloned.triggerTick = this.workingSnapshot.tick;
      cloned.applied = true;
      cloned.appliedTick = this.workingSnapshot.tick;
      this.workingSnapshot.faultSchedule.push(cloned);
      applyFaultActionToSnapshot(
        this.workingSnapshot,
        this.kernel,
        this.prng,
        cloned.action,
        cloned.id,
        cloned.description
      );
      finalizeTickEvaluation(this.workingSnapshot, this.kernel, this.prng);
    } else {
      this.workingSnapshot.faultSchedule.push(cloned);
      this.workingSnapshot.faultSchedule = sortFaultScheduleStable(
        this.workingSnapshot.faultSchedule
      );
      finalizeTickEvaluation(this.workingSnapshot, this.kernel, this.prng);
    }

    this.storeSnapshotForBranch(branch, this.workingSnapshot);
    branch.headMerkleRoot = this.workingSnapshot.merkleRoot;
    branch.hasViolations = branch.hasViolations || this.workingSnapshot.violations.length > 0;
  }

  exportCapsule(title?: string, description?: string): ChronosCapsule {
    const branch = this.branches.get(this.activeBranchId);
    const headSnap =
      branch?.snapshotsByTick[branch.headTick] ?? this.workingSnapshot;
    const targetTicks = branch ? branch.headTick : headSnap.tick;

    const baseSnapAtZero = branch?.snapshotsByTick[0];
    const exportFlags =
      baseSnapAtZero !== undefined
        ? { ...baseSnapAtZero.protocolFlags }
        : this.branchInitialFlags.get(this.activeBranchId) ?? { ...headSnap.protocolFlags };

    const resetSchedule = headSnap.faultSchedule.map((item) => cloneFaultItemReset(item));

    const expectedViolations = Array.from(
      new Set<InvariantId>(headSnap.violations.map((v) => v.invariantId))
    );

    const capsuleWithoutCrc: Omit<ChronosCapsule, 'crc32'> = {
      schemaVersion: '1.0.0',
      capsuleId: `capsule-${this.presetId ?? 'custom'}-${this.initialSeed}-t${targetTicks}`,
      title: title ?? this.capsuleTitle,
      description: description ?? this.capsuleDescription,
      createdAtIso: new Date().toISOString(),
      seed: this.initialSeed,
      targetTicks,
      protocolFlags: exportFlags,
      faultSchedule: resetSchedule,
      ...(headSnap.initialTotalBalance !== TOTAL_INITIAL_SUPPLY
        ? { initialBalancePerAccount: headSnap.initialTotalBalance / 6 }
        : {}),
      ...(this.presetId !== undefined ? { presetId: this.presetId } : {}),
      ...(expectedViolations.length > 0
        ? { expectedViolations }
        : this.expectedViolations !== undefined
          ? { expectedViolations: this.expectedViolations }
          : {}),
      expectedFinalMerkleRoot: headSnap.merkleRoot,
    };

    const json = encodeCapsule(capsuleWithoutCrc);
    const decoded = decodeCapsule(json);
    if (!decoded.valid || !decoded.capsule) {
      throw new Error(`Failed to encode valid capsule: ${decoded.error ?? 'unknown error'}`);
    }
    return decoded.capsule;
  }

  importCapsule(capsule: ChronosCapsule): ClusterSnapshot {
    const verification = decodeCapsule(JSON.stringify(capsule));
    if (!verification.valid || !verification.capsule) {
      throw new Error(`Invalid ChronosCapsule: ${verification.error ?? 'verification failed'}`);
    }

    const verified = verification.capsule;
    this.presetId = verified.presetId;
    this.capsuleTitle = verified.title;
    this.capsuleDescription = verified.description;
    this.expectedViolations = verified.expectedViolations;

    const initialTotalSupply =
      verified.initialBalancePerAccount !== undefined
        ? verified.initialBalancePerAccount * 6
        : TOTAL_INITIAL_SUPPLY;

    const init = this.buildInitialUniverse({
      seed: verified.seed,
      protocolFlags: verified.protocolFlags,
      faultSchedule: verified.faultSchedule,
      initialTotalSupply,
      snapshotInterval: this.snapshotInterval,
      title: verified.title,
      description: verified.description,
    });

    this.workingSnapshot = init.snapshot;
    this.kernel = init.kernel;
    this.prng = init.prng;

    if (verified.targetTicks > 0) {
      this.stepTick(verified.targetTicks);
    }

    return this.workingSnapshot;
  }
}
