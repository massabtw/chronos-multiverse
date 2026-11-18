/**
 * Chronos Multiverse — Conflict-Free Replicated Data Types (OR-Set & PN-Counter)
 *
 * Implements state-based CRDTs over pure join-semilattice merges:
 *   - Observed-Remove Set (OR-Set) with causal dot tags (Add-Wins semantics)
 *   - Positive-Negative Counter (PN-Counter) with per-node monotonic vectors
 *   - Anti-entropy push-pull gossip over the DES virtual network fabric
 */

import type { DESKernel } from '../core/desKernel';
import type { DeterministicPRNG } from '../core/prng';
import type {
  CRDTNodeState,
  ClusterSnapshot,
  ORSetElement,
  ORSetState,
  ORSetTag,
  PNCounterState,
  VirtualPacket,
} from '../core/types';

export const CRDT_GOSSIP_INTERVAL_TICKS = 5;

function compareStrings(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function isNodePaused(snapshot: ClusterSnapshot, nodeId: string): boolean {
  const pause = snapshot.network.pausedNodes[nodeId];
  if (!pause) return false;
  if (pause.pausedUntilTick === null) return true;
  return snapshot.tick < pause.pausedUntilTick;
}

function cloneTags(tags: readonly ORSetTag[]): ORSetTag[] {
  return tags.map((t) => ({ tag: t.tag, nodeId: t.nodeId, dot: t.dot }));
}

function deduplicateAndSortTags(tags: readonly ORSetTag[]): ORSetTag[] {
  const byTag = new Map<string, ORSetTag>();
  for (const t of tags) {
    if (!byTag.has(t.tag)) {
      byTag.set(t.tag, { tag: t.tag, nodeId: t.nodeId, dot: t.dot });
    }
  }
  return Array.from(byTag.values()).sort((a, b) => compareStrings(a.tag, b.tag));
}

function cloneORSetState(state: ORSetState): ORSetState {
  const elements: Record<string, ORSetElement> = {};
  for (const key of Object.keys(state.elements).sort(compareStrings)) {
    const el = state.elements[key];
    if (!el) continue;
    elements[key] = {
      value: el.value,
      addTags: deduplicateAndSortTags(el.addTags),
      tombstones: deduplicateAndSortTags(el.tombstones),
    };
  }
  const dotClock: Record<string, number> = {};
  for (const nodeId of Object.keys(state.dotClock).sort(compareStrings)) {
    dotClock[nodeId] = state.dotClock[nodeId] ?? 0;
  }
  return { elements, dotClock };
}

function clonePNCounterState(state: PNCounterState): PNCounterState {
  const p: Record<string, number> = {};
  for (const nodeId of Object.keys(state.p).sort(compareStrings)) {
    p[nodeId] = state.p[nodeId] ?? 0;
  }
  const n: Record<string, number> = {};
  for (const nodeId of Object.keys(state.n).sort(compareStrings)) {
    n[nodeId] = state.n[nodeId] ?? 0;
  }
  return { p, n };
}

function orSetEqual(a: ORSetState, b: ORSetState): boolean {
  const aKeys = Object.keys(a.elements).sort(compareStrings);
  const bKeys = Object.keys(b.elements).sort(compareStrings);
  if (aKeys.length !== bKeys.length) return false;
  for (let i = 0; i < aKeys.length; i++) {
    const key = aKeys[i];
    if (key !== bKeys[i]) return false;
    const elA = a.elements[key];
    const elB = b.elements[key];
    if (!elA || !elB) return false;
    if (elA.addTags.length !== elB.addTags.length) return false;
    if (elA.tombstones.length !== elB.tombstones.length) return false;
    for (let j = 0; j < elA.addTags.length; j++) {
      if (elA.addTags[j]?.tag !== elB.addTags[j]?.tag) return false;
    }
    for (let j = 0; j < elA.tombstones.length; j++) {
      if (elA.tombstones[j]?.tag !== elB.tombstones[j]?.tag) return false;
    }
  }

  const clockKeysA = Object.keys(a.dotClock).sort(compareStrings);
  const clockKeysB = Object.keys(b.dotClock).sort(compareStrings);
  const allClockKeys = new Set<string>([...clockKeysA, ...clockKeysB]);
  for (const k of allClockKeys) {
    if ((a.dotClock[k] ?? 0) !== (b.dotClock[k] ?? 0)) return false;
  }
  return true;
}

function pnCounterEqual(a: PNCounterState, b: PNCounterState): boolean {
  const pKeys = new Set<string>([...Object.keys(a.p), ...Object.keys(b.p)]);
  for (const k of pKeys) {
    if ((a.p[k] ?? 0) !== (b.p[k] ?? 0)) return false;
  }
  const nKeys = new Set<string>([...Object.keys(a.n), ...Object.keys(b.n)]);
  for (const k of nKeys) {
    if ((a.n[k] ?? 0) !== (b.n[k] ?? 0)) return false;
  }
  return true;
}

/**
 * Initializes CRDT replicas (OR-Set + PN-Counter) for each node in the cluster.
 */
export function createInitialCRDTNodes(nodeIds: readonly string[]): Record<string, CRDTNodeState> {
  const nodes: Record<string, CRDTNodeState> = {};
  const sortedNodeIds = [...nodeIds].sort(compareStrings);

  for (const nodeId of nodeIds) {
    const dotClock: Record<string, number> = {};
    const p: Record<string, number> = {};
    const n: Record<string, number> = {};
    for (const id of sortedNodeIds) {
      dotClock[id] = 0;
      p[id] = 0;
      n[id] = 0;
    }

    nodes[nodeId] = {
      nodeId,
      orSet: {
        elements: {},
        dotClock,
      },
      pnCounter: { p, n },
      gossipGeneration: 0,
      lastMergeTick: 0,
      pendingDeltaCount: 0,
    };
  }

  return nodes;
}

/**
 * Adds a value to the Observed-Remove Set by generating a fresh causal dot tag at `nodeId`.
 */
export function applyORSetAdd(state: ORSetState, nodeId: string, value: string): ORSetState {
  const next = cloneORSetState(state);
  const nextDot = (next.dotClock[nodeId] ?? 0) + 1;
  next.dotClock[nodeId] = nextDot;

  const newTag: ORSetTag = {
    tag: `${nodeId}:${nextDot}`,
    nodeId,
    dot: nextDot,
  };

  const existing = next.elements[value];
  if (existing) {
    existing.addTags = deduplicateAndSortTags([...existing.addTags, newTag]);
  } else {
    next.elements[value] = {
      value,
      addTags: [newTag],
      tombstones: [],
    };
  }

  return next;
}

/**
 * Removes a value from the Observed-Remove Set by tombstoning only its locally observed add tags.
 * Concurrent adds at other replicas carry unseen tags and win on merge (Add-Wins).
 */
export function applyORSetRemove(state: ORSetState, value: string): ORSetState {
  const next = cloneORSetState(state);
  const existing = next.elements[value];
  if (!existing || existing.addTags.length === 0) {
    return next;
  }

  existing.tombstones = deduplicateAndSortTags([...existing.tombstones, ...existing.addTags]);
  return next;
}

/**
 * Queries the active elements of an OR-Set (elements with >= 1 non-tombstoned addTag).
 */
export function queryORSet(state: ORSetState): string[] {
  const active: string[] = [];
  for (const key of Object.keys(state.elements).sort(compareStrings)) {
    const el = state.elements[key];
    if (!el) continue;
    const tombstoneSet = new Set<string>(el.tombstones.map((t) => t.tag));
    const hasLiveTag = el.addTags.some((t) => !tombstoneSet.has(t.tag));
    if (hasLiveTag) {
      active.push(el.value);
    }
  }
  return active;
}

/**
 * Increments the PN-Counter at `nodeId` by `delta`.
 */
export function applyCounterInc(
  state: PNCounterState,
  nodeId: string,
  delta: number
): PNCounterState {
  if (!Number.isFinite(delta) || delta === 0) {
    return clonePNCounterState(state);
  }
  if (delta < 0) {
    return applyCounterDec(state, nodeId, -delta);
  }
  const next = clonePNCounterState(state);
  next.p[nodeId] = (next.p[nodeId] ?? 0) + delta;
  return next;
}

/**
 * Decrements the PN-Counter at `nodeId` by `delta`.
 */
export function applyCounterDec(
  state: PNCounterState,
  nodeId: string,
  delta: number
): PNCounterState {
  if (!Number.isFinite(delta) || delta === 0) {
    return clonePNCounterState(state);
  }
  if (delta < 0) {
    return applyCounterInc(state, nodeId, -delta);
  }
  const next = clonePNCounterState(state);
  next.n[nodeId] = (next.n[nodeId] ?? 0) + delta;
  return next;
}

/**
 * Queries the net integer value of a PN-Counter: sum(P) - sum(N).
 */
export function queryPNCounter(state: PNCounterState): number {
  let pos = 0;
  let neg = 0;
  for (const k of Object.keys(state.p)) {
    pos += state.p[k] ?? 0;
  }
  for (const k of Object.keys(state.n)) {
    neg += state.n[k] ?? 0;
  }
  return pos - neg;
}

/**
 * Pure join-semilattice merge of two OR-Set states (commutative, associative, idempotent).
 */
export function mergeORSet(local: ORSetState, remote: ORSetState): ORSetState {
  const elements: Record<string, ORSetElement> = {};
  const allElementKeys = Array.from(
    new Set<string>([...Object.keys(local.elements), ...Object.keys(remote.elements)])
  ).sort(compareStrings);

  for (const key of allElementKeys) {
    const locEl = local.elements[key];
    const remEl = remote.elements[key];
    const addTags = deduplicateAndSortTags([
      ...(locEl ? locEl.addTags : []),
      ...(remEl ? remEl.addTags : []),
    ]);
    const tombstones = deduplicateAndSortTags([
      ...(locEl ? locEl.tombstones : []),
      ...(remEl ? remEl.tombstones : []),
    ]);
    elements[key] = {
      value: locEl?.value ?? remEl?.value ?? key,
      addTags,
      tombstones,
    };
  }

  const dotClock: Record<string, number> = {};
  const allClockKeys = Array.from(
    new Set<string>([...Object.keys(local.dotClock), ...Object.keys(remote.dotClock)])
  ).sort(compareStrings);
  for (const nodeId of allClockKeys) {
    dotClock[nodeId] = Math.max(local.dotClock[nodeId] ?? 0, remote.dotClock[nodeId] ?? 0);
  }

  return { elements, dotClock };
}

/**
 * Pure join-semilattice merge of two PN-Counter states (commutative, associative, idempotent).
 */
export function mergePNCounter(local: PNCounterState, remote: PNCounterState): PNCounterState {
  const p: Record<string, number> = {};
  const n: Record<string, number> = {};

  const allPKeys = Array.from(
    new Set<string>([...Object.keys(local.p), ...Object.keys(remote.p)])
  ).sort(compareStrings);
  for (const k of allPKeys) {
    p[k] = Math.max(local.p[k] ?? 0, remote.p[k] ?? 0);
  }

  const allNKeys = Array.from(
    new Set<string>([...Object.keys(local.n), ...Object.keys(remote.n)])
  ).sort(compareStrings);
  for (const k of allNKeys) {
    n[k] = Math.max(local.n[k] ?? 0, remote.n[k] ?? 0);
  }

  return { p, n };
}

/**
 * Applies a local CRDT mutation on a single replica node inside `snapshot` and marks pending deltas.
 */
export function applyLocalCRDTOperation(
  snapshot: ClusterSnapshot,
  params: {
    nodeId: string;
    op: 'orset_add' | 'orset_remove' | 'counter_inc' | 'counter_dec';
    value?: string;
    delta?: number;
  }
): CRDTNodeState | undefined {
  const node = snapshot.crdtNodes[params.nodeId];
  if (!node || snapshot.network.crashedNodes[params.nodeId] || isNodePaused(snapshot, params.nodeId)) {
    return undefined;
  }

  if (params.op === 'orset_add' && params.value !== undefined) {
    node.orSet = applyORSetAdd(node.orSet, params.nodeId, params.value);
    node.pendingDeltaCount += 1;
  } else if (params.op === 'orset_remove' && params.value !== undefined) {
    node.orSet = applyORSetRemove(node.orSet, params.value);
    node.pendingDeltaCount += 1;
  } else if (params.op === 'counter_inc') {
    node.pnCounter = applyCounterInc(node.pnCounter, params.nodeId, params.delta ?? 1);
    node.pendingDeltaCount += 1;
  } else if (params.op === 'counter_dec') {
    node.pnCounter = applyCounterDec(node.pnCounter, params.nodeId, params.delta ?? 1);
    node.pendingDeltaCount += 1;
  }

  return node;
}

function scheduleNextGossipTick(snapshot: ClusterSnapshot, kernel: DESKernel, nodeId: string): void {
  const nextTick = snapshot.tick + CRDT_GOSSIP_INTERVAL_TICKS;
  const alreadyScheduled = snapshot.pendingEvents.some(
    (ev) =>
      ev.kind === 'CRDT_GOSSIP_TICK' &&
      ev.targetNodeId === nodeId &&
      ev.scheduledTick === nextTick
  );
  if (!alreadyScheduled) {
    kernel.scheduleEvent(snapshot, {
      scheduledTick: nextTick,
      kind: 'CRDT_GOSSIP_TICK',
      targetNodeId: nodeId,
      description: `CRDT anti-entropy gossip tick on ${nodeId}`,
    });
  }
}

/**
 * Executes one anti-entropy gossip tick on `nodeId`, sending local CRDT state to a random peer
 * and scheduling the next periodic gossip event.
 */
export function handleCRDTGossipTick(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  nodeId: string
): void {
  const node = snapshot.crdtNodes[nodeId];
  if (!node) return;
  if (snapshot.network.crashedNodes[nodeId]) return;

  scheduleNextGossipTick(snapshot, kernel, nodeId);

  if (isNodePaused(snapshot, nodeId)) {
    return;
  }

  const allPeers = Object.keys(snapshot.crdtNodes)
    .filter((id) => id !== nodeId)
    .sort(compareStrings);
  if (allPeers.length === 0) return;

  const livePeers = allPeers.filter((id) => !snapshot.network.crashedNodes[id]);
  const targetPool = livePeers.length > 0 ? livePeers : allPeers;
  const peerId = prng.pick(targetPool);

  node.gossipGeneration += 1;
  node.pendingDeltaCount = 0;

  kernel.sendPacket(snapshot, prng, {
    protocol: 'crdt',
    type: 'CRDT_SYNC_DELTA',
    from: nodeId,
    to: peerId,
    payload: {
      kind: 'crdt_delta',
      sourceNodeId: nodeId,
      orSet: cloneORSetState(node.orSet),
      pnCounter: clonePNCounterState(node.pnCounter),
    },
  });
}

/**
 * Handles incoming CRDT gossip packets (`CRDT_SYNC_DELTA`, `CRDT_SYNC_STATE`, `CRDT_ACK`)
 * using pure join-semilattice merge and push-pull anti-entropy reply when local has unseen updates.
 */
export function handleCRDTPacket(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  packet: VirtualPacket
): void {
  if (packet.corrupted) return;
  const node = snapshot.crdtNodes[packet.to];
  if (!node) return;
  if (snapshot.network.crashedNodes[packet.to] || isNodePaused(snapshot, packet.to)) {
    return;
  }

  if (packet.type === 'CRDT_ACK') {
    return;
  }

  if (packet.payload.kind !== 'crdt_delta') {
    return;
  }

  const remoteORSet = cloneORSetState(packet.payload.orSet);
  const remoteCounter = clonePNCounterState(packet.payload.pnCounter);

  const mergedORSet = mergeORSet(node.orSet, remoteORSet);
  const mergedCounter = mergePNCounter(node.pnCounter, remoteCounter);

  node.orSet = mergedORSet;
  node.pnCounter = mergedCounter;
  node.lastMergeTick = snapshot.tick;

  if (packet.type === 'CRDT_SYNC_DELTA') {
    const remoteWasBehind =
      !orSetEqual(mergedORSet, remoteORSet) || !pnCounterEqual(mergedCounter, remoteCounter);
    if (remoteWasBehind) {
      kernel.sendPacket(snapshot, prng, {
        protocol: 'crdt',
        type: 'CRDT_SYNC_STATE',
        from: packet.to,
        to: packet.from,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'crdt_delta',
          sourceNodeId: packet.to,
          orSet: cloneORSetState(mergedORSet),
          pnCounter: clonePNCounterState(mergedCounter),
        },
      });
    }
  }
}

/**
 * Checks whether all active (or specified) CRDT replicas have converged to identical OR-Set
 * membership and identical PN-Counter state.
 */
export function areCRDTsConverged(
  snapshot: ClusterSnapshot,
  activeNodeIds?: string[]
): boolean {
  const candidates = (
    activeNodeIds ??
    Object.keys(snapshot.crdtNodes).filter((id) => !snapshot.network.crashedNodes[id])
  ).filter((id) => snapshot.crdtNodes[id] !== undefined);

  if (candidates.length <= 1) {
    return true;
  }

  const baselineNode = snapshot.crdtNodes[candidates[0]!]!;
  const baseORSet = cloneORSetState(baselineNode.orSet);
  const baseCounter = clonePNCounterState(baselineNode.pnCounter);
  const baseActiveValues = queryORSet(baseORSet);
  const baseCounterValue = queryPNCounter(baseCounter);

  for (let i = 1; i < candidates.length; i++) {
    const peer = snapshot.crdtNodes[candidates[i]!]!;
    const peerORSet = cloneORSetState(peer.orSet);
    const peerCounter = clonePNCounterState(peer.pnCounter);

    if (!orSetEqual(baseORSet, peerORSet)) return false;
    if (!pnCounterEqual(baseCounter, peerCounter)) return false;
    if (queryPNCounter(peerCounter) !== baseCounterValue) return false;

    const peerActive = queryORSet(peerORSet);
    if (peerActive.length !== baseActiveValues.length) return false;
    for (let j = 0; j < baseActiveValues.length; j++) {
      if (baseActiveValues[j] !== peerActive[j]) return false;
    }
  }

  return true;
}

export { cloneTags };
