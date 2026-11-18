import { HybridLogicalClock, VectorClock } from './clocks';
import { DeterministicPRNG } from './prng';
import type {
  ClusterSnapshot,
  DiscreteEvent,
  DiscreteEventKind,
  HLCState,
  JsonValue,
  LinkCondition,
  NetworkTopologyState,
  PacketPayload,
  PacketStatus,
  PacketType,
  ProtocolType,
  ShardId,
  VectorClockMap,
  VirtualPacket,
} from './types';

export const DEFAULT_NODE_IDS = ['node-1', 'node-2', 'node-3', 'node-4', 'node-5'] as const;
export const DEFAULT_SHARD_IDS: readonly ShardId[] = [
  'Shard-Alpha',
  'Shard-Beta',
  'Shard-Gamma',
] as const;
export const DEFAULT_TICK_MS = 10;

export interface DegradeLinkOptions {
  latencyTicks?: number;
  jitterTicks?: number;
  dropRate?: number;
  duplicateRate?: number;
  corruptRate?: number;
  reorderRate?: number;
  partitioned?: boolean;
}

export interface ScheduleEventParams {
  scheduledTick: number;
  kind: DiscreteEventKind;
  targetNodeId: string;
  description?: string;
  id?: string;
  sourceNodeId?: string;
  packetId?: string;
  faultId?: string;
  causalParentId?: string;
  hlc?: HLCState;
  vectorClock?: VectorClockMap;
  data?: JsonValue;
}

export interface SendPacketParams {
  protocol: ProtocolType;
  type: PacketType;
  from: string;
  to: string;
  payload: PacketPayload;
  sentTick?: number;
  sizeBytes?: number;
  causalParentEventId?: string;
  duplicateOfPacketId?: string;
  forceDeliverTick?: number;
}

/**
 * Deterministic binary min-heap parameterized by comparator `(a, b) => number`.
 */
export class MinHeap<T> {
  private items: T[] = [];

  constructor(
    private readonly compare: (a: T, b: T) => number,
    initialItems?: readonly T[]
  ) {
    if (initialItems && initialItems.length > 0) {
      this.items = [...initialItems];
      this.heapify();
    }
  }

  get size(): number {
    return this.items.length;
  }

  isEmpty(): boolean {
    return this.items.length === 0;
  }

  peek(): T | undefined {
    return this.items[0];
  }

  push(item: T): void {
    this.items.push(item);
    this.siftUp(this.items.length - 1);
  }

  pop(): T | undefined {
    const n = this.items.length;
    if (n === 0) {
      return undefined;
    }
    const top = this.items[0];
    const last = this.items.pop()!;
    if (n > 1) {
      this.items[0] = last;
      this.siftDown(0);
    }
    return top;
  }

  toArraySorted(): T[] {
    return [...this.items].sort(this.compare);
  }

  clear(): void {
    this.items.length = 0;
  }

  private heapify(): void {
    for (let i = Math.floor(this.items.length / 2) - 1; i >= 0; i--) {
      this.siftDown(i);
    }
  }

  private siftUp(index: number): void {
    let idx = index;
    while (idx > 0) {
      const parent = (idx - 1) >> 1;
      if (this.compare(this.items[idx], this.items[parent]) < 0) {
        const tmp = this.items[idx];
        this.items[idx] = this.items[parent];
        this.items[parent] = tmp;
        idx = parent;
      } else {
        break;
      }
    }
  }

  private siftDown(index: number): void {
    const n = this.items.length;
    let idx = index;
    while (true) {
      const left = (idx << 1) + 1;
      const right = left + 1;
      let smallest = idx;

      if (left < n && this.compare(this.items[left], this.items[smallest]) < 0) {
        smallest = left;
      }
      if (right < n && this.compare(this.items[right], this.items[smallest]) < 0) {
        smallest = right;
      }
      if (smallest === idx) {
        break;
      }
      const tmp = this.items[idx];
      this.items[idx] = this.items[smallest];
      this.items[smallest] = tmp;
      idx = smallest;
    }
  }
}

function clamp01(value: number): number {
  if (!Number.isFinite(value)) return 0;
  if (value < 0) return 0;
  if (value > 1) return 1;
  return value;
}

function isShardId(id: string): id is ShardId {
  return id === 'Shard-Alpha' || id === 'Shard-Beta' || id === 'Shard-Gamma';
}

function resolvePhysicalNodeId(snapshot: ClusterSnapshot, endpointId: string): string {
  if (isShardId(endpointId) && snapshot.shards && snapshot.shards[endpointId]) {
    return snapshot.shards[endpointId].leaderNodeId;
  }
  return endpointId;
}

function isNodePausedAtTick(network: NetworkTopologyState, nodeId: string, tick: number): boolean {
  const pause = network.pausedNodes[nodeId];
  if (!pause) {
    return false;
  }
  if (pause.pausedUntilTick === null) {
    return true;
  }
  return tick < pause.pausedUntilTick;
}

function estimatePayloadBytes(payload: PacketPayload): number {
  const serialized = JSON.stringify(payload);
  return Math.max(64, serialized.length + 48);
}

/**
 * Virtual network mesh controller managing directed links, symmetric/asymmetric partitions,
 * node isolations, and stochastic packet degradation parameters.
 */
export class VirtualNetworkFabric {
  static linkKey(from: string, to: string): string {
    return `${from}->${to}`;
  }

  static createInitialTopology(
    nodeIds: readonly string[] = DEFAULT_NODE_IDS,
    baseLatencyTicks: number = 2
  ): NetworkTopologyState {
    const latency = Math.max(1, Math.floor(baseLatencyTicks));
    const links: Record<string, LinkCondition> = {};
    const crashedNodes: Record<string, boolean> = {};

    for (const from of nodeIds) {
      crashedNodes[from] = false;
      for (const to of nodeIds) {
        if (from === to) continue;
        links[VirtualNetworkFabric.linkKey(from, to)] = {
          from,
          to,
          partitioned: false,
          baseLatencyTicks: latency,
          jitterTicks: 0,
          dropRate: 0,
          duplicateRate: 0,
          corruptRate: 0,
          reorderRate: 0,
          packetCount: 0,
          droppedCount: 0,
        };
      }
    }

    return {
      nodeIds: [...nodeIds],
      links,
      partitionGroups: [[...nodeIds]],
      crashedNodes,
      pausedNodes: {},
      packetsInFlight: [],
      packetHistory: [],
      totalPacketsSent: 0,
      totalPacketsDelivered: 0,
      totalPacketsDropped: 0,
      totalPacketsDuplicated: 0,
      totalPacketsCorrupted: 0,
    };
  }

  static getLink(
    topology: NetworkTopologyState,
    from: string,
    to: string
  ): LinkCondition | undefined {
    return topology.links[VirtualNetworkFabric.linkKey(from, to)];
  }

  static isLinkUp(topology: NetworkTopologyState, from: string, to: string): boolean {
    if (topology.crashedNodes[from] || topology.crashedNodes[to]) {
      return false;
    }
    if (from === to) {
      return true;
    }
    const link = VirtualNetworkFabric.getLink(topology, from, to);
    return link !== undefined && !link.partitioned;
  }

  static setPartitionSplit(
    topology: NetworkTopologyState,
    groupA: readonly string[],
    groupB: readonly string[],
    asymmetric: boolean = false
  ): void {
    for (const a of groupA) {
      for (const b of groupB) {
        if (a === b) continue;
        const forward = VirtualNetworkFabric.getLink(topology, a, b);
        if (forward) {
          forward.partitioned = true;
        }
        if (!asymmetric) {
          const reverse = VirtualNetworkFabric.getLink(topology, b, a);
          if (reverse) {
            reverse.partitioned = true;
          }
        }
      }
    }
    VirtualNetworkFabric.recomputePartitionGroups(topology);
  }

  static isolateNode(topology: NetworkTopologyState, nodeId: string): void {
    for (const key of Object.keys(topology.links)) {
      const link = topology.links[key];
      if (link.from === nodeId || link.to === nodeId) {
        link.partitioned = true;
      }
    }
    VirtualNetworkFabric.recomputePartitionGroups(topology);
  }

  static healAllPartitions(
    topology: NetworkTopologyState,
    targetNodeIds?: readonly string[]
  ): void {
    if (!targetNodeIds || targetNodeIds.length === 0) {
      for (const key of Object.keys(topology.links)) {
        topology.links[key].partitioned = false;
      }
    } else {
      const targetSet = new Set<string>(targetNodeIds);
      for (const key of Object.keys(topology.links)) {
        const link = topology.links[key];
        if (targetSet.has(link.from) || targetSet.has(link.to)) {
          link.partitioned = false;
        }
      }
    }
    VirtualNetworkFabric.recomputePartitionGroups(topology);
  }

  static degradeLink(
    topology: NetworkTopologyState,
    from: string,
    to: string,
    options: DegradeLinkOptions
  ): void {
    const link = VirtualNetworkFabric.getLink(topology, from, to);
    if (!link) {
      return;
    }
    if (options.latencyTicks !== undefined) {
      link.baseLatencyTicks = Math.max(1, Math.floor(options.latencyTicks));
    }
    if (options.jitterTicks !== undefined) {
      link.jitterTicks = Math.max(0, Math.floor(options.jitterTicks));
    }
    if (options.dropRate !== undefined) {
      link.dropRate = clamp01(options.dropRate);
    }
    if (options.duplicateRate !== undefined) {
      link.duplicateRate = clamp01(options.duplicateRate);
    }
    if (options.corruptRate !== undefined) {
      link.corruptRate = clamp01(options.corruptRate);
    }
    if (options.reorderRate !== undefined) {
      link.reorderRate = clamp01(options.reorderRate);
    }
    if (options.partitioned !== undefined) {
      link.partitioned = options.partitioned;
      VirtualNetworkFabric.recomputePartitionGroups(topology);
    }
  }

  static healLink(topology: NetworkTopologyState, from: string, to: string): void {
    const link = VirtualNetworkFabric.getLink(topology, from, to);
    if (!link) {
      return;
    }
    link.partitioned = false;
    link.baseLatencyTicks = Math.min(link.baseLatencyTicks, 2);
    link.jitterTicks = 0;
    link.dropRate = 0;
    link.duplicateRate = 0;
    link.corruptRate = 0;
    link.reorderRate = 0;
    VirtualNetworkFabric.recomputePartitionGroups(topology);
  }

  static recomputePartitionGroups(topology: NetworkTopologyState): string[][] {
    const visited = new Set<string>();
    const groups: string[][] = [];

    for (const startId of topology.nodeIds) {
      if (visited.has(startId)) continue;
      const component: string[] = [];
      const queue: string[] = [startId];
      visited.add(startId);

      while (queue.length > 0) {
        const current = queue.shift()!;
        component.push(current);

        for (const candidate of topology.nodeIds) {
          if (visited.has(candidate)) continue;
          const forward = VirtualNetworkFabric.getLink(topology, current, candidate);
          const reverse = VirtualNetworkFabric.getLink(topology, candidate, current);
          const connected =
            forward !== undefined &&
            reverse !== undefined &&
            !forward.partitioned &&
            !reverse.partitioned;

          if (connected) {
            visited.add(candidate);
            queue.push(candidate);
          }
        }
      }

      groups.push(component);
    }

    topology.partitionGroups = groups;
    return groups;
  }
}

function compareDiscreteEvents(a: DiscreteEvent, b: DiscreteEvent): number {
  if (a.scheduledTick !== b.scheduledTick) {
    return a.scheduledTick - b.scheduledTick;
  }
  return a.seq - b.seq;
}

/**
 * Deterministic Discrete-Event Simulation (DES) Kernel backed by a binary MinHeap.
 * Maintains strict `(scheduledTick, seq)` total event ordering and synchronizes
 * `snapshot.pendingEvents` for lossless Copy-on-Write snapshot branching & time-travel.
 */
export class DESKernel {
  private readonly heap: MinHeap<DiscreteEvent>;
  private nextSeq: number;

  constructor(initialEvents?: readonly DiscreteEvent[], initialNextSeq: number = 1) {
    this.heap = new MinHeap<DiscreteEvent>(compareDiscreteEvents, initialEvents);
    this.nextSeq = Math.max(1, Math.floor(initialNextSeq));
  }

  static fromSnapshot(snapshot: ClusterSnapshot): DESKernel {
    let maxSeq = 0;
    for (const ev of snapshot.pendingEvents) {
      if (ev.seq > maxSeq) maxSeq = ev.seq;
    }
    for (const ev of snapshot.eventLog) {
      if (ev.seq > maxSeq) maxSeq = ev.seq;
    }
    return new DESKernel(snapshot.pendingEvents, maxSeq + 1);
  }

  get pendingCount(): number {
    return this.heap.size;
  }

  peekNextTick(): number | undefined {
    return this.heap.peek()?.scheduledTick;
  }

  allocateEventSeq(snapshot?: ClusterSnapshot): number {
    if (snapshot) {
      if (snapshot.eventLog.length > 0) {
        const lastLogSeq = snapshot.eventLog[snapshot.eventLog.length - 1].seq;
        if (lastLogSeq >= this.nextSeq) {
          this.nextSeq = lastLogSeq + 1;
        }
      }
      for (const ev of snapshot.pendingEvents) {
        if (ev.seq >= this.nextSeq) {
          this.nextSeq = ev.seq + 1;
        }
      }
    }
    const allocated = this.nextSeq;
    this.nextSeq += 1;
    return allocated;
  }

  syncPendingToSnapshot(snapshot: ClusterSnapshot): void {
    snapshot.pendingEvents = this.heap.toArraySorted();
  }

  scheduleEvent(snapshot: ClusterSnapshot, params: ScheduleEventParams): DiscreteEvent {
    const seq = this.allocateEventSeq(snapshot);
    const scheduledTick = Math.max(0, Math.floor(params.scheduledTick));
    const clockOwner = params.sourceNodeId ?? params.targetNodeId;
    const physOwner = resolvePhysicalNodeId(snapshot, clockOwner);
    const clock = snapshot.clocks[clockOwner] ?? snapshot.clocks[physOwner];

    const hlc = params.hlc
      ? HybridLogicalClock.clone(params.hlc)
      : clock
        ? HybridLogicalClock.clone(clock.hlc)
        : HybridLogicalClock.create(clockOwner, snapshot.globalPhysicalMs);

    const vectorClock = params.vectorClock
      ? VectorClock.clone(params.vectorClock)
      : clock
        ? VectorClock.clone(clock.vectorClock)
        : { [clockOwner]: 0 };

    const event: DiscreteEvent = {
      id: params.id ?? `ev-${seq}`,
      seq,
      scheduledTick,
      kind: params.kind,
      targetNodeId: params.targetNodeId,
      ...(params.sourceNodeId !== undefined ? { sourceNodeId: params.sourceNodeId } : {}),
      ...(params.packetId !== undefined ? { packetId: params.packetId } : {}),
      ...(params.faultId !== undefined ? { faultId: params.faultId } : {}),
      ...(params.causalParentId !== undefined ? { causalParentId: params.causalParentId } : {}),
      hlc,
      vectorClock,
      description: params.description ?? `${params.kind}:${params.targetNodeId}@${scheduledTick}`,
      ...(params.data !== undefined ? { data: params.data } : {}),
    };

    this.heap.push(event);
    this.syncPendingToSnapshot(snapshot);
    return event;
  }

  popEventsAtOrBefore(tick: number, snapshot?: ClusterSnapshot): DiscreteEvent[] {
    const popped: DiscreteEvent[] = [];
    while (true) {
      const top = this.heap.peek();
      if (!top || top.scheduledTick > tick) {
        break;
      }
      popped.push(this.heap.pop()!);
    }
    if (snapshot) {
      this.syncPendingToSnapshot(snapshot);
    }
    return popped;
  }

  sendPacket(
    snapshot: ClusterSnapshot,
    prng: DeterministicPRNG,
    params: SendPacketParams
  ): VirtualPacket {
    const sentTick = params.sentTick ?? snapshot.tick;
    const network = snapshot.network;

    const physFrom = resolvePhysicalNodeId(snapshot, params.from);
    const physTo = resolvePhysicalNodeId(snapshot, params.to);

    // Advance sender's logical clocks (HLC + VectorClock)
    const senderClock = snapshot.clocks[params.from] ?? snapshot.clocks[physFrom];
    let packetHlc: HLCState;
    let packetVc: VectorClockMap;

    if (senderClock) {
      senderClock.hlc = HybridLogicalClock.tickLocal(senderClock.hlc, senderClock.localPhysicalMs);
      senderClock.vectorClock = VectorClock.increment(senderClock.vectorClock, senderClock.nodeId);
      packetHlc = HybridLogicalClock.clone(senderClock.hlc);
      packetVc = VectorClock.clone(senderClock.vectorClock);
    } else {
      packetHlc = HybridLogicalClock.create(params.from, snapshot.globalPhysicalMs);
      packetVc = { [params.from]: 1 };
    }

    network.totalPacketsSent += 1;
    const packetSeq = network.totalPacketsSent;
    const packetId = `pkt-${packetSeq}`;

    // Resolve explicit endpoint link first, else physical node link
    const link =
      VirtualNetworkFabric.getLink(network, params.from, params.to) ??
      (physFrom !== physTo ? VirtualNetworkFabric.getLink(network, physFrom, physTo) : undefined);

    const fromCrashed = Boolean(network.crashedNodes[params.from] || network.crashedNodes[physFrom]);
    const toCrashed = Boolean(network.crashedNodes[params.to] || network.crashedNodes[physTo]);
    const fromPaused =
      isNodePausedAtTick(network, params.from, sentTick) ||
      isNodePausedAtTick(network, physFrom, sentTick);
    const toPaused =
      isNodePausedAtTick(network, params.to, sentTick) ||
      isNodePausedAtTick(network, physTo, sentTick);

    const partitioned = link ? link.partitioned : false;
    const droppedByRate = link && link.dropRate > 0 ? prng.chance(link.dropRate) : false;
    const isDropped =
      fromCrashed || toCrashed || fromPaused || toPaused || partitioned || droppedByRate;

    const baseLatency = link ? link.baseLatencyTicks : 1;
    const jitterMax = link ? link.jitterTicks : 0;

    const isCorrupted =
      !isDropped && link !== undefined && link.corruptRate > 0
        ? prng.chance(link.corruptRate)
        : false;
    const isReordered =
      !isDropped && link !== undefined && link.reorderRate > 0
        ? prng.chance(link.reorderRate)
        : false;
    const isDuplicated =
      !isDropped &&
      !params.duplicateOfPacketId &&
      link !== undefined &&
      link.duplicateRate > 0
        ? prng.chance(link.duplicateRate)
        : false;

    const jitter = !isDropped && jitterMax > 0 ? prng.nextInt(0, jitterMax + 1) : 0;
    const reorderExtra = isReordered ? prng.nextInt(2, 6) : 0;
    const computedDeliverTick = sentTick + Math.max(1, baseLatency) + jitter + reorderExtra;
    const deliverTick =
      params.forceDeliverTick !== undefined
        ? Math.max(sentTick + 1, Math.floor(params.forceDeliverTick))
        : computedDeliverTick;

    if (link) {
      link.packetCount += 1;
      if (isDropped) {
        link.droppedCount += 1;
      }
    }

    if (isDropped) {
      network.totalPacketsDropped += 1;
    }
    if (isCorrupted) {
      network.totalPacketsCorrupted += 1;
    }

    const status: PacketStatus = isDropped
      ? 'dropped'
      : isCorrupted
        ? 'corrupted'
        : isReordered
          ? 'delayed'
          : 'in_flight';

    const sizeBytes = params.sizeBytes ?? estimatePayloadBytes(params.payload);

    const packet: VirtualPacket = {
      id: packetId,
      seq: packetSeq,
      protocol: params.protocol,
      type: params.type,
      from: params.from,
      to: params.to,
      sentTick,
      deliverTick,
      status,
      sizeBytes,
      corrupted: isCorrupted,
      ...(params.duplicateOfPacketId !== undefined
        ? { duplicateOfPacketId: params.duplicateOfPacketId }
        : {}),
      hlc: packetHlc,
      vectorClock: packetVc,
      ...(params.causalParentEventId !== undefined
        ? { causalParentEventId: params.causalParentEventId }
        : {}),
      payload: params.payload,
    };

    network.packetHistory.push(packet);

    if (!isDropped) {
      network.packetsInFlight.push(packet);
      this.scheduleEvent(snapshot, {
        scheduledTick: deliverTick,
        kind: 'PACKET_DELIVER',
        targetNodeId: params.to,
        sourceNodeId: params.from,
        packetId: packet.id,
        ...(params.causalParentEventId !== undefined
          ? { causalParentId: params.causalParentEventId }
          : {}),
        hlc: packetHlc,
        vectorClock: packetVc,
        description: `Deliver ${params.type} ${params.from} -> ${params.to} (#${packet.id})`,
      });

      if (isDuplicated) {
        network.totalPacketsSent += 1;
        network.totalPacketsDuplicated += 1;
        const dupSeq = network.totalPacketsSent;
        const dupId = `pkt-${dupSeq}`;
        const dupDelay = prng.nextInt(1, 4);
        const dupDeliverTick = deliverTick + dupDelay;

        if (link) {
          link.packetCount += 1;
        }

        const dupPacket: VirtualPacket = {
          id: dupId,
          seq: dupSeq,
          protocol: params.protocol,
          type: params.type,
          from: params.from,
          to: params.to,
          sentTick,
          deliverTick: dupDeliverTick,
          status: 'duplicated',
          sizeBytes,
          corrupted: isCorrupted,
          duplicateOfPacketId: packet.id,
          hlc: HybridLogicalClock.clone(packetHlc),
          vectorClock: VectorClock.clone(packetVc),
          ...(params.causalParentEventId !== undefined
            ? { causalParentEventId: params.causalParentEventId }
            : {}),
          payload: params.payload,
        };

        network.packetHistory.push(dupPacket);
        network.packetsInFlight.push(dupPacket);
        this.scheduleEvent(snapshot, {
          scheduledTick: dupDeliverTick,
          kind: 'PACKET_DELIVER',
          targetNodeId: params.to,
          sourceNodeId: params.from,
          packetId: dupPacket.id,
          ...(params.causalParentEventId !== undefined
            ? { causalParentId: params.causalParentEventId }
            : {}),
          hlc: dupPacket.hlc,
          vectorClock: dupPacket.vectorClock,
          description: `Deliver duplicate ${params.type} ${params.from} -> ${params.to} (#${dupPacket.id})`,
        });
      }
    }

    return packet;
  }

  /**
   * Marks an in-flight packet as delivered and advances the receiver's HLC + VectorClock.
   */
  markPacketDelivered(
    snapshot: ClusterSnapshot,
    packetId: string,
    deliveredTick: number = snapshot.tick
  ): VirtualPacket | undefined {
    const network = snapshot.network;
    const idx = network.packetsInFlight.findIndex((p) => p.id === packetId);
    let packet: VirtualPacket | undefined;

    if (idx !== -1) {
      packet = network.packetsInFlight[idx];
      network.packetsInFlight.splice(idx, 1);
    } else {
      packet = network.packetHistory.find((p) => p.id === packetId);
    }

    if (!packet) {
      return undefined;
    }

    if (packet.status === 'in_flight' || packet.status === 'delayed' || packet.status === 'duplicated') {
      packet.status = 'delivered';
    }
    packet.deliveredTick = deliveredTick;
    network.totalPacketsDelivered += 1;

    const physTo = resolvePhysicalNodeId(snapshot, packet.to);
    const receiverClock = snapshot.clocks[packet.to] ?? snapshot.clocks[physTo];
    if (receiverClock) {
      receiverClock.hlc = HybridLogicalClock.receive(
        receiverClock.hlc,
        packet.hlc,
        receiverClock.localPhysicalMs
      );
      receiverClock.vectorClock = VectorClock.receiveAndIncrement(
        receiverClock.vectorClock,
        packet.vectorClock,
        receiverClock.nodeId
      );
    }

    return packet;
  }
}
