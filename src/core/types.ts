/**
 * Chronos Multiverse — Canonical Strict Type Contracts (Zero `any`)
 *
 * All core simulation state types are 100% JSON-serializable so that
 * Copy-on-Write (CoW) timeline snapshots, multiverse branching, deterministic
 * replay capsules, and canonical Merkle state hashing operate identically across
 * Node.js verification suites and browser Web Workers / React clients.
 */

// ============================================================================
// 1. JSON Safety & Primitive Aliases
// ============================================================================

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue =
  | JsonPrimitive
  | JsonValue[]
  | { [key: string]: JsonValue };

/** 16-character lowercase hexadecimal representation of an unsigned 64-bit integer. */
export type HexU64 = string;

/** Four 64-bit unsigned words serialized as hex strings for xoshiro256**. */
export type PRNGWords = [HexU64, HexU64, HexU64, HexU64];

// ============================================================================
// 2. Determinism, Clocks & Merkle State Verification
// ============================================================================

export interface PRNGState {
  /** Initial string or numeric seed used to derive SplitMix64 state words. */
  seed: string;
  /** Current 256-bit xoshiro256** internal state words as hex u64 strings. */
  words: PRNGWords;
  /** Number of random draws performed since initialization. */
  drawCount: number;
}

export interface HLCState {
  /** Monotonic physical wall-clock component in simulated milliseconds. */
  physicalMs: number;
  /** Logical tie-breaker counter within the same physical millisecond. */
  logical: number;
  /** Originating node identifier for deterministic total tie-breaking. */
  nodeId: string;
}

export type VectorClockMap = Record<string, number>;

export interface MerkleNode {
  /** SHA-256 or deterministic canonical 256-bit digest hex string. */
  hash: string;
  /** Human-readable node label (e.g., "root", "raftNodes", "node-1"). */
  label: string;
  /** Canonical dot/slash-separated path in the state tree. */
  path: string;
  kind: 'root' | 'branch' | 'leaf';
  children?: MerkleNode[];
  /** Leaf payload hash when kind === 'leaf'. */
  leafValueHash?: string;
  /** Serialized canonical byte length of this subtree or leaf. */
  byteSize?: number;
}

export interface MerkleProofStep {
  siblingHash: string;
  position: 'left' | 'right';
  label: string;
}

export interface MerkleInclusionProof {
  rootHash: string;
  targetPath: string;
  leafHash: string;
  steps: MerkleProofStep[];
  verified: boolean;
}

export type DiffChangeKind = 'added' | 'removed' | 'modified';

export type DiffSubsystem =
  | 'prng'
  | 'clocks'
  | 'network'
  | 'raft'
  | 'shards'
  | 'transactions'
  | 'crdt'
  | 'invariants'
  | 'events';

export interface StateDiffEntry {
  path: string;
  subsystem: DiffSubsystem;
  kind: DiffChangeKind;
  beforeHash?: string;
  afterHash?: string;
  beforeValue?: JsonValue;
  afterValue?: JsonValue;
  summary: string;
}

export interface ClusterStateDiff {
  baseBranchId: string;
  baseTick: number;
  baseMerkleRoot: string;
  targetBranchId: string;
  targetTick: number;
  targetMerkleRoot: string;
  identical: boolean;
  entries: StateDiffEntry[];
  summaryCounts: {
    added: number;
    removed: number;
    modified: number;
  };
}

// ============================================================================
// 3. Virtual Network, Discrete Events & Fault Injection
// ============================================================================

export type ProtocolType = 'raft' | '2pc' | 'crdt' | 'gossip' | 'client' | 'system';

export type PacketType =
  | 'RAFT_PRE_VOTE'
  | 'RAFT_PRE_VOTE_RESPONSE'
  | 'RAFT_REQUEST_VOTE'
  | 'RAFT_REQUEST_VOTE_RESPONSE'
  | 'RAFT_APPEND_ENTRIES'
  | 'RAFT_APPEND_ENTRIES_RESPONSE'
  | 'RAFT_READ_INDEX'
  | 'RAFT_READ_INDEX_RESPONSE'
  | 'RAFT_CLIENT_COMMAND'
  | '2PC_PREPARE'
  | '2PC_VOTE_YES'
  | '2PC_VOTE_NO'
  | '2PC_COMMIT'
  | '2PC_ABORT'
  | '2PC_ACK'
  | 'CRDT_SYNC_DELTA'
  | 'CRDT_SYNC_STATE'
  | 'CRDT_ACK'
  | 'FENCING_LEASE_RENEW'
  | 'CLIENT_TRANSFER_REQ'
  | 'CLIENT_TRANSFER_RES';

export type PacketStatus =
  | 'in_flight'
  | 'delivered'
  | 'dropped'
  | 'corrupted'
  | 'delayed'
  | 'duplicated';

export type PacketPayload =
  | {
      kind: 'raft_prevote_req';
      term: number;
      candidateId: string;
      lastLogIndex: number;
      lastLogTerm: number;
      fencingToken: number;
    }
  | {
      kind: 'raft_prevote_res';
      term: number;
      voterId: string;
      voteGranted: boolean;
    }
  | {
      kind: 'raft_vote_req';
      term: number;
      candidateId: string;
      lastLogIndex: number;
      lastLogTerm: number;
      fencingToken: number;
    }
  | {
      kind: 'raft_vote_res';
      term: number;
      voterId: string;
      voteGranted: boolean;
    }
  | {
      kind: 'raft_append_req';
      term: number;
      leaderId: string;
      prevLogIndex: number;
      prevLogTerm: number;
      entries: RaftLogEntry[];
      leaderCommit: number;
      fencingToken: number;
    }
  | {
      kind: 'raft_append_res';
      term: number;
      followerId: string;
      success: boolean;
      matchIndex: number;
    }
  | {
      kind: 'raft_read_index_req';
      requestId: string;
      clientId: string;
      key: string;
      term: number;
      readIndex: number;
      requesterId?: string;
    }
  | {
      kind: 'raft_read_index_res';
      requestId: string;
      clientId: string;
      key: string;
      term: number;
      readIndex: number;
      voterId: string;
      success: boolean;
      value?: JsonValue;
    }
  | {
      kind: 'raft_client_cmd';
      command: RaftCommand;
    }
  | {
      kind: 'twopc_prepare';
      txId: string;
      coordinatorId: string;
      participantShard: ShardId;
      fromAccount: string;
      toAccount: string;
      amount: number;
      fencingToken: number;
    }
  | {
      kind: 'twopc_vote';
      txId: string;
      shardId: ShardId;
      vote: 'yes' | 'no';
      reason?: string;
      lockKeys: string[];
    }
  | {
      kind: 'twopc_decision';
      txId: string;
      decision: 'commit' | 'abort';
      fencingToken: number;
    }
  | {
      kind: 'twopc_ack';
      txId: string;
      shardId: ShardId;
      finalizedStatus: TwoPCTxStatus;
    }
  | {
      kind: 'crdt_delta';
      sourceNodeId: string;
      orSet: ORSetState;
      pnCounter: PNCounterState;
    }
  | {
      kind: 'client_transfer';
      requestId: string;
      fromAccount: string;
      toAccount: string;
      amount: number;
    }
  | {
      kind: 'generic';
      data: JsonValue;
    };

export interface VirtualPacket {
  id: string;
  seq: number;
  protocol: ProtocolType;
  type: PacketType;
  from: string;
  to: string;
  sentTick: number;
  deliverTick: number;
  deliveredTick?: number;
  status: PacketStatus;
  sizeBytes: number;
  corrupted: boolean;
  duplicateOfPacketId?: string;
  hlc: HLCState;
  vectorClock: VectorClockMap;
  causalParentEventId?: string;
  payload: PacketPayload;
}

export type DiscreteEventKind =
  | 'PACKET_DELIVER'
  | 'RAFT_ELECTION_TIMEOUT'
  | 'RAFT_HEARTBEAT_TICK'
  | 'CLIENT_COMMAND'
  | 'TWOPC_TX_START'
  | 'TWOPC_TX_TIMEOUT'
  | 'CRDT_GOSSIP_TICK'
  | 'FAULT_INJECT'
  | 'NODE_RECOVER'
  | 'CLOCK_TICK';

export interface DiscreteEvent {
  id: string;
  seq: number;
  scheduledTick: number;
  executedTick?: number;
  kind: DiscreteEventKind;
  targetNodeId: string;
  sourceNodeId?: string;
  packetId?: string;
  faultId?: string;
  causalParentId?: string;
  hlc: HLCState;
  vectorClock: VectorClockMap;
  description: string;
  data?: JsonValue;
}

export interface LinkCondition {
  from: string;
  to: string;
  partitioned: boolean;
  baseLatencyTicks: number;
  jitterTicks: number;
  /** Probability [0, 1] that a packet sent along this link is dropped. */
  dropRate: number;
  /** Probability [0, 1] that a packet sent along this link is duplicated. */
  duplicateRate: number;
  /** Probability [0, 1] that a packet payload is corrupted in transit. */
  corruptRate: number;
  /** Probability [0, 1] of extra reordering delay. */
  reorderRate: number;
  packetCount: number;
  droppedCount: number;
}

export interface NodeClockState {
  nodeId: string;
  /** Multiplier relative to nominal tick physical advancement (e.g., 1.05 = +5% fast). */
  driftRate: number;
  /** Explicit injected physical skew offset in simulated milliseconds. */
  skewOffsetMs: number;
  /** Node-local physical clock value in simulated milliseconds. */
  localPhysicalMs: number;
  hlc: HLCState;
  vectorClock: VectorClockMap;
  frozen: boolean;
}

export interface NetworkTopologyState {
  nodeIds: string[];
  /** Directed link conditions keyed by `${from}->${to}`. */
  links: Record<string, LinkCondition>;
  /** Partition equivalence groups of node IDs. */
  partitionGroups: string[][];
  /** Crashed nodes keyed by node ID. */
  crashedNodes: Record<string, boolean>;
  /** Paused (SIGSTOP / GC stop-the-world) nodes keyed by node ID. */
  pausedNodes: Record<string, { pausedUntilTick: number | null; reason: string }>;
  packetsInFlight: VirtualPacket[];
  packetHistory: VirtualPacket[];
  totalPacketsSent: number;
  totalPacketsDelivered: number;
  totalPacketsDropped: number;
  totalPacketsDuplicated: number;
  totalPacketsCorrupted: number;
}

export interface ProtocolFlags {
  /** Bug toggle: allows a node to grant multiple votes in the same Raft term or ignore term checks. */
  allowSplitBrainVoting: boolean;
  /** Bug toggle: disables storage fencing-token monotonicity validation on shards. */
  disableFencingTokens: boolean;
  /** Bug toggle: disables Write-Ahead Log recovery for prepared 2PC transactions after crash. */
  disableWalRecovery: boolean;
  /** Bug toggle: executes debit and credit as non-atomic steps vulnerable to mid-flight crashes. */
  allowNonAtomicTransfer: boolean;
  /** Bug toggle: permits Raft log application before commitIndex advancement or out-of-order. */
  allowOutOfOrderApply: boolean;
  /** Bug toggle: coordinator forgets 2PC commit/abort decision across crash recovery. */
  disable2PCDurableLog: boolean;
  /** Bug toggle: serves reads from followers or expired leases without quorum ReadIndex. */
  allowStaleRead: boolean;
  /** Safety toggle: enables Raft Pre-Vote phase before incrementing election terms. */
  enablePreVote: boolean;
  /** Safety toggle: enforces idempotency key deduplication across retries and recovery. */
  enableIdempotencyKeys: boolean;
  /** Safety toggle: enables distributed Wait-For Graph cycle detection and victim abort. */
  enableDeadlockDetector: boolean;
}

export type FaultAction =
  | { type: 'PARTITION_ISOLATE'; targetNodeId: string; label?: string }
  | { type: 'PARTITION_SPLIT'; groupA: string[]; groupB: string[]; asymmetric?: boolean }
  | { type: 'PARTITION_HEAL'; targetNodeIds?: string[] }
  | {
      type: 'LINK_DEGRADE';
      from: string;
      to: string;
      latencyTicks?: number;
      jitterTicks?: number;
      dropRate?: number;
      duplicateRate?: number;
      corruptRate?: number;
      reorderRate?: number;
    }
  | { type: 'LINK_HEAL'; from: string; to: string }
  | { type: 'NODE_CRASH'; nodeId: string }
  | { type: 'NODE_RECOVER'; nodeId: string }
  | { type: 'NODE_PAUSE'; nodeId: string; durationTicks: number; reason?: string }
  | { type: 'NODE_RESUME'; nodeId: string }
  | { type: 'CLOCK_SKEW'; nodeId: string; skewOffsetMs: number; driftRate?: number }
  | { type: 'CLOCK_RESET'; nodeId: string }
  | { type: 'ENABLE_PROTOCOL_FLAG'; flag: keyof ProtocolFlags; enabled: boolean }
  | {
      type: 'DROP_INFLIGHT_PACKET';
      packetId?: string;
      packetType?: PacketType;
      from?: string;
      to?: string;
    }
  | { type: 'INJECT_TRANSFER'; fromAccount: string; toAccount: string; amount: number }
  | { type: 'CLIENT_RAFT_WRITE'; key: string; value: JsonValue; clientId?: string }
  | { type: 'CLIENT_RAFT_READ'; key: string; targetNodeId?: string; clientId?: string }
  | {
      type: 'CRDT_OP';
      nodeId: string;
      op: 'orset_add' | 'orset_remove' | 'counter_inc' | 'counter_dec';
      value?: string;
      delta?: number;
    };

export interface FaultScheduleItem {
  id: string;
  triggerTick: number;
  applied: boolean;
  appliedTick?: number;
  description: string;
  action: FaultAction;
}

// ============================================================================
// 4. Raft Consensus State Machine
// ============================================================================

export type RaftRole = 'follower' | 'candidate' | 'leader' | 'crashed' | 'paused';

export type RaftCommandKind =
  | 'NOOP'
  | 'SET_KV'
  | 'TRANSFER'
  | 'LEASE_ACQUIRE'
  | 'TX_PREPARE'
  | 'TX_COMMIT'
  | 'TX_ABORT';

export interface RaftCommand {
  id: string;
  kind: RaftCommandKind;
  key?: string;
  value?: JsonValue;
  txId?: string;
  fromAccount?: string;
  toAccount?: string;
  amount?: number;
  clientId?: string;
  clientSeq?: number;
  fencingToken?: number;
}

export interface RaftLogEntry {
  index: number;
  term: number;
  command: RaftCommand;
  committed: boolean;
  applied: boolean;
  proposerId: string;
  createdTick: number;
  hlc: HLCState;
}

export interface RaftNodeState {
  nodeId: string;
  role: RaftRole;
  currentTerm: number;
  votedFor: string | null;
  leaderId: string | null;
  log: RaftLogEntry[];
  commitIndex: number;
  lastApplied: number;
  nextIndex: Record<string, number>;
  matchIndex: Record<string, number>;
  votesReceived: string[];
  electionDeadlineTick: number;
  electionTimeoutTicks: number;
  heartbeatIntervalTicks: number;
  lastHeartbeatTick: number;
  fencingToken: number;
  leaseExpiresTick: number;
  kvState: Record<string, JsonValue>;
  isPreVotePhase?: boolean;
  preVotesReceived?: string[];
  readIndexQueue?: Array<{
    requestId: string;
    readIndex: number;
    acks: string[];
    clientId: string;
    key: string;
  }>;
}

// ============================================================================
// 5. Sharded Transactional Storage & 2PC
// ============================================================================

export type ShardId = 'Shard-Alpha' | 'Shard-Beta' | 'Shard-Gamma';

export interface AccountState {
  accountId: string;
  shardId: ShardId;
  balance: number;
  version: number;
  lockedByTxId: string | null;
  lastFencingToken: number;
  pendingDelta: number;
  escrowLocked?: number;
}

export type WALOperation =
  | 'DEBIT_PREPARE'
  | 'CREDIT_PREPARE'
  | 'TX_PREPARE'
  | 'TX_COMMIT'
  | 'TX_ABORT'
  | 'COMPENSATE';

export interface WALRecord {
  lsn: number;
  txId: string;
  shardId: ShardId;
  operation: WALOperation;
  accountId: string;
  delta: number;
  fencingToken: number;
  tick: number;
  persisted: boolean;
}

export type TwoPCTxStatus =
  | 'init'
  | 'preparing'
  | 'prepared'
  | 'committing'
  | 'committed'
  | 'aborting'
  | 'aborted'
  | 'uncertain';

export interface TwoPCTransaction {
  txId: string;
  coordinatorId: string;
  fromAccount: string;
  toAccount: string;
  fromShard: ShardId;
  toShard: ShardId;
  amount: number;
  status: TwoPCTxStatus;
  fencingToken: number;
  participantVotes: Partial<Record<ShardId, 'pending' | 'yes' | 'no'>>;
  participantAcks: Partial<Record<ShardId, boolean>>;
  startedTick: number;
  updatedTick: number;
  timeoutTick: number;
  abortReason?: string;
}

export interface ShardState {
  shardId: ShardId;
  leaderNodeId: string;
  replicaNodeIds: string[];
  accounts: Record<string, AccountState>;
  wal: WALRecord[];
  nextLsn: number;
  highestFencingTokenSeen: number;
  /** Active pessimistic account locks: accountId -> txId */
  activeLocks: Record<string, string>;
  preparedTxIds: string[];
  appliedIdempotencyKeys: string[];
  escrowTotal?: number;
}

export interface WaitForEdge {
  waitingTxId: string;
  holdingTxId: string;
  resourceAccountId: string;
  shardId: ShardId;
  sinceTick: number;
}

// ============================================================================
// 6. Conflict-Free Replicated Data Types (OR-Set & PN-Counter)
// ============================================================================

export interface ORSetTag {
  /** Globally unique causal dot identifier, e.g., `${nodeId}:${dot}`. */
  tag: string;
  nodeId: string;
  dot: number;
}

export interface ORSetElement {
  value: string;
  addTags: ORSetTag[];
  tombstones: ORSetTag[];
}

export interface ORSetState {
  /** Map from element value to observed-remove causal tag sets. */
  elements: Record<string, ORSetElement>;
  /** Highest dot counter observed per node. */
  dotClock: Record<string, number>;
}

export interface PNCounterState {
  /** Positive increment vector per node. */
  p: Record<string, number>;
  /** Negative decrement vector per node. */
  n: Record<string, number>;
}

export interface CRDTNodeState {
  nodeId: string;
  orSet: ORSetState;
  pnCounter: PNCounterState;
  gossipGeneration: number;
  lastMergeTick: number;
  pendingDeltaCount: number;
}

// ============================================================================
// 7. Formal Invariant Prover, Linearizability, Shrinking & Monte Carlo Hunting
// ============================================================================

export type InvariantId =
  | 'INV_ELECTION_SAFETY'
  | 'INV_LOG_MATCHING'
  | 'INV_MONETARY_CONSERVATION'
  | 'INV_FENCING_ISOLATION'
  | 'INV_LINEARIZABILITY'
  | 'INV_DEADLOCK_FREEDOM';

export type InvariantStatus = 'holding' | 'violated' | 'not_evaluated';

export interface InvariantViolation {
  id: string;
  invariantId: InvariantId;
  tick: number;
  branchId: string;
  merkleRoot: string;
  severity: 'critical' | 'warning';
  summary: string;
  details: string;
  involvedNodeIds: string[];
  involvedTxIds: string[];
  involvedPacketIds: string[];
  causalChainEventIds: string[];
  hlc?: HLCState;
}

export interface InvariantReport {
  id: InvariantId;
  name: string;
  description: string;
  status: InvariantStatus;
  lastCheckedTick: number;
  checkCount: number;
  violationCount: number;
  latestViolation: InvariantViolation | null;
}

export type LinearizabilityOpKind = 'read' | 'write' | 'cas' | 'transfer';

export interface LinearizabilityOp {
  id: string;
  clientId: string;
  kind: LinearizabilityOpKind;
  key: string;
  invokeTick: number;
  /** Completion tick, or null if still in-flight or client timed out. */
  completeTick: number | null;
  inputValue?: JsonValue;
  outputValue?: JsonValue;
  expectedValue?: JsonValue;
  ok: boolean;
  branchId: string;
  nodeId: string;
}

export interface CounterexampleShrinkResult {
  originalSeed: string;
  targetInvariantId: InvariantId;
  originalFaultCount: number;
  shrunkFaultCount: number;
  originalTicks: number;
  shrunkTicks: number;
  reductionPercent: number;
  rootCauseExplanation: string;
  recommendedFixFlag: keyof ProtocolFlags | null;
  originalSchedule: FaultScheduleItem[];
  minimalSchedule: FaultScheduleItem[];
  removedFaultIds: string[];
  iterations: number;
  durationMs: number;
  reproduced: boolean;
  violation: InvariantViolation | null;
}

export interface MonteCarloSeedResult {
  seed: string;
  ticksExecuted: number;
  faultsInjected: number;
  passed: boolean;
  firstViolationTick: number | null;
  violatedInvariants: InvariantId[];
  violations: InvariantViolation[];
  finalMerkleRoot: string;
  uniqueMerkleStates: number;
  durationMs: number;
}

export interface MonteCarloHuntReport {
  huntId: string;
  presetId?: string;
  totalSeedsTested: number;
  passedCount: number;
  failedCount: number;
  maxTicksPerSeed: number;
  uniqueMerkleStatesDiscovered: number;
  totalTransitions: number;
  protocolFlags: ProtocolFlags;
  startedAtIso: string;
  completedAtIso: string;
  totalDurationMs: number;
  violationsByInvariant: Record<InvariantId, number>;
  failingSeeds: MonteCarloSeedResult[];
  samplePassingSeeds: MonteCarloSeedResult[];
  shrunkCounterexample?: CounterexampleShrinkResult;
}

// ============================================================================
// 8. Multiverse Snapshots, Branching, Capsules & Scenarios
// ============================================================================

export interface ClusterSnapshot {
  snapshotVersion: number;
  branchId: string;
  tick: number;
  globalPhysicalMs: number;
  initialTotalBalance: number;
  prng: PRNGState;
  protocolFlags: ProtocolFlags;
  clocks: Record<string, NodeClockState>;
  network: NetworkTopologyState;
  raftNodes: Record<string, RaftNodeState>;
  shards: Record<ShardId, ShardState>;
  transactions: Record<string, TwoPCTransaction>;
  waitForGraph: WaitForEdge[];
  crdtNodes: Record<string, CRDTNodeState>;
  pendingEvents: DiscreteEvent[];
  eventLog: DiscreteEvent[];
  faultSchedule: FaultScheduleItem[];
  linearizabilityHistory: LinearizabilityOp[];
  invariantReports: Record<InvariantId, InvariantReport>;
  violations: InvariantViolation[];
  /** Canonical Merkle root hash computed over deterministic state excluding merkleRoot/merkleTree. */
  merkleRoot: string;
  /** Optional materialized Merkle tree for inspection/proof UI. */
  merkleTree?: MerkleNode;
}

export type BranchColorAccent = 'cyan' | 'violet' | 'emerald' | 'amber' | 'rose';

export interface UniverseBranch {
  id: string;
  name: string;
  description?: string;
  parentBranchId: string | null;
  forkTick: number;
  headTick: number;
  createdAtTick: number;
  colorAccent: BranchColorAccent;
  headMerkleRoot: string;
  hasViolations: boolean;
  /** Copy-on-Write snapshot history indexed by tick number. */
  snapshotsByTick: Record<number, ClusterSnapshot>;
  /** Sorted ascending list of ticks stored in snapshotsByTick. */
  recordedTicks: number[];
}

export interface ChronosCapsule {
  schemaVersion: '1.0.0';
  capsuleId: string;
  title: string;
  description: string;
  createdAtIso: string;
  seed: string;
  targetTicks: number;
  crc32: string;
  protocolFlags: ProtocolFlags;
  faultSchedule: FaultScheduleItem[];
  initialBalancePerAccount?: number;
  presetId?: string;
  expectedViolations?: InvariantId[];
  expectedFinalMerkleRoot?: string;
}

export type ScenarioCategory =
  | 'consensus'
  | 'transactions'
  | 'crdt'
  | 'fencing'
  | 'clocks';

export type ScenarioDifficulty = 'standard' | 'adversarial' | 'catastrophic';

export interface ScenarioPreset {
  id: string;
  name: string;
  subtitle: string;
  description: string;
  category: ScenarioCategory;
  difficulty: ScenarioDifficulty;
  recommendedSeed: string;
  recommendedTicks: number;
  protocolFlags: ProtocolFlags;
  faultSchedule: FaultScheduleItem[];
  initialTransactions?: Array<{
    triggerTick: number;
    fromAccount: string;
    toAccount: string;
    amount: number;
  }>;
  crdtOperations?: Array<{
    triggerTick: number;
    nodeId: string;
    op: 'orset_add' | 'orset_remove' | 'counter_inc' | 'counter_dec';
    value?: string;
    delta?: number;
  }>;
  expectedInvariantsTested: InvariantId[];
  expectedOutcome: 'violation' | 'safe';
}

// ============================================================================
// 9. Subsystem Interface Contracts for Parallel Modules
// ============================================================================

export interface IDeterministicPRNG {
  nextU64(): bigint;
  nextFloat(): number;
  nextInt(minInclusive: number, maxExclusive: number): number;
  chance(probability: number): boolean;
  pick<T>(items: readonly T[]): T;
  shuffle<T>(items: T[]): T[];
  snapshot(): PRNGState;
}

export interface IMerkleVerifier {
  computeSnapshotMerkleTree(snapshot: ClusterSnapshot): MerkleNode;
  computeSnapshotRoot(snapshot: ClusterSnapshot): string;
  generateInclusionProof(tree: MerkleNode, targetPath: string): MerkleInclusionProof | null;
  verifyInclusionProof(proof: MerkleInclusionProof): boolean;
  diffSnapshots(base: ClusterSnapshot, target: ClusterSnapshot): ClusterStateDiff;
}

export interface IInvariantProver {
  evaluateAll(snapshot: ClusterSnapshot): {
    reports: Record<InvariantId, InvariantReport>;
    newViolations: InvariantViolation[];
  };
  evaluateSingle(snapshot: ClusterSnapshot, invariantId: InvariantId): InvariantViolation | null;
  checkLinearizability(ops: readonly LinearizabilityOp[]): {
    linearizable: boolean;
    reason?: string;
    conflictingOpIds: string[];
  };
}

export interface IMultiverseEngine {
  getActiveBranchId(): string;
  getBranch(branchId: string): UniverseBranch | undefined;
  listBranches(): UniverseBranch[];
  getCurrentSnapshot(): ClusterSnapshot;
  getSnapshotAtTick(branchId: string, tick: number): ClusterSnapshot | undefined;
  resetWithPreset(preset: ScenarioPreset, seedOverride?: string): ClusterSnapshot;
  setProtocolFlags(flags: Partial<ProtocolFlags>): ClusterSnapshot;
  stepTick(count?: number): ClusterSnapshot;
  stepUntilViolation(maxTicks: number): {
    snapshot: ClusterSnapshot;
    violation: InvariantViolation | null;
  };
  timeTravelToTick(branchId: string, tick: number): ClusterSnapshot;
  forkBranch(params: {
    sourceBranchId: string;
    forkTick: number;
    newBranchName: string;
    colorAccent?: BranchColorAccent;
    patchedFlags?: Partial<ProtocolFlags>;
    additionalFaults?: FaultScheduleItem[];
  }): UniverseBranch;
  injectFault(action: FaultAction, description?: string): ClusterSnapshot;
  scheduleFault(item: FaultScheduleItem): void;
  exportCapsule(title?: string, description?: string): ChronosCapsule;
  importCapsule(capsule: ChronosCapsule): ClusterSnapshot;
}

export interface IMonteCarloHunter {
  runHunt(options: {
    seeds: string[];
    maxTicksPerSeed: number;
    protocolFlags: ProtocolFlags;
    faultDensity?: number;
    presetId?: string;
  }): MonteCarloHuntReport;
  shrinkCounterexample(options: {
    seed: string;
    maxTicks: number;
    protocolFlags: ProtocolFlags;
    faultSchedule: FaultScheduleItem[];
    targetInvariantId: InvariantId;
  }): CounterexampleShrinkResult;
}
