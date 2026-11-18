/**
 * Chronos Multiverse — Classic Adversarial & Chaos Scenario Presets
 *
 * Pure deterministic scenario definitions driving Raft consensus, sharded 2PC,
 * fencing tokens, Hybrid Logical Clocks, and OR-Set/PN-Counter CRDT gossip.
 */

import type {
  FaultAction,
  FaultScheduleItem,
  ProtocolFlags,
  ScenarioPreset,
} from '../core/types';

export const DEFAULT_SAFE_PROTOCOL_FLAGS: ProtocolFlags = {
  allowSplitBrainVoting: false,
  disableFencingTokens: false,
  disableWalRecovery: false,
  allowNonAtomicTransfer: false,
  allowOutOfOrderApply: false,
  disable2PCDurableLog: false,
  allowStaleRead: false,
  enablePreVote: true,
  enableIdempotencyKeys: true,
  enableDeadlockDetector: true,
};

function makeProtocolFlags(overrides: Partial<ProtocolFlags>): ProtocolFlags {
  return {
    ...DEFAULT_SAFE_PROTOCOL_FLAGS,
    ...overrides,
  };
}

function makeFault(
  id: string,
  triggerTick: number,
  description: string,
  action: FaultAction
): FaultScheduleItem {
  return {
    id,
    triggerTick,
    applied: false,
    description,
    action,
  };
}

export const SCENARIO_PRESETS: ScenarioPreset[] = [
  // ==========================================================================
  // 1. The Zombie Leader Split-Brain Paradox (Expected Violation)
  // ==========================================================================
  {
    id: 'zombie-leader-paradox',
    name: 'The Zombie Leader Split-Brain Paradox',
    subtitle: 'Unfenced Term-1 Zombie Leader overwrites shard state after Term-2 quorum takeover',
    description:
      'Demonstrates the Martin Kleppmann fencing-token paradox. Leader node-1 is elected in Term 1 ' +
      '(fencingToken=1) and initiates a cross-shard transfer over a degraded slow link before being ' +
      'isolated. The majority partition elects a Term-2 leader (fencingToken>=2) and commits a ' +
      'newer settlement on Shard-Alpha. With disableFencingTokens=true, delayed and zombie writes ' +
      'from node-1 (fencingToken=1) slip past storage validation, triggering INV_FENCING_ISOLATION ' +
      '(and INV_MONETARY_CONSERVATION). Fork a parallel universe with Fencing Tokens enabled to cure it.',
    category: 'fencing',
    difficulty: 'catastrophic',
    recommendedSeed: 'chronos-zombie-paradox-01',
    recommendedTicks: 110,
    protocolFlags: makeProtocolFlags({
      disableFencingTokens: true,
      enablePreVote: true,
      enableIdempotencyKeys: true,
      enableDeadlockDetector: true,
    }),
    faultSchedule: [
      makeFault(
        'zlp-1-baseline-tx',
        22,
        'Term-1 leader executes baseline settlement Alpha -> Beta (10,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-1',
          toAccount: 'acct-beta-1',
          amount: 10_000,
        }
      ),
      makeFault(
        'zlp-2-degrade-beta-link',
        28,
        'Induce 44-tick tail delay on node-1 -> node-2 before isolation',
        {
          type: 'LINK_DEGRADE',
          from: 'node-1',
          to: 'node-2',
          latencyTicks: 44,
          jitterTicks: 0,
        }
      ),
      makeFault(
        'zlp-3-degrade-gamma-link',
        28,
        'Induce 44-tick tail delay on node-1 -> node-3 before isolation',
        {
          type: 'LINK_DEGRADE',
          from: 'node-1',
          to: 'node-3',
          latencyTicks: 44,
          jitterTicks: 0,
        }
      ),
      makeFault(
        'zlp-4-inflight-stale-tx',
        29,
        'Term-1 leader emits 2PC transfer (50,000) delayed in flight prior to partition',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-1',
          toAccount: 'acct-beta-1',
          amount: 50_000,
        }
      ),
      makeFault(
        'zlp-5-isolate-leader',
        30,
        'Isolate Term-1 leader node-1 from quorum {node-2, node-3, node-4, node-5}',
        {
          type: 'PARTITION_ISOLATE',
          targetNodeId: 'node-1',
          label: 'Zombie Leader Partition',
        }
      ),
      makeFault(
        'zlp-6-quorum-tx',
        56,
        'New Term-2 majority leader commits settlement Alpha -> Gamma (20,000) with higher fencing token',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-1',
          toAccount: 'acct-gamma-1',
          amount: 20_000,
        }
      ),
      makeFault(
        'zlp-7-zombie-write',
        68,
        'Stale Term-1 Zombie Leader node-1 issues unfenced Raft/WAL write after Term-2 commit',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'settlement-epoch',
          value: 'zombie-term1-stale-overwrite',
          clientId: 'zombie:node-1',
        }
      ),
      makeFault(
        'zlp-8-heal-link-beta',
        72,
        'Heal node-1 -> node-2 link prior to delayed packet landing',
        {
          type: 'LINK_HEAL',
          from: 'node-1',
          to: 'node-2',
        }
      ),
      makeFault(
        'zlp-9-heal-link-gamma',
        72,
        'Heal node-1 -> node-3 link prior to delayed packet landing',
        {
          type: 'LINK_HEAL',
          from: 'node-1',
          to: 'node-3',
        }
      ),
      makeFault(
        'zlp-10-heal-partition',
        74,
        'Heal partition on node-1 after stale zombie mutation',
        {
          type: 'PARTITION_HEAL',
          targetNodeIds: ['node-1'],
        }
      ),
    ],
    expectedInvariantsTested: [
      'INV_FENCING_ISOLATION',
      'INV_MONETARY_CONSERVATION',
      'INV_ELECTION_SAFETY',
    ],
    expectedOutcome: 'violation',
  },

  // ==========================================================================
  // 2. Asymmetric Triangle Partition & Term Inflation
  // ==========================================================================
  {
    id: 'asymmetric-triangle-partition',
    name: 'Asymmetric Triangle Partition & Term Inflation',
    subtitle: 'One-way reachability (A->B->C, C-|->A) with Pre-Vote disabled causes term storm',
    description:
      'Creates a non-transitive asymmetric network partition where majority nodes {node-3, node-4, node-5} ' +
      'cannot deliver AppendEntries heartbeats to {node-1, node-2}, while {node-1, node-2} can still reach ' +
      'the majority with RequestVote RPCs, combined with triangle link degradation (node-1->node-2->node-3, ' +
      'node-3-|->node-1). With enablePreVote=false, isolated nodes repeatedly bump terms and depose the active ' +
      'leader. Raft safety invariants (Election Safety & Log Matching) still hold until partition heal.',
    category: 'consensus',
    difficulty: 'adversarial',
    recommendedSeed: 'chronos-triangle-storm-02',
    recommendedTicks: 130,
    protocolFlags: makeProtocolFlags({
      enablePreVote: false,
      enableIdempotencyKeys: true,
      enableDeadlockDetector: true,
    }),
    faultSchedule: [
      makeFault(
        'atp-1-initial-write',
        20,
        'Commit baseline Raft KV entry before asymmetric triangle partition',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'cluster-epoch',
          value: 'epoch-1-healthy',
          clientId: 'client-ops',
        }
      ),
      makeFault(
        'atp-2-initial-read',
        26,
        'ReadIndex quorum-verified read of cluster-epoch',
        {
          type: 'CLIENT_RAFT_READ',
          key: 'cluster-epoch',
          clientId: 'client-ops',
        }
      ),
      makeFault(
        'atp-3-asymmetric-split',
        32,
        'Asymmetric split: {node-3,4,5} -> {node-1,2} blocked; reverse RequestVote path open',
        {
          type: 'PARTITION_SPLIT',
          groupA: ['node-3', 'node-4', 'node-5'],
          groupB: ['node-1', 'node-2'],
          asymmetric: true,
        }
      ),
      makeFault(
        'atp-4-triangle-degrade-23',
        32,
        'Degrade node-2 -> node-3 link (25% loss, 4-tick latency)',
        {
          type: 'LINK_DEGRADE',
          from: 'node-2',
          to: 'node-3',
          latencyTicks: 4,
          jitterTicks: 1,
          dropRate: 0.25,
        }
      ),
      makeFault(
        'atp-5-triangle-cut-31',
        32,
        'Drop 100% of packets on node-3 -> node-1 triangle edge',
        {
          type: 'LINK_DEGRADE',
          from: 'node-3',
          to: 'node-1',
          dropRate: 1.0,
          latencyTicks: 8,
        }
      ),
      makeFault(
        'atp-6-storm-write',
        54,
        'Submit Raft write during asymmetric term-inflation storm',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'cluster-epoch',
          value: 'epoch-2-during-storm',
          clientId: 'client-ops',
        }
      ),
      makeFault(
        'atp-7-heal-partition',
        86,
        'Heal asymmetric partition and restore symmetric mesh',
        {
          type: 'PARTITION_HEAL',
        }
      ),
      makeFault(
        'atp-8-heal-link-23',
        86,
        'Heal degraded link node-2 -> node-3',
        {
          type: 'LINK_HEAL',
          from: 'node-2',
          to: 'node-3',
        }
      ),
      makeFault(
        'atp-9-heal-link-31',
        86,
        'Heal blocked link node-3 -> node-1',
        {
          type: 'LINK_HEAL',
          from: 'node-3',
          to: 'node-1',
        }
      ),
      makeFault(
        'atp-10-postheal-write',
        104,
        'Commit post-heal Raft KV update after term stabilization',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'cluster-epoch',
          value: 'epoch-3-converged',
          clientId: 'client-ops',
        }
      ),
      makeFault(
        'atp-11-postheal-read',
        118,
        'Linearizable ReadIndex verification after cluster convergence',
        {
          type: 'CLIENT_RAFT_READ',
          key: 'cluster-epoch',
          clientId: 'client-ops',
        }
      ),
    ],
    expectedInvariantsTested: [
      'INV_ELECTION_SAFETY',
      'INV_LOG_MATCHING',
      'INV_LINEARIZABILITY',
    ],
    expectedOutcome: 'safe',
  },

  // ==========================================================================
  // 3. Cross-Shard 2PC Deadlock & Coordinator Crash
  // ==========================================================================
  {
    id: 'cross-shard-2pc-deadlock',
    name: 'Cross-Shard 2PC Deadlock & Coordinator Crash',
    subtitle: 'Concurrent Alpha->Beta and Beta->Alpha transfers form Wait-For cycle + crash recovery',
    description:
      'Schedules opposing cross-shard 2PC transfers T1 (acct-alpha-1 -> acct-beta-1) and T2 ' +
      '(acct-beta-1 -> acct-alpha-1) under asymmetric link latency so T1 locks Shard-Alpha while T2 ' +
      'locks Shard-Beta, creating a circular Wait-For Graph deadlock. With enableDeadlockDetector=true ' +
      'and disableWalRecovery=false, the detector aborts the youngest victim before liveness threshold ' +
      'expiry and WAL crash recovery preserves exact 1,000,000 monetary conservation.',
    category: 'transactions',
    difficulty: 'adversarial',
    recommendedSeed: 'chronos-2pc-deadlock-03',
    recommendedTicks: 120,
    protocolFlags: makeProtocolFlags({
      enableDeadlockDetector: true,
      disableWalRecovery: false,
      enablePreVote: true,
      enableIdempotencyKeys: true,
    }),
    faultSchedule: [
      makeFault(
        'csd-1-skew-beta-latency',
        22,
        'Delay node-1 -> node-2 (Shard-Beta) by 8 ticks so T1 acquires Alpha before Beta',
        {
          type: 'LINK_DEGRADE',
          from: 'node-1',
          to: 'node-2',
          latencyTicks: 8,
          jitterTicks: 0,
        }
      ),
      makeFault(
        'csd-2-transfer-t1',
        24,
        'Start T1: cross-shard 2PC transfer acct-alpha-1 -> acct-beta-1 (35,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-1',
          toAccount: 'acct-beta-1',
          amount: 35_000,
        }
      ),
      makeFault(
        'csd-3-heal-beta-latency',
        25,
        'Restore fast node-1 -> node-2 link so T2 races ahead on Shard-Beta',
        {
          type: 'LINK_HEAL',
          from: 'node-1',
          to: 'node-2',
        }
      ),
      makeFault(
        'csd-4-transfer-t2',
        26,
        'Start T2: opposing cross-shard 2PC transfer acct-beta-1 -> acct-alpha-1 (25,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-beta-1',
          toAccount: 'acct-alpha-1',
          amount: 25_000,
        }
      ),
      makeFault(
        'csd-5-crash-node2',
        44,
        'Crash node-2 (Shard-Beta leader) during post-deadlock settlement window',
        {
          type: 'NODE_CRASH',
          nodeId: 'node-2',
        }
      ),
      makeFault(
        'csd-6-recover-node2',
        62,
        'Recover node-2 and replay durable 2PC Write-Ahead Log',
        {
          type: 'NODE_RECOVER',
          nodeId: 'node-2',
        }
      ),
      makeFault(
        'csd-7-postrecovery-tx',
        82,
        'Execute post-recovery transfer acct-beta-2 -> acct-gamma-1 (12,500)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-beta-2',
          toAccount: 'acct-gamma-1',
          amount: 12_500,
        }
      ),
    ],
    expectedInvariantsTested: [
      'INV_DEADLOCK_FREEDOM',
      'INV_MONETARY_CONSERVATION',
      'INV_FENCING_ISOLATION',
    ],
    expectedOutcome: 'safe',
  },

  // ==========================================================================
  // 4. Extreme Physical Clock Drift (+500ms / -5000ms Skew) vs HLC
  // ==========================================================================
  {
    id: 'extreme-clock-skew-hlc',
    name: 'Extreme Physical Clock Drift (+500ms / -5000ms Skew) vs HLC',
    subtitle: 'Backward -5000ms and forward +500ms clock jumps neutralized by Hybrid Logical Clocks',
    description:
      'Injects massive physical NTP regressions (-5000ms on node-2 and leader node-1) alongside forward ' +
      '+500ms jumps and fast crystal drift (1.15x/1.20x) on node-4 and node-3 while executing concurrent ' +
      'Raft writes, ReadIndex reads, and cross-shard 2PC transfers. Proves Hybrid Logical Clocks remain ' +
      'strictly monotonic and preserve causal happens-before order without breaking linearizability.',
    category: 'clocks',
    difficulty: 'adversarial',
    recommendedSeed: 'chronos-hlc-skew-04',
    recommendedTicks: 110,
    protocolFlags: makeProtocolFlags({
      enablePreVote: true,
      enableIdempotencyKeys: true,
      enableDeadlockDetector: true,
    }),
    faultSchedule: [
      makeFault(
        'hlc-1-baseline-write',
        18,
        'Write baseline causal-version before clock drift',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'causal-version',
          value: 'v1-baseline',
          clientId: 'client-hlc',
        }
      ),
      makeFault(
        'hlc-2-skew-node2-neg5s',
        24,
        'Inject -5000ms backward physical clock jump + 0.90x drift on node-2',
        {
          type: 'CLOCK_SKEW',
          nodeId: 'node-2',
          skewOffsetMs: -5000,
          driftRate: 0.9,
        }
      ),
      makeFault(
        'hlc-3-skew-node4-pos500ms',
        28,
        'Inject +500ms forward physical clock jump + 1.15x fast drift on node-4',
        {
          type: 'CLOCK_SKEW',
          nodeId: 'node-4',
          skewOffsetMs: 500,
          driftRate: 1.15,
        }
      ),
      makeFault(
        'hlc-4-write-under-skew',
        34,
        'Write causal-version=v2-under-skew across skewed quorum',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'causal-version',
          value: 'v2-under-skew',
          clientId: 'client-hlc',
        }
      ),
      makeFault(
        'hlc-5-skewed-transfer',
        40,
        'Execute cross-shard transfer acct-alpha-1 -> acct-gamma-1 (18,000) under clock skew',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-1',
          toAccount: 'acct-gamma-1',
          amount: 18_000,
        }
      ),
      makeFault(
        'hlc-6-skew-node1-neg5s',
        48,
        'Inject -5000ms backward physical clock jump directly on node-1',
        {
          type: 'CLOCK_SKEW',
          nodeId: 'node-1',
          skewOffsetMs: -5000,
          driftRate: 0.85,
        }
      ),
      makeFault(
        'hlc-7-skew-node3-pos500ms',
        54,
        'Inject +500ms forward skew + 1.20x drift on node-3',
        {
          type: 'CLOCK_SKEW',
          nodeId: 'node-3',
          skewOffsetMs: 500,
          driftRate: 1.2,
        }
      ),
      makeFault(
        'hlc-8-write-monotonic',
        60,
        'Write causal-version=v3-monotonic-hlc after leader -5000ms jump',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'causal-version',
          value: 'v3-monotonic-hlc',
          clientId: 'client-hlc',
        }
      ),
      makeFault(
        'hlc-9-read-verify',
        72,
        'Linearizable read verifying v3-monotonic-hlc',
        {
          type: 'CLIENT_RAFT_READ',
          key: 'causal-version',
          clientId: 'client-hlc',
        }
      ),
      makeFault(
        'hlc-10-reset-node1',
        82,
        'Reset physical clock drift on node-1',
        { type: 'CLOCK_RESET', nodeId: 'node-1' }
      ),
      makeFault(
        'hlc-11-reset-node2',
        82,
        'Reset physical clock drift on node-2',
        { type: 'CLOCK_RESET', nodeId: 'node-2' }
      ),
      makeFault(
        'hlc-12-reset-node3',
        82,
        'Reset physical clock drift on node-3',
        { type: 'CLOCK_RESET', nodeId: 'node-3' }
      ),
      makeFault(
        'hlc-13-reset-node4',
        82,
        'Reset physical clock drift on node-4',
        { type: 'CLOCK_RESET', nodeId: 'node-4' }
      ),
      makeFault(
        'hlc-14-final-transfer',
        92,
        'Post-NTP resync transfer acct-gamma-1 -> acct-beta-2 (8,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-gamma-1',
          toAccount: 'acct-beta-2',
          amount: 8_000,
        }
      ),
      makeFault(
        'hlc-15-final-read',
        102,
        'Final linearizable read verification',
        {
          type: 'CLIENT_RAFT_READ',
          key: 'causal-version',
          clientId: 'client-hlc',
        }
      ),
    ],
    expectedInvariantsTested: [
      'INV_LINEARIZABILITY',
      'INV_LOG_MATCHING',
      'INV_MONETARY_CONSERVATION',
    ],
    expectedOutcome: 'safe',
  },

  // ==========================================================================
  // 5. High-Frequency Financial Settlement Chaos
  // ==========================================================================
  {
    id: 'high-freq-settlement-chaos',
    name: 'High-Frequency Financial Settlement Chaos',
    subtitle: 'Burst 2PC transfers + OR-Set/PN-Counter CRDT risk telemetry under 25% packet duplication',
    description:
      'Subjects the cluster to rapid multi-shard 2PC settlements alongside concurrent OR-Set risk-flag ' +
      'mutations and PN-Counter settlement metrics while mesh links suffer packet loss (12%), ' +
      'duplication (25%), and reordering (20%), followed by a temporary partition and full heal. ' +
      'Validates idempotency deduplication, exact 1,000,000 monetary conservation, and eventual CRDT convergence.',
    category: 'crdt',
    difficulty: 'catastrophic',
    recommendedSeed: 'chronos-settlement-chaos-05',
    recommendedTicks: 140,
    protocolFlags: makeProtocolFlags({
      enableIdempotencyKeys: true,
      enablePreVote: true,
      enableDeadlockDetector: true,
    }),
    faultSchedule: [
      makeFault(
        'hfc-1-crdt-add-aml',
        18,
        'CRDT OR-Set add "aml-watch" on node-1',
        { type: 'CRDT_OP', nodeId: 'node-1', op: 'orset_add', value: 'aml-watch' }
      ),
      makeFault(
        'hfc-2-crdt-add-sanction',
        18,
        'CRDT OR-Set add "sanction-screen" on node-2',
        { type: 'CRDT_OP', nodeId: 'node-2', op: 'orset_add', value: 'sanction-screen' }
      ),
      makeFault(
        'hfc-3-crdt-inc-n3',
        18,
        'CRDT PN-Counter +5 settlement count on node-3',
        { type: 'CRDT_OP', nodeId: 'node-3', op: 'counter_inc', delta: 5 }
      ),
      makeFault(
        'hfc-4-degrade-12',
        22,
        'Degrade node-1 -> node-2 (25% duplicate, 12% drop, 20% reorder)',
        {
          type: 'LINK_DEGRADE',
          from: 'node-1',
          to: 'node-2',
          dropRate: 0.12,
          duplicateRate: 0.25,
          reorderRate: 0.2,
          jitterTicks: 2,
        }
      ),
      makeFault(
        'hfc-5-degrade-21',
        22,
        'Degrade node-2 -> node-1 (25% duplicate, 12% drop, 20% reorder)',
        {
          type: 'LINK_DEGRADE',
          from: 'node-2',
          to: 'node-1',
          dropRate: 0.12,
          duplicateRate: 0.25,
          reorderRate: 0.2,
          jitterTicks: 2,
        }
      ),
      makeFault(
        'hfc-6-degrade-23',
        22,
        'Degrade node-2 -> node-3 (25% duplicate, 12% drop, 20% reorder)',
        {
          type: 'LINK_DEGRADE',
          from: 'node-2',
          to: 'node-3',
          dropRate: 0.12,
          duplicateRate: 0.25,
          reorderRate: 0.2,
          jitterTicks: 2,
        }
      ),
      makeFault(
        'hfc-7-degrade-32',
        22,
        'Degrade node-3 -> node-2 (25% duplicate, 12% drop, 20% reorder)',
        {
          type: 'LINK_DEGRADE',
          from: 'node-3',
          to: 'node-2',
          dropRate: 0.12,
          duplicateRate: 0.25,
          reorderRate: 0.2,
          jitterTicks: 2,
        }
      ),
      makeFault(
        'hfc-8-tx-alpha-beta',
        25,
        'Burst transfer #1: acct-alpha-1 -> acct-beta-1 (15,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-1',
          toAccount: 'acct-beta-1',
          amount: 15_000,
        }
      ),
      makeFault(
        'hfc-9-tx-beta-gamma',
        28,
        'Burst transfer #2: acct-beta-2 -> acct-gamma-1 (22,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-beta-2',
          toAccount: 'acct-gamma-1',
          amount: 22_000,
        }
      ),
      makeFault(
        'hfc-10-crdt-add-velocity',
        31,
        'CRDT OR-Set add "velocity-alert" on node-4',
        { type: 'CRDT_OP', nodeId: 'node-4', op: 'orset_add', value: 'velocity-alert' }
      ),
      makeFault(
        'hfc-11-tx-gamma-alpha',
        33,
        'Burst transfer #3: acct-gamma-2 -> acct-alpha-2 (11,500)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-gamma-2',
          toAccount: 'acct-alpha-2',
          amount: 11_500,
        }
      ),
      makeFault(
        'hfc-12-crdt-rm-aml',
        36,
        'CRDT OR-Set remove "aml-watch" on node-1',
        { type: 'CRDT_OP', nodeId: 'node-1', op: 'orset_remove', value: 'aml-watch' }
      ),
      makeFault(
        'hfc-13-crdt-inc-n5',
        36,
        'CRDT PN-Counter +3 settlement count on node-5',
        { type: 'CRDT_OP', nodeId: 'node-5', op: 'counter_inc', delta: 3 }
      ),
      makeFault(
        'hfc-14-tx-alpha2-beta2',
        40,
        'Burst transfer #4: acct-alpha-2 -> acct-beta-2 (9,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-alpha-2',
          toAccount: 'acct-beta-2',
          amount: 9_000,
        }
      ),
      makeFault(
        'hfc-15-partition-split',
        46,
        'Symmetric partition {node-1, node-2} | {node-3, node-4, node-5}',
        {
          type: 'PARTITION_SPLIT',
          groupA: ['node-1', 'node-2'],
          groupB: ['node-3', 'node-4', 'node-5'],
          asymmetric: false,
        }
      ),
      makeFault(
        'hfc-16-crdt-west-add',
        50,
        'Partition minority CRDT OR-Set add "partition-flag-west" on node-1',
        { type: 'CRDT_OP', nodeId: 'node-1', op: 'orset_add', value: 'partition-flag-west' }
      ),
      makeFault(
        'hfc-17-crdt-west-inc',
        50,
        'Partition minority CRDT PN-Counter +4 on node-1',
        { type: 'CRDT_OP', nodeId: 'node-1', op: 'counter_inc', delta: 4 }
      ),
      makeFault(
        'hfc-18-crdt-east-add',
        54,
        'Partition majority CRDT OR-Set add "partition-flag-east" on node-4',
        { type: 'CRDT_OP', nodeId: 'node-4', op: 'orset_add', value: 'partition-flag-east' }
      ),
      makeFault(
        'hfc-19-crdt-east-dec',
        54,
        'Partition majority CRDT PN-Counter -2 on node-4',
        { type: 'CRDT_OP', nodeId: 'node-4', op: 'counter_dec', delta: 2 }
      ),
      makeFault(
        'hfc-20-majority-local-tx',
        58,
        'Majority partition intra-Gamma transfer acct-gamma-1 -> acct-gamma-2 (7,500)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-gamma-1',
          toAccount: 'acct-gamma-2',
          amount: 7_500,
        }
      ),
      makeFault(
        'hfc-21-heal-partition',
        72,
        'Heal partition split for anti-entropy CRDT gossip convergence',
        { type: 'PARTITION_HEAL' }
      ),
      makeFault(
        'hfc-22-heal-12',
        72,
        'Heal degraded link node-1 -> node-2',
        { type: 'LINK_HEAL', from: 'node-1', to: 'node-2' }
      ),
      makeFault(
        'hfc-23-heal-21',
        72,
        'Heal degraded link node-2 -> node-1',
        { type: 'LINK_HEAL', from: 'node-2', to: 'node-1' }
      ),
      makeFault(
        'hfc-24-heal-23',
        72,
        'Heal degraded link node-2 -> node-3',
        { type: 'LINK_HEAL', from: 'node-2', to: 'node-3' }
      ),
      makeFault(
        'hfc-25-heal-32',
        72,
        'Heal degraded link node-3 -> node-2',
        { type: 'LINK_HEAL', from: 'node-3', to: 'node-2' }
      ),
      makeFault(
        'hfc-26-postheal-tx',
        84,
        'Post-heal settlement acct-beta-1 -> acct-gamma-2 (14,000)',
        {
          type: 'INJECT_TRANSFER',
          fromAccount: 'acct-beta-1',
          toAccount: 'acct-gamma-2',
          amount: 14_000,
        }
      ),
      makeFault(
        'hfc-27-postheal-crdt',
        86,
        'Post-heal CRDT PN-Counter +1 on node-2',
        { type: 'CRDT_OP', nodeId: 'node-2', op: 'counter_inc', delta: 1 }
      ),
      makeFault(
        'hfc-28-batch-write',
        98,
        'Commit Raft settlement-batch marker after chaos reconciliation',
        {
          type: 'CLIENT_RAFT_WRITE',
          key: 'settlement-batch',
          value: 'batch-reconciled',
          clientId: 'clearing-house',
        }
      ),
      makeFault(
        'hfc-29-batch-read',
        114,
        'Linearizable read verification of settlement-batch',
        {
          type: 'CLIENT_RAFT_READ',
          key: 'settlement-batch',
          clientId: 'clearing-house',
        }
      ),
    ],
    expectedInvariantsTested: [
      'INV_MONETARY_CONSERVATION',
      'INV_DEADLOCK_FREEDOM',
      'INV_LOG_MATCHING',
      'INV_ELECTION_SAFETY',
    ],
    expectedOutcome: 'safe',
  },
];

export function getScenarioPreset(id: string): ScenarioPreset {
  const found = SCENARIO_PRESETS.find((preset) => preset.id === id);
  if (found === undefined) {
    const available = SCENARIO_PRESETS.map((p) => p.id).join(', ');
    throw new Error(`Unknown scenario preset "${id}". Available presets: ${available}`);
  }
  return found;
}
