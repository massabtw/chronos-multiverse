'use client';

import React, { useMemo, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  Bug,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Clock,
  Coins,
  FlaskConical,
  GitFork,
  Lock,
  Play,
  RefreshCw,
  Scissors,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  Wrench,
  XCircle,
} from 'lucide-react';
import type {
  ClusterSnapshot,
  CounterexampleShrinkResult,
  InvariantId,
  InvariantReport,
  InvariantViolation,
  MonteCarloHuntReport,
  MonteCarloSeedResult,
  ProtocolFlags,
  ShardId,
  UniverseBranch,
  WaitForEdge,
} from '../core/types';

export interface FormalProverPanelProps {
  snapshot: ClusterSnapshot;
  activeBranch: UniverseBranch;
  onToggleProtocolFlag: (flag: keyof ProtocolFlags, value: boolean) => void;
  onForkAtCurrentTick: (params?: {
    name?: string;
    patchedFlags?: Partial<ProtocolFlags>;
    healPartitions?: boolean;
  }) => void;
  onRunMonteCarloHunt: (seedCount: number) => void;
  onRunShrinker: () => void;
  onSelectBrokenSeed: (seedResult: MonteCarloSeedResult) => void;
  onSeekTick: (tick: number) => void;
  huntReport: MonteCarloHuntReport | null;
  shrinkResult: CounterexampleShrinkResult | null;
  isHunting?: boolean;
  isShrinking?: boolean;
}

interface InvariantSpec {
  id: InvariantId;
  name: string;
  temporalOperator: '□' | '◇';
  propertyKind: 'Safety' | 'Liveness';
  description: string;
}

const INVARIANT_SPECS: readonly InvariantSpec[] = [
  {
    id: 'INV_ELECTION_SAFETY',
    name: 'Election Safety',
    temporalOperator: '□',
    propertyKind: 'Safety',
    description: 'At most one Raft leader may exist or propose entries in any given term.',
  },
  {
    id: 'INV_LOG_MATCHING',
    name: 'Log Matching',
    temporalOperator: '□',
    propertyKind: 'Safety',
    description:
      'If two Raft logs share an index and term, their entire prefixes through that index match.',
  },
  {
    id: 'INV_MONETARY_CONSERVATION',
    name: 'Monetary Conservation',
    temporalOperator: '□',
    propertyKind: 'Safety',
    description:
      'Total liquid balance plus locked escrow across all shards must equal initialTotalBalance.',
  },
  {
    id: 'INV_FENCING_ISOLATION',
    name: 'Fencing Isolation',
    temporalOperator: '□',
    propertyKind: 'Safety',
    description:
      'Storage shards must reject mutations carrying a fencing token older than the observed watermark.',
  },
  {
    id: 'INV_LINEARIZABILITY',
    name: 'Linearizability',
    temporalOperator: '□',
    propertyKind: 'Safety',
    description:
      'Every completed read, write, and CAS operation admits a real-time consistent sequential history.',
  },
  {
    id: 'INV_DEADLOCK_FREEDOM',
    name: 'Deadlock Freedom',
    temporalOperator: '◇',
    propertyKind: 'Liveness',
    description:
      'Distributed Wait-For Graph must resolve circular lock dependencies before liveness expiration.',
  },
];

interface SafeguardToggleSpec {
  id: string;
  label: string;
  flag: keyof ProtocolFlags;
  inverted: boolean;
  explanation: string;
}

const SAFEGUARD_TOGGLES: readonly SafeguardToggleSpec[] = [
  {
    id: 'fencing',
    label: 'Fencing Tokens',
    flag: 'disableFencingTokens',
    inverted: true,
    explanation:
      'Storage shards reject stale Zombie Leader writes whose monotonic fencing token precedes the latest leader token.',
  },
  {
    id: 'prevote',
    label: 'Pre-Vote',
    flag: 'enablePreVote',
    inverted: false,
    explanation:
      'Partitioned followers verify quorum reachability before incrementing Raft terms and causing term-inflation storms.',
  },
  {
    id: 'readindex',
    label: 'ReadIndex Quorum',
    flag: 'allowStaleRead',
    inverted: true,
    explanation:
      'Leaders confirm quorum authority on reads instead of serving stale unverified follower or expired-lease state.',
  },
  {
    id: 'idempotency',
    label: 'Idempotency Keys',
    flag: 'enableIdempotencyKeys',
    inverted: false,
    explanation:
      'Deduplicates retried or duplicated 2PC prepares and client transfers so duplicates cannot double-debit accounts.',
  },
  {
    id: 'deadlock',
    label: 'Wait-For Deadlock Detector',
    flag: 'enableDeadlockDetector',
    inverted: false,
    explanation:
      'Runs distributed Wait-For Graph cycle detection and deterministically aborts the youngest lock contender.',
  },
];

interface AdversarialToggleSpec {
  flag: keyof ProtocolFlags;
  label: string;
  explanation: string;
}

const ADVERSARIAL_BUG_TOGGLES: readonly AdversarialToggleSpec[] = [
  {
    flag: 'allowSplitBrainVoting',
    label: 'Allow Split-Brain Voting',
    explanation: 'Lets followers cast multiple votes in the same Raft term, risking dual leaders.',
  },
  {
    flag: 'disableWalRecovery',
    label: 'Disable WAL Recovery',
    explanation: 'Skips Write-Ahead Log replay for prepared 2PC transactions after crash recovery.',
  },
  {
    flag: 'allowNonAtomicTransfer',
    label: 'Allow Non-Atomic Transfer',
    explanation: 'Executes cross-shard debit and credit without atomic 2PC guarantees.',
  },
  {
    flag: 'allowOutOfOrderApply',
    label: 'Allow Out-of-Order Apply',
    explanation: 'Applies uncommitted or out-of-order Raft log entries directly to the state machine.',
  },
  {
    flag: 'disable2PCDurableLog',
    label: 'Disable 2PC Durable Log',
    explanation: 'Drops coordinator commit/abort decision records across crash recovery.',
  },
];

const SEED_COUNT_PRESETS = [20, 40, 100] as const;

interface ShardSupplySummary {
  shardId: ShardId;
  balance: number;
  escrow: number;
}

interface MonetarySupplyMetrics {
  totalBalance: number;
  totalEscrow: number;
  totalAccounted: number;
  expectedTotal: number;
  delta: number;
  hasNegative: boolean;
  perShard: ShardSupplySummary[];
}

function computeSupplyMetrics(snapshot: ClusterSnapshot): MonetarySupplyMetrics {
  const canonical: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
  const extra = (Object.keys(snapshot.shards) as ShardId[]).filter((s) => !canonical.includes(s));
  const shardOrder: ShardId[] = [...canonical, ...extra.sort()];

  let totalBalance = 0;
  let totalEscrow = 0;
  let hasNegative = false;
  const perShard: ShardSupplySummary[] = [];

  for (const shardId of shardOrder) {
    const shard = snapshot.shards[shardId];
    if (!shard) {
      continue;
    }
    let shardBalance = 0;
    let shardEscrow = 0;
    for (const acct of Object.values(shard.accounts)) {
      const escrow = acct.escrowLocked ?? 0;
      if (acct.balance < 0 || escrow < 0) {
        hasNegative = true;
      }
      shardBalance += acct.balance;
      shardEscrow += escrow;
    }
    totalBalance += shardBalance;
    totalEscrow += shardEscrow;
    perShard.push({ shardId, balance: shardBalance, escrow: shardEscrow });
  }

  const totalAccounted = totalBalance + totalEscrow;
  const expectedTotal = snapshot.initialTotalBalance;
  const delta = totalAccounted - expectedTotal;

  return {
    totalBalance,
    totalEscrow,
    totalAccounted,
    expectedTotal,
    delta,
    hasNegative,
    perShard,
  };
}

function detectWaitForCycles(edges: readonly WaitForEdge[]): {
  hasCycle: boolean;
  cycleTxIds: Set<string>;
} {
  if (edges.length === 0) {
    return { hasCycle: false, cycleTxIds: new Set<string>() };
  }

  const adj = new Map<string, string[]>();
  const nodes = new Set<string>();
  for (const edge of edges) {
    nodes.add(edge.waitingTxId);
    nodes.add(edge.holdingTxId);
    const list = adj.get(edge.waitingTxId) ?? [];
    list.push(edge.holdingTxId);
    adj.set(edge.waitingTxId, list);
  }

  const color = new Map<string, 0 | 1 | 2>();
  const stack: string[] = [];
  const cycleTxIds = new Set<string>();

  const dfs = (u: string): void => {
    color.set(u, 1);
    stack.push(u);

    const neighbors = adj.get(u) ?? [];
    for (const v of neighbors) {
      const c = color.get(v) ?? 0;
      if (c === 1) {
        const idx = stack.indexOf(v);
        if (idx >= 0) {
          for (let i = idx; i < stack.length; i++) {
            const member = stack[i];
            if (member !== undefined) {
              cycleTxIds.add(member);
            }
          }
        }
      } else if (c === 0) {
        dfs(v);
      }
    }

    stack.pop();
    color.set(u, 2);
  };

  for (const node of Array.from(nodes).sort()) {
    if ((color.get(node) ?? 0) === 0) {
      dfs(node);
    }
  }

  return {
    hasCycle: cycleTxIds.size > 0,
    cycleTxIds,
  };
}

function getSafeFlagFixValue(flag: keyof ProtocolFlags): boolean {
  return (
    flag === 'enablePreVote' ||
    flag === 'enableIdempotencyKeys' ||
    flag === 'enableDeadlockDetector'
  );
}

function getFirstViolationTick(
  violations: readonly InvariantViolation[],
  report: InvariantReport | undefined,
  invariantId: InvariantId
): number | null {
  let minTick: number | null = null;
  for (const v of violations) {
    if (v.invariantId === invariantId) {
      if (minTick === null || v.tick < minTick) {
        minTick = v.tick;
      }
    }
  }
  if (minTick === null && report?.latestViolation) {
    minTick = report.latestViolation.tick;
  }
  return minTick;
}

function computeRecommendedCure(
  snapshot: ClusterSnapshot,
  activeBranch: UniverseBranch,
  shrinkResult: CounterexampleShrinkResult | null
): {
  hasViolation: boolean;
  patchedFlags: Partial<ProtocolFlags>;
  healPartitions: boolean;
  summaryLabels: string[];
} {
  const headSnapshot = activeBranch.snapshotsByTick[activeBranch.headTick];
  const violatedIds = new Set<InvariantId>();

  for (const spec of INVARIANT_SPECS) {
    if (snapshot.invariantReports[spec.id]?.status === 'violated') {
      violatedIds.add(spec.id);
    }
    if (headSnapshot?.invariantReports[spec.id]?.status === 'violated') {
      violatedIds.add(spec.id);
    }
  }
  for (const v of snapshot.violations) {
    violatedIds.add(v.invariantId);
  }
  if (headSnapshot) {
    for (const v of headSnapshot.violations) {
      violatedIds.add(v.invariantId);
    }
  }

  const patchedFlags: Partial<ProtocolFlags> = {};
  const summaryLabels: string[] = [];

  if (shrinkResult?.recommendedFixFlag) {
    const rec = shrinkResult.recommendedFixFlag;
    patchedFlags[rec] = getSafeFlagFixValue(rec);
    summaryLabels.push(`${rec}=${String(patchedFlags[rec])}`);
  }

  if (violatedIds.has('INV_FENCING_ISOLATION') || snapshot.protocolFlags.disableFencingTokens) {
    patchedFlags.disableFencingTokens = false;
    summaryLabels.push('Fencing Tokens ON');
  }
  if (violatedIds.has('INV_ELECTION_SAFETY') || snapshot.protocolFlags.allowSplitBrainVoting) {
    patchedFlags.allowSplitBrainVoting = false;
    patchedFlags.enablePreVote = true;
    summaryLabels.push('Split-Brain OFF + Pre-Vote ON');
  }
  if (violatedIds.has('INV_LOG_MATCHING') || snapshot.protocolFlags.allowOutOfOrderApply) {
    patchedFlags.allowOutOfOrderApply = false;
    summaryLabels.push('Strict Ordered Apply');
  }
  if (violatedIds.has('INV_LINEARIZABILITY') || snapshot.protocolFlags.allowStaleRead) {
    patchedFlags.allowStaleRead = false;
    summaryLabels.push('ReadIndex Quorum ON');
  }
  if (violatedIds.has('INV_MONETARY_CONSERVATION')) {
    patchedFlags.disableFencingTokens = false;
    patchedFlags.allowNonAtomicTransfer = false;
    patchedFlags.disableWalRecovery = false;
    patchedFlags.disable2PCDurableLog = false;
    patchedFlags.enableIdempotencyKeys = true;
    summaryLabels.push('Atomic 2PC + WAL + Idempotency');
  }
  if (violatedIds.has('INV_DEADLOCK_FREEDOM') || !snapshot.protocolFlags.enableDeadlockDetector) {
    if (violatedIds.has('INV_DEADLOCK_FREEDOM')) {
      patchedFlags.enableDeadlockDetector = true;
      summaryLabels.push('Deadlock Detector ON');
    }
  }

  const hasPartition =
    snapshot.network.partitionGroups.length > 1 ||
    Object.values(snapshot.network.links).some((l) => l.partitioned);

  return {
    hasViolation: violatedIds.size > 0 || shrinkResult?.recommendedFixFlag != null,
    patchedFlags,
    healPartitions: hasPartition && violatedIds.has('INV_DEADLOCK_FREEDOM'),
    summaryLabels: Array.from(new Set(summaryLabels)),
  };
}

interface ToggleSwitchProps {
  checked: boolean;
  onChange: (nextChecked: boolean) => void;
  ariaLabel: string;
  dangerTone?: boolean;
}

function ToggleSwitch({ checked, onChange, ariaLabel, dangerTone = false }: ToggleSwitchProps) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      aria-label={ariaLabel}
      onClick={() => onChange(!checked)}
      className={`relative inline-flex h-5 w-9 shrink-0 cursor-pointer items-center rounded-full border transition-colors ${
        checked
          ? dangerTone
            ? 'border-rose-400/70 bg-rose-500/35'
            : 'border-emerald-400/70 bg-emerald-500/35'
          : 'border-slate-700 bg-slate-900'
      }`}
    >
      <span
        className={`inline-block h-3.5 w-3.5 transform rounded-full transition-transform ${
          checked
            ? dangerTone
              ? 'translate-x-4 bg-rose-400 shadow-glow-rose'
              : 'translate-x-4 bg-emerald-400 shadow-glow-emerald'
            : 'translate-x-0.5 bg-slate-400'
        }`}
      />
    </button>
  );
}

export function FormalProverPanel({
  snapshot,
  activeBranch,
  onToggleProtocolFlag,
  onForkAtCurrentTick,
  onRunMonteCarloHunt,
  onRunShrinker,
  onSelectBrokenSeed,
  onSeekTick,
  huntReport,
  shrinkResult,
  isHunting = false,
  isShrinking = false,
}: FormalProverPanelProps) {
  const [bugsDrawerOpen, setBugsDrawerOpen] = useState(false);
  const [healPartitionsOnFork, setHealPartitionsOnFork] = useState(false);
  const [selectedSeedCount, setSelectedSeedCount] = useState<number>(40);

  const supply = useMemo(() => computeSupplyMetrics(snapshot), [snapshot]);
  const waitForCycle = useMemo(
    () => detectWaitForCycles(snapshot.waitForGraph),
    [snapshot.waitForGraph]
  );

  const headSnapshot = useMemo(
    () =>
      activeBranch.snapshotsByTick[activeBranch.headTick] ??
      (activeBranch.recordedTicks.length > 0
        ? activeBranch.snapshotsByTick[
            activeBranch.recordedTicks[activeBranch.recordedTicks.length - 1]
          ]
        : undefined),
    [activeBranch]
  );

  const activeViolationCount = useMemo(
    () =>
      INVARIANT_SPECS.filter(
        (spec) => snapshot.invariantReports[spec.id]?.status === 'violated'
      ).length,
    [snapshot.invariantReports]
  );

  const activeBugTogglesCount = useMemo(
    () => ADVERSARIAL_BUG_TOGGLES.filter((b) => snapshot.protocolFlags[b.flag]).length,
    [snapshot.protocolFlags]
  );

  const curePlan = useMemo(
    () => computeRecommendedCure(snapshot, activeBranch, shrinkResult),
    [snapshot, activeBranch, shrinkResult]
  );

  const supplyFillPercent = useMemo(() => {
    if (supply.expectedTotal <= 0) {
      return 100;
    }
    return Math.max(0, Math.min(100, (supply.totalAccounted / supply.expectedTotal) * 100));
  }, [supply.expectedTotal, supply.totalAccounted]);

  const supplyHealthy = !supply.hasNegative && Math.abs(supply.delta) <= 1e-6;

  return (
    <div className="flex flex-col space-y-4 rounded-xl border border-slate-800/90 bg-[#030712] p-4 text-slate-100">
      {/* =================================================================== */}
      {/* Section 1: TLA+ Temporal Invariants Live Monitor                    */}
      {/* =================================================================== */}
      <section className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800/90 pb-2.5">
          <div className="flex items-center gap-2">
            <div
              className={`flex h-7 w-7 items-center justify-center rounded-lg border ${
                activeViolationCount > 0
                  ? 'border-rose-500/50 bg-rose-500/15 text-rose-400 shadow-glow-rose'
                  : 'border-emerald-400/40 bg-emerald-500/10 text-emerald-400 shadow-glow-emerald'
              }`}
            >
              {activeViolationCount > 0 ? (
                <ShieldAlert className="h-4 w-4" />
              ) : (
                <ShieldCheck className="h-4 w-4" />
              )}
            </div>
            <div>
              <h3 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                TLA+ Temporal Invariants Live Monitor
              </h3>
              <p className="font-mono text-[10px] text-slate-400">
                Branch <span className="text-cyan-300">{activeBranch.name}</span> · Tick{' '}
                <span className="text-slate-200">{snapshot.tick}</span>
              </p>
            </div>
          </div>

          <span
            className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 font-mono text-[10px] font-bold uppercase ${
              activeViolationCount > 0
                ? 'border-rose-500/60 bg-rose-500/20 text-rose-300 shadow-glow-rose'
                : 'border-emerald-400/45 bg-emerald-500/15 text-emerald-300 shadow-glow-emerald'
            }`}
          >
            <span
              className={`h-1.5 w-1.5 rounded-full ${
                activeViolationCount > 0 ? 'animate-pulse bg-rose-400' : 'bg-emerald-400'
              }`}
            />
            {activeViolationCount > 0
              ? `${activeViolationCount} INVARIANT${activeViolationCount > 1 ? 'S' : ''} VIOLATED`
              : 'ALL 6 PROPERTIES HOLDING'}
          </span>
        </div>

        {/* Monetary Supply Meter + Wait-For Deadlock Edge Indicator */}
        <div className="grid grid-cols-1 gap-3 xl:grid-cols-2">
          {/* Live Monetary Supply Meter */}
          <div
            className={`rounded-xl border p-3 ${
              supplyHealthy
                ? 'border-emerald-500/30 bg-[#090f1f]/90'
                : 'border-rose-500/50 bg-rose-950/20 shadow-glow-rose'
            }`}
          >
            <div className="flex items-center justify-between gap-2 font-mono text-[10.5px]">
              <div className="flex items-center gap-1.5 font-semibold text-slate-200">
                <Coins className={`h-3.5 w-3.5 ${supplyHealthy ? 'text-emerald-400' : 'text-rose-400'}`} />
                <span>Total Monetary Supply</span>
              </div>
              <div className="flex items-center gap-2">
                <span className={supplyHealthy ? 'font-bold text-emerald-300' : 'font-bold text-rose-300'}>
                  {supply.totalAccounted.toLocaleString('en-US')} / {supply.expectedTotal.toLocaleString('en-US')}
                </span>
                <span
                  className={`rounded border px-1.5 py-0.5 text-[9.5px] font-bold ${
                    supplyHealthy
                      ? 'border-emerald-500/30 bg-emerald-500/10 text-emerald-300'
                      : 'border-rose-500/50 bg-rose-500/20 text-rose-300'
                  }`}
                >
                  Δ {supply.delta >= 0 ? `+${supply.delta.toLocaleString('en-US')}` : supply.delta.toLocaleString('en-US')}
                </span>
              </div>
            </div>

            <div className="mt-2 h-2 w-full overflow-hidden rounded-full bg-slate-900">
              <div
                style={{ width: `${supplyFillPercent}%` }}
                className={`h-full transition-all ${
                  supplyHealthy ? 'bg-emerald-400' : 'bg-rose-500'
                }`}
              />
            </div>

            <div className="mt-2 flex flex-wrap items-center justify-between gap-2 font-mono text-[10px] text-slate-400">
              <span>
                Liquid: <b className="text-slate-200">{supply.totalBalance.toLocaleString('en-US')}</b> · Escrow:{' '}
                <b className="text-violet-300">{supply.totalEscrow.toLocaleString('en-US')}</b>
              </span>
              <div className="flex flex-wrap items-center gap-1.5">
                {supply.perShard.map((s) => (
                  <span
                    key={s.shardId}
                    className="rounded border border-slate-800 bg-[#030712] px-1.5 py-0.5 text-[9.5px]"
                  >
                    {s.shardId.replace('Shard-', '')}:{' '}
                    <b className="text-cyan-300">{(s.balance + s.escrow).toLocaleString('en-US')}</b>
                  </span>
                ))}
              </div>
            </div>
          </div>

          {/* Active Wait-For Deadlock Edge Indicator */}
          <div
            className={`rounded-xl border p-3 ${
              waitForCycle.hasCycle
                ? 'border-rose-500/50 bg-rose-950/20 shadow-glow-rose'
                : snapshot.waitForGraph.length > 0
                  ? 'border-amber-500/40 bg-amber-950/15'
                  : 'border-slate-800/90 bg-[#090f1f]/90'
            }`}
          >
            <div className="flex items-center justify-between gap-2 font-mono text-[10.5px]">
              <div className="flex items-center gap-1.5 font-semibold text-slate-200">
                <Lock
                  className={`h-3.5 w-3.5 ${
                    waitForCycle.hasCycle
                      ? 'text-rose-400'
                      : snapshot.waitForGraph.length > 0
                        ? 'text-amber-400'
                        : 'text-emerald-400'
                  }`}
                />
                <span>Wait-For Deadlock Graph</span>
              </div>

              <span
                className={`rounded border px-1.5 py-0.5 text-[9.5px] font-bold uppercase ${
                  waitForCycle.hasCycle
                    ? 'border-rose-500/50 bg-rose-500/20 text-rose-300'
                    : snapshot.waitForGraph.length > 0
                      ? 'border-amber-400/40 bg-amber-500/15 text-amber-300'
                      : 'border-emerald-500/30 bg-emerald-500/10 text-emerald-300'
                }`}
              >
                {waitForCycle.hasCycle
                  ? `CYCLE (${snapshot.waitForGraph.length} EDGES)`
                  : snapshot.waitForGraph.length > 0
                    ? `${snapshot.waitForGraph.length} ACTIVE WAIT EDGE${
                        snapshot.waitForGraph.length > 1 ? 'S' : ''
                      }`
                    : '0 EDGES (LOCK-FREE)'}
              </span>
            </div>

            {snapshot.waitForGraph.length > 0 ? (
              <div className="mt-2 max-h-16 space-y-1 overflow-y-auto pr-1 font-mono text-[10px]">
                {snapshot.waitForGraph.map((edge, idx) => {
                  const inCycle =
                    waitForCycle.cycleTxIds.has(edge.waitingTxId) &&
                    waitForCycle.cycleTxIds.has(edge.holdingTxId);
                  return (
                    <div
                      key={`${edge.waitingTxId}-${edge.holdingTxId}-${edge.resourceAccountId}-${idx}`}
                      className={`flex flex-wrap items-center justify-between gap-1 rounded border px-2 py-0.5 ${
                        inCycle
                          ? 'border-rose-500/50 bg-rose-950/40 text-rose-200'
                          : 'border-slate-800 bg-[#030712] text-slate-300'
                      }`}
                    >
                      <span>
                        <b className="text-amber-300">{edge.waitingTxId}</b> →{' '}
                        <b className="text-cyan-300">{edge.holdingTxId}</b>
                      </span>
                      <span className="text-slate-400">
                        {edge.resourceAccountId} @ {edge.shardId.replace('Shard-', '')} · since T:{edge.sinceTick}
                      </span>
                    </div>
                  );
                })}
              </div>
            ) : (
              <p className="mt-2 font-mono text-[10px] text-slate-500">
                No blocked cross-shard lock dependencies at Tick {snapshot.tick}.
              </p>
            )}
          </div>
        </div>

        {/* 6 TLA+ Invariant Cards */}
        <div className="grid grid-cols-1 gap-2.5 md:grid-cols-2">
          {INVARIANT_SPECS.map((spec) => {
            const report = snapshot.invariantReports[spec.id];
            const status = report?.status ?? 'not_evaluated';
            const firstTick = getFirstViolationTick(snapshot.violations, report, spec.id);
            const branchFirstTick =
              firstTick === null && headSnapshot
                ? getFirstViolationTick(
                    headSnapshot.violations,
                    headSnapshot.invariantReports[spec.id],
                    spec.id
                  )
                : null;

            const cardGlow =
              status === 'violated'
                ? 'border-rose-500/60 bg-rose-950/25 shadow-glow-rose'
                : status === 'holding'
                  ? 'border-emerald-500/35 bg-[#090f1f]/90 shadow-[0_0_14px_rgba(52,211,153,0.08)]'
                  : 'border-slate-800/90 bg-[#090f1f]/70';

            return (
              <div
                key={spec.id}
                className={`flex flex-col justify-between rounded-xl border p-3 transition-colors ${cardGlow}`}
              >
                <div>
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <span
                        title={`${spec.propertyKind} Property (${spec.temporalOperator})`}
                        className={`inline-flex items-center gap-1 rounded border px-1.5 py-0.5 font-mono text-[10px] font-bold ${
                          spec.propertyKind === 'Safety'
                            ? 'border-cyan-400/40 bg-cyan-500/15 text-cyan-300'
                            : 'border-violet-400/40 bg-violet-500/15 text-violet-300'
                        }`}
                      >
                        <span>{spec.temporalOperator}</span>
                        <span>{spec.propertyKind}</span>
                      </span>
                      <span className="font-mono text-[11px] font-bold text-slate-100">
                        {spec.name}
                      </span>
                    </div>

                    <span
                      className={`inline-flex items-center gap-1 rounded-full border px-2 py-0.5 font-mono text-[9.5px] font-bold uppercase ${
                        status === 'violated'
                          ? 'border-rose-500/60 bg-rose-500/20 text-rose-300'
                          : status === 'holding'
                            ? 'border-emerald-400/50 bg-emerald-500/15 text-emerald-300'
                            : 'border-slate-700 bg-slate-800/80 text-slate-400'
                      }`}
                    >
                      {status === 'violated' ? (
                        <XCircle className="h-3 w-3" />
                      ) : status === 'holding' ? (
                        <CheckCircle2 className="h-3 w-3" />
                      ) : (
                        <Activity className="h-3 w-3" />
                      )}
                      <span>
                        {status === 'violated'
                          ? 'VIOLATED'
                          : status === 'holding'
                            ? 'HOLDING'
                            : 'UNCHECKED'}
                      </span>
                    </span>
                  </div>

                  <div className="mt-1 font-mono text-[9.5px] text-slate-500">{spec.id}</div>
                  <p className="mt-1 text-[11px] leading-snug text-slate-400">{spec.description}</p>

                  {status === 'violated' && report?.latestViolation && (
                    <div className="mt-2 rounded-md border border-rose-500/35 bg-[#030712]/80 px-2 py-1.5 font-mono text-[10px] text-rose-200">
                      {report.latestViolation.summary}
                    </div>
                  )}
                </div>

                <div className="mt-2.5 flex flex-wrap items-center justify-between gap-2 border-t border-slate-800/70 pt-2 font-mono text-[10px] text-slate-400">
                  <div className="flex items-center gap-2.5">
                    <span>
                      Checks: <b className="text-slate-200">{report?.checkCount ?? 0}</b>
                    </span>
                    <span>
                      Violations:{' '}
                      <b
                        className={
                          (report?.violationCount ?? 0) > 0 ? 'text-rose-300' : 'text-slate-300'
                        }
                      >
                        {report?.violationCount ?? 0}
                      </b>
                    </span>
                  </div>

                  {firstTick !== null ? (
                    <button
                      type="button"
                      onClick={() => onSeekTick(firstTick)}
                      className="inline-flex items-center gap-1 rounded border border-rose-400/50 bg-rose-500/15 px-2 py-0.5 font-bold text-rose-200 transition-colors hover:bg-rose-500/30"
                      title={`Seek time-travel cursor to first violation at tick ${firstTick}`}
                    >
                      <Clock className="h-3 w-3" />
                      <span>First @ T:{firstTick}</span>
                    </button>
                  ) : branchFirstTick !== null ? (
                    <button
                      type="button"
                      onClick={() => onSeekTick(branchFirstTick)}
                      className="inline-flex items-center gap-1 rounded border border-amber-400/40 bg-amber-500/10 px-2 py-0.5 text-amber-300 transition-colors hover:bg-amber-500/20"
                      title={`Jump forward to recorded violation at tick ${branchFirstTick}`}
                    >
                      <Clock className="h-3 w-3" />
                      <span>Later @ T:{branchFirstTick}</span>
                    </button>
                  ) : (
                    <span className="text-[9.5px] text-slate-500">
                      Last: T:{report?.lastCheckedTick ?? snapshot.tick}
                    </span>
                  )}
                </div>
              </div>
            );
          })}
        </div>
      </section>

      {/* =================================================================== */}
      {/* Section 2: Protocol Toggle Lab                                      */}
      {/* =================================================================== */}
      <section className="space-y-3 border-t border-slate-800/90 pt-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <div className="flex h-7 w-7 items-center justify-center rounded-lg border border-cyan-400/40 bg-cyan-500/10 text-cyan-400">
              <Wrench className="h-4 w-4" />
            </div>
            <div>
              <h3 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                Protocol Safeguard Toggle Lab
              </h3>
              <p className="font-mono text-[10px] text-slate-400">
                Mutate distributed protocol defenses live or before branching timelines
              </p>
            </div>
          </div>
        </div>

        <div className="grid grid-cols-1 gap-2.5 md:grid-cols-2 xl:grid-cols-3">
          {SAFEGUARD_TOGGLES.map((item) => {
            const rawFlagVal = snapshot.protocolFlags[item.flag];
            const safeguardEnabled = item.inverted ? !rawFlagVal : rawFlagVal;

            return (
              <div
                key={item.id}
                className={`flex flex-col justify-between rounded-xl border p-3 transition-colors ${
                  safeguardEnabled
                    ? 'border-emerald-500/35 bg-[#090f1f]/90'
                    : 'border-amber-500/40 bg-amber-950/10'
                }`}
              >
                <div className="flex items-start justify-between gap-3">
                  <div>
                    <div className="font-mono text-[11px] font-bold text-slate-100">
                      {item.label}
                    </div>
                    <div className="mt-0.5 font-mono text-[9.5px] text-slate-500">
                      {item.flag}: {String(rawFlagVal)}
                    </div>
                  </div>
                  <ToggleSwitch
                    checked={safeguardEnabled}
                    ariaLabel={`Toggle ${item.label}`}
                    onChange={(nextEnabled) =>
                      onToggleProtocolFlag(item.flag, item.inverted ? !nextEnabled : nextEnabled)
                    }
                  />
                </div>
                <p className="mt-2 text-[10.5px] leading-snug text-slate-400">
                  {item.explanation}
                </p>
              </div>
            );
          })}
        </div>

        {/* Expandable Adversarial Bug Injection Drawer */}
        <div className="rounded-xl border border-slate-800/90 bg-[#090f1f]/70">
          <button
            type="button"
            onClick={() => setBugsDrawerOpen((prev) => !prev)}
            className="flex w-full items-center justify-between px-3.5 py-2.5 text-left font-mono text-[11px]"
          >
            <div className="flex items-center gap-2">
              {bugsDrawerOpen ? (
                <ChevronDown className="h-4 w-4 text-rose-400" />
              ) : (
                <ChevronRight className="h-4 w-4 text-slate-400" />
              )}
              <Bug className="h-3.5 w-3.5 text-rose-400" />
              <span className="font-bold uppercase tracking-wider text-slate-200">
                Adversarial Bug Injection Toggles
              </span>
            </div>

            <span
              className={`rounded-full border px-2 py-0.5 text-[9.5px] font-bold ${
                activeBugTogglesCount > 0
                  ? 'border-rose-500/60 bg-rose-500/20 text-rose-300'
                  : 'border-slate-700 bg-slate-900 text-slate-400'
              }`}
            >
              {activeBugTogglesCount} ACTIVE
            </span>
          </button>

          {bugsDrawerOpen && (
            <div className="grid grid-cols-1 gap-2.5 border-t border-slate-800/80 p-3 md:grid-cols-2">
              {ADVERSARIAL_BUG_TOGGLES.map((bug) => {
                const enabled = snapshot.protocolFlags[bug.flag];
                return (
                  <div
                    key={bug.flag}
                    className={`flex items-start justify-between gap-3 rounded-lg border p-2.5 ${
                      enabled
                        ? 'border-rose-500/50 bg-rose-950/25'
                        : 'border-slate-800 bg-[#030712]/80'
                    }`}
                  >
                    <div>
                      <div className="font-mono text-[11px] font-semibold text-slate-100">
                        {bug.label}
                      </div>
                      <div className="font-mono text-[9.5px] text-rose-300/80">{bug.flag}</div>
                      <p className="mt-1 text-[10.5px] leading-snug text-slate-400">
                        {bug.explanation}
                      </p>
                    </div>
                    <ToggleSwitch
                      checked={enabled}
                      dangerTone
                      ariaLabel={`Toggle ${bug.label}`}
                      onChange={(nextVal) => onToggleProtocolFlag(bug.flag, nextVal)}
                    />
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </section>

      {/* =================================================================== */}
      {/* Section 3: Multiverse Action Bar (Fork, Monte Carlo, ddmin Shrink)  */}
      {/* =================================================================== */}
      <section className="space-y-3 border-t border-slate-800/90 pt-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <div className="flex h-7 w-7 items-center justify-center rounded-lg border border-violet-400/40 bg-violet-500/15 text-violet-300 shadow-glow-violet">
              <FlaskConical className="h-4 w-4" />
            </div>
            <div>
              <h3 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                Multiverse Branching, Monte Carlo Hunt &amp; ddmin Shrinker
              </h3>
              <p className="font-mono text-[10px] text-slate-400">
                Fork alternate timelines, fuzz seeds in-browser, or minimize failing counterexamples
              </p>
            </div>
          </div>
        </div>

        {/* Action Buttons Row */}
        <div className="flex flex-wrap items-center gap-2.5 rounded-xl border border-slate-800/90 bg-[#090f1f]/90 p-3">
          {/* Fork Parallel Universe */}
          <button
            type="button"
            onClick={() =>
              onForkAtCurrentTick({
                name: `Fork @ T:${snapshot.tick}`,
                patchedFlags: { ...snapshot.protocolFlags },
                healPartitions: healPartitionsOnFork,
              })
            }
            className="inline-flex items-center gap-2 rounded-lg border border-cyan-400/60 bg-cyan-500/15 px-3 py-2 font-mono text-[11px] font-bold text-cyan-200 shadow-glow-cyan transition-colors hover:bg-cyan-500/25"
          >
            <GitFork className="h-3.5 w-3.5" />
            <span>Fork Parallel Universe at Tick {snapshot.tick}</span>
          </button>

          <label className="inline-flex cursor-pointer items-center gap-1.5 rounded-lg border border-slate-800 bg-[#030712] px-2.5 py-2 font-mono text-[10px] text-slate-300">
            <input
              type="checkbox"
              checked={healPartitionsOnFork}
              onChange={(e) => setHealPartitionsOnFork(e.target.checked)}
              className="h-3.5 w-3.5 rounded border-slate-700 bg-slate-900 accent-cyan-400"
            />
            <span>Heal Partitions on Fork</span>
          </label>

          {/* Auto-Cure Recommended Fix */}
          {curePlan.hasViolation && curePlan.summaryLabels.length > 0 && (
            <button
              type="button"
              onClick={() =>
                onForkAtCurrentTick({
                  name: `Auto-Cured @ T:${snapshot.tick}`,
                  patchedFlags: curePlan.patchedFlags,
                  healPartitions: curePlan.healPartitions || healPartitionsOnFork,
                })
              }
              title={`Recommended cure: ${curePlan.summaryLabels.join(', ')}`}
              className="inline-flex items-center gap-2 rounded-lg border border-emerald-400/60 bg-emerald-500/20 px-3 py-2 font-mono text-[11px] font-bold text-emerald-200 shadow-glow-emerald transition-colors hover:bg-emerald-500/30"
            >
              <Sparkles className="h-3.5 w-3.5" />
              <span>Fork &amp; Auto-Cure Recommended Fix</span>
            </button>
          )}

          <div className="h-6 w-px bg-slate-800 hidden xl:block" />

          {/* Monte Carlo Seed Count & Trigger */}
          <div className="flex items-center gap-1.5">
            <div className="flex rounded-lg border border-slate-800 bg-[#030712] p-0.5 font-mono text-[10px]">
              {SEED_COUNT_PRESETS.map((count) => (
                <button
                  key={count}
                  type="button"
                  onClick={() => setSelectedSeedCount(count)}
                  className={`rounded px-2 py-1 transition-colors ${
                    selectedSeedCount === count
                      ? 'bg-violet-500/25 font-bold text-violet-200'
                      : 'text-slate-400 hover:text-slate-200'
                  }`}
                >
                  {count}
                </button>
              ))}
            </div>

            <button
              type="button"
              disabled={isHunting}
              onClick={() => onRunMonteCarloHunt(selectedSeedCount)}
              className="inline-flex items-center gap-2 rounded-lg border border-violet-400/60 bg-violet-500/20 px-3 py-2 font-mono text-[11px] font-bold text-violet-200 shadow-glow-violet transition-colors hover:bg-violet-500/30 disabled:cursor-not-allowed disabled:opacity-50"
            >
              {isHunting ? (
                <RefreshCw className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Play className="h-3.5 w-3.5" />
              )}
              <span>
                {isHunting
                  ? `Hunting ${selectedSeedCount} Seeds…`
                  : `Run ${selectedSeedCount}-Seed Monte Carlo Bug Hunt`}
              </span>
            </button>
          </div>

          {/* ddmin Shrinker Trigger */}
          <button
            type="button"
            disabled={isShrinking}
            onClick={onRunShrinker}
            className="inline-flex items-center gap-2 rounded-lg border border-amber-400/60 bg-amber-500/15 px-3 py-2 font-mono text-[11px] font-bold text-amber-200 shadow-glow-amber transition-colors hover:bg-amber-500/25 disabled:cursor-not-allowed disabled:opacity-50"
          >
            {isShrinking ? (
              <RefreshCw className="h-3.5 w-3.5 animate-spin" />
            ) : (
              <Scissors className="h-3.5 w-3.5" />
            )}
            <span>{isShrinking ? 'Shrinking Trace…' : 'Run ddmin Counterexample Shrinker'}</span>
          </button>
        </div>

        {/* Cure Hint Strip when violation detected */}
        {curePlan.hasViolation && curePlan.summaryLabels.length > 0 && (
          <div className="flex flex-wrap items-center gap-2 rounded-lg border border-emerald-500/25 bg-emerald-950/15 px-3 py-2 font-mono text-[10.5px] text-emerald-200">
            <Sparkles className="h-3.5 w-3.5 text-emerald-400" />
            <span className="text-slate-300">Auto-Cure Patch:</span>
            {curePlan.summaryLabels.map((lbl) => (
              <span
                key={lbl}
                className="rounded border border-emerald-400/35 bg-emerald-500/15 px-1.5 py-0.5 text-[9.5px] font-bold text-emerald-300"
              >
                {lbl}
              </span>
            ))}
          </div>
        )}

        {/* Monte Carlo Hunt Report */}
        {huntReport && (
          <div className="space-y-3 rounded-xl border border-violet-500/35 bg-[#090f1f]/90 p-3.5">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-2">
              <div className="flex items-center gap-2 font-mono text-[11px] font-bold uppercase tracking-wider text-violet-300">
                <FlaskConical className="h-3.5 w-3.5" />
                <span>Monte Carlo Exploration Report ({huntReport.huntId})</span>
              </div>
              <span className="font-mono text-[10px] text-slate-400">
                {huntReport.totalDurationMs.toFixed(0)} ms · Max {huntReport.maxTicksPerSeed} ticks/seed
              </span>
            </div>

            {/* Key Metrics */}
            <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
              <div className="rounded-lg border border-slate-800 bg-[#030712] p-2 font-mono">
                <div className="text-[9.5px] uppercase text-slate-500">Seeds Tested</div>
                <div className="mt-0.5 text-sm font-bold text-slate-100">
                  {huntReport.totalSeedsTested}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-[#030712] p-2 font-mono">
                <div className="text-[9.5px] uppercase text-slate-500">Transitions</div>
                <div className="mt-0.5 text-sm font-bold text-cyan-300">
                  {huntReport.totalTransitions.toLocaleString()}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-[#030712] p-2 font-mono">
                <div className="text-[9.5px] uppercase text-slate-500">Unique Merkle States</div>
                <div className="mt-0.5 text-sm font-bold text-violet-300">
                  {huntReport.uniqueMerkleStatesDiscovered.toLocaleString()}
                </div>
              </div>
              <div className="rounded-lg border border-slate-800 bg-[#030712] p-2 font-mono">
                <div className="text-[9.5px] uppercase text-slate-500">Pass / Fail Ratio</div>
                <div className="mt-0.5 text-sm font-bold">
                  <span className="text-emerald-300">{huntReport.passedCount}</span>
                  <span className="text-slate-600"> / </span>
                  <span
                    className={
                      huntReport.failedCount > 0 ? 'text-rose-400' : 'text-slate-400'
                    }
                  >
                    {huntReport.failedCount}
                  </span>
                </div>
              </div>
            </div>

            {/* Pass/Fail Bar */}
            {huntReport.totalSeedsTested > 0 && (
              <div className="space-y-1">
                <div className="flex h-2.5 w-full overflow-hidden rounded-full bg-slate-900">
                  <div
                    style={{
                      width: `${(huntReport.passedCount / huntReport.totalSeedsTested) * 100}%`,
                    }}
                    className="bg-emerald-400 transition-all"
                  />
                  <div
                    style={{
                      width: `${(huntReport.failedCount / huntReport.totalSeedsTested) * 100}%`,
                    }}
                    className="bg-rose-500 transition-all"
                  />
                </div>
                <div className="flex flex-wrap items-center gap-1.5 font-mono text-[9.5px]">
                  {INVARIANT_SPECS.map((spec) => {
                    const count = huntReport.violationsByInvariant[spec.id] ?? 0;
                    if (count === 0) {
                      return null;
                    }
                    return (
                      <span
                        key={spec.id}
                        className="rounded border border-rose-500/40 bg-rose-500/15 px-1.5 py-0.5 text-rose-300"
                      >
                        {spec.name}: {count}
                      </span>
                    );
                  })}
                </div>
              </div>
            )}

            {/* Failing Seeds List */}
            {huntReport.failingSeeds.length > 0 ? (
              <div className="space-y-1.5">
                <div className="font-mono text-[10px] font-bold uppercase tracking-wider text-rose-300">
                  Failing Seeds ({huntReport.failingSeeds.length}) — Click to Load into Time-Travel
                </div>
                <div className="grid max-h-48 grid-cols-1 gap-2 overflow-y-auto pr-1 md:grid-cols-2">
                  {huntReport.failingSeeds.map((seedRes) => (
                    <button
                      key={seedRes.seed}
                      type="button"
                      onClick={() => onSelectBrokenSeed(seedRes)}
                      className="flex flex-col gap-1 rounded-lg border border-rose-500/45 bg-[#030712]/90 p-2.5 text-left font-mono transition-colors hover:border-cyan-400/70 hover:bg-slate-900/90"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[11px] font-bold text-rose-300">
                          Seed: {seedRes.seed}
                        </span>
                        <span className="rounded bg-rose-500/20 px-1.5 py-0.5 text-[9.5px] font-bold text-rose-200">
                          Fail @ T:{seedRes.firstViolationTick ?? seedRes.ticksExecuted}
                        </span>
                      </div>
                      <div className="flex flex-wrap items-center gap-1 text-[9.5px]">
                        {seedRes.violatedInvariants.map((invId) => (
                          <span
                            key={invId}
                            className="rounded border border-rose-500/35 bg-rose-950/50 px-1.5 py-0.5 text-rose-300"
                          >
                            {invId.replace('INV_', '')}
                          </span>
                        ))}
                      </div>
                      <div className="flex items-center justify-between text-[9.5px] text-slate-400">
                        <span>
                          Faults: {seedRes.faultsInjected} · States: {seedRes.uniqueMerkleStates}
                        </span>
                        <span className="text-cyan-300">Load Seed →</span>
                      </div>
                    </button>
                  ))}
                </div>
              </div>
            ) : (
              <div className="rounded-lg border border-emerald-500/30 bg-emerald-950/15 px-3 py-2 font-mono text-[10.5px] text-emerald-300">
                Zero invariant violations observed across all {huntReport.totalSeedsTested} random seeds.
              </div>
            )}
          </div>
        )}

        {/* ddmin Counterexample Shrinker Result */}
        {shrinkResult && (
          <div className="space-y-3 rounded-xl border border-amber-500/40 bg-[#090f1f]/90 p-3.5">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-2">
              <div className="flex items-center gap-2 font-mono text-[11px] font-bold uppercase tracking-wider text-amber-300">
                <Scissors className="h-3.5 w-3.5" />
                <span>
                  ddmin Minimal Counterexample ({shrinkResult.targetInvariantId})
                </span>
              </div>
              <div className="flex items-center gap-2 font-mono text-[10px]">
                <span
                  className={`rounded border px-1.5 py-0.5 font-bold ${
                    shrinkResult.reproduced
                      ? 'border-emerald-400/50 bg-emerald-500/15 text-emerald-300'
                      : 'border-rose-500/50 bg-rose-500/15 text-rose-300'
                  }`}
                >
                  {shrinkResult.reproduced ? 'REPRODUCED' : 'NOT REPRODUCED'}
                </span>
                <span className="text-slate-400">
                  {shrinkResult.iterations} iters · {shrinkResult.durationMs.toFixed(0)} ms
                </span>
              </div>
            </div>

            {/* Reduction Progress Bar */}
            <div className="rounded-lg border border-slate-800 bg-[#030712] p-2.5 font-mono">
              <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
                <span className="text-slate-300">
                  Fault Schedule Reduction:{' '}
                  <b className="text-rose-300">{shrinkResult.originalFaultCount}</b> →{' '}
                  <b className="text-emerald-300">{shrinkResult.shrunkFaultCount}</b> steps (
                  <b className="text-slate-400">
                    {shrinkResult.originalTicks} → {shrinkResult.shrunkTicks} ticks
                  </b>
                  )
                </span>
                <span className="rounded border border-amber-400/50 bg-amber-500/20 px-2 py-0.5 text-[10px] font-bold text-amber-200">
                  {shrinkResult.reductionPercent.toFixed(1)}% Reduced
                </span>
              </div>

              <div className="mt-2 h-2.5 w-full overflow-hidden rounded-full bg-slate-900">
                <div
                  style={{
                    width: `${Math.max(0, Math.min(100, shrinkResult.reductionPercent))}%`,
                  }}
                  className="h-full bg-gradient-to-r from-amber-400 to-emerald-400 transition-all"
                />
              </div>
              <div className="mt-1 flex items-center justify-between text-[9.5px] text-slate-500">
                <span>Seed: {shrinkResult.originalSeed}</span>
                <span>Pruned {shrinkResult.removedFaultIds.length} irrelevant faults</span>
              </div>
            </div>

            {/* Root Cause & Recommended Fix */}
            <div className="rounded-lg border border-rose-500/35 bg-rose-950/20 p-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-1.5 font-mono text-[10.5px] font-bold text-rose-300">
                  <AlertTriangle className="h-3.5 w-3.5" />
                  <span>Root Cause Diagnosis</span>
                </div>

                {shrinkResult.recommendedFixFlag && (() => {
                  const fixFlag = shrinkResult.recommendedFixFlag;
                  const fixVal = getSafeFlagFixValue(fixFlag);
                  return (
                    <button
                      type="button"
                      onClick={() => onToggleProtocolFlag(fixFlag, fixVal)}
                      className="inline-flex items-center gap-1.5 rounded border border-emerald-400/60 bg-emerald-500/20 px-2 py-0.5 font-mono text-[10px] font-bold text-emerald-200 hover:bg-emerald-500/30"
                    >
                      <ShieldCheck className="h-3 w-3" />
                      <span>
                        Fix: {fixFlag} = {String(fixVal)}
                      </span>
                    </button>
                  );
                })()}
              </div>
              <p className="mt-1 font-mono text-[10.5px] leading-relaxed text-slate-200">
                {shrinkResult.rootCauseExplanation}
              </p>
            </div>

            {/* Minimal Causal Steps */}
            <div className="space-y-1.5">
              <div className="font-mono text-[10px] font-bold uppercase tracking-wider text-slate-300">
                Minimal Causal Steps ({shrinkResult.minimalSchedule.length})
              </div>
              <div className="max-h-48 space-y-1.5 overflow-y-auto pr-1">
                {shrinkResult.minimalSchedule
                  .slice()
                  .sort((a, b) => a.triggerTick - b.triggerTick)
                  .map((step, idx) => (
                    <button
                      key={step.id}
                      type="button"
                      onClick={() => onSeekTick(step.triggerTick)}
                      className="flex w-full items-center justify-between gap-2 rounded-lg border border-slate-800 bg-[#030712] px-2.5 py-1.5 text-left font-mono text-[10.5px] transition-colors hover:border-cyan-400/60 hover:bg-slate-900"
                    >
                      <div className="flex min-w-0 items-center gap-2">
                        <span className="rounded bg-amber-500/20 px-1.5 py-0.5 text-[9.5px] font-bold text-amber-300">
                          #{idx + 1} · T:{step.triggerTick}
                        </span>
                        <span className="rounded border border-slate-700 bg-slate-900 px-1.5 py-0.5 text-[9.5px] text-cyan-300">
                          {step.action.type}
                        </span>
                        <span className="truncate text-slate-200">{step.description}</span>
                      </div>
                      <span className="shrink-0 text-[9.5px] text-slate-500">Seek →</span>
                    </button>
                  ))}
              </div>
            </div>
          </div>
        )}
      </section>
    </div>
  );
}

export default FormalProverPanel;
