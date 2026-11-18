'use client';

import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  ArrowRightLeft,
  Binary,
  CheckCircle2,
  Clock,
  Cpu,
  Database,
  Download,
  FastForward,
  GitBranch,
  GitCompare,
  Lock,
  Network,
  Pause,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  ShieldAlert,
  ShieldCheck,
  Shuffle,
  SkipBack,
  SkipForward,
  Sparkles,
  Terminal,
  Upload,
  XCircle,
  Zap,
} from 'lucide-react';
import { ClusterFabricCanvas } from '@/components/ClusterFabricCanvas';
import { FormalProverPanel } from '@/components/FormalProverPanel';
import { MerkleAndDiffModal } from '@/components/MerkleAndDiffModal';
import { MultiverseDagCanvas } from '@/components/MultiverseDagCanvas';
import { SpaceTimeCanvas } from '@/components/SpaceTimeCanvas';
import { HybridLogicalClock } from '@/core/clocks';
import { DEFAULT_NODE_IDS, DEFAULT_SHARD_IDS, DEFAULT_TICK_MS } from '@/core/desKernel';
import type {
  ChronosCapsule,
  ClusterSnapshot,
  CounterexampleShrinkResult,
  FaultAction,
  InvariantId,
  MonteCarloHuntReport,
  MonteCarloSeedResult,
  ProtocolFlags,
  RaftNodeState,
  ScenarioPreset,
  ShardId,
  TwoPCTransaction,
  UniverseBranch,
  VirtualPacket,
} from '@/core/types';
import { MultiverseEngine } from '@/multiverse/multiverseManager';
import { areCRDTsConverged, queryORSet, queryPNCounter } from '@/protocols/crdtGossip';
import { SCENARIO_PRESETS, getScenarioPreset } from '@/scenarios/presets';
import { decodeCapsule, encodeCapsule } from '@/storage/capsuleCodec';
import { shrinkCounterexample } from '@/verification/deltaShrinker';
import {
  generateChaosSchedule,
  generateSeedBatch,
  monteCarloHunter,
} from '@/verification/monteCarloHunter';

type PlaybackSpeed = 0.25 | 0.5 | 1 | 2 | 5 | 10;
type InspectorTab = 'raft' | 'ledger' | 'crdt' | 'packets' | 'events';
type CrdtOpKind = 'orset_add' | 'orset_remove' | 'counter_inc' | 'counter_dec';

interface CapsuleStatusBanner {
  tone: 'emerald' | 'rose' | 'cyan';
  title: string;
  detail: string;
}

const SPEED_OPTIONS: readonly PlaybackSpeed[] = [0.25, 0.5, 1, 2, 5, 10];

const ACCOUNT_OPTIONS: readonly string[] = [
  'acct-alpha-1',
  'acct-alpha-2',
  'acct-beta-1',
  'acct-beta-2',
  'acct-gamma-1',
  'acct-gamma-2',
];

const INSPECTOR_TABS: ReadonlyArray<{
  id: InspectorTab;
  label: string;
}> = [
  { id: 'raft', label: 'Raft Logs & Terms' },
  { id: 'ledger', label: 'Shards, WAL & 2PC Ledger' },
  { id: 'crdt', label: 'CRDT Convergence' },
  { id: 'packets', label: 'Packets & HLC Clocks' },
  { id: 'events', label: 'Events & Fault Schedule' },
];

const BASE_TICKS_PER_SECOND = 10;
const MONTE_CARLO_FAULT_DENSITY = 0.25;

function generateHexSeed(): string {
  const bytes = new Uint32Array(2);
  if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
    crypto.getRandomValues(bytes);
  } else {
    bytes[0] = 0x517cc1b7;
    bytes[1] = 0x9e3779b9;
  }
  const hi = (bytes[0] ?? 0).toString(16).padStart(8, '0');
  const lo = (bytes[1] ?? 0).toString(16).padStart(4, '0').slice(0, 4);
  return `0x${hi}${lo}`;
}

function summarizePacketPayload(pkt: VirtualPacket): string {
  const p = pkt.payload;
  switch (p.kind) {
    case 'raft_prevote_req':
      return `PreVote term=${p.term} cand=${p.candidateId} last=(${p.lastLogIndex},${p.lastLogTerm})`;
    case 'raft_prevote_res':
      return `PreVoteRes term=${p.term} granted=${String(p.voteGranted)}`;
    case 'raft_vote_req':
      return `ReqVote term=${p.term} cand=${p.candidateId} ft=${p.fencingToken}`;
    case 'raft_vote_res':
      return `VoteRes term=${p.term} granted=${String(p.voteGranted)}`;
    case 'raft_append_req':
      return `Append term=${p.term} entries=${p.entries.length} commit=${p.leaderCommit} ft=${p.fencingToken}`;
    case 'raft_append_res':
      return `AppendRes term=${p.term} ok=${String(p.success)} match=${p.matchIndex}`;
    case 'raft_read_index_req':
      return `ReadIdx key=${p.key} idx=${p.readIndex} term=${p.term}`;
    case 'raft_read_index_res':
      return `ReadIdxRes key=${p.key} ok=${String(p.success)}`;
    case 'raft_client_cmd':
      return `Cmd ${p.command.kind} ${p.command.key ?? p.command.txId ?? ''}`;
    case 'twopc_prepare':
      return `Prepare ${p.txId} ${p.fromAccount}->${p.toAccount} $${p.amount} ft=${p.fencingToken}`;
    case 'twopc_vote':
      return `Vote ${p.txId} ${p.vote.toUpperCase()}${p.reason ? ` (${p.reason})` : ''}`;
    case 'twopc_decision':
      return `${p.decision.toUpperCase()} ${p.txId} ft=${p.fencingToken}`;
    case 'twopc_ack':
      return `Ack ${p.txId} (${p.finalizedStatus})`;
    case 'crdt_delta':
      return `CRDT delta from ${p.sourceNodeId} (OR:${queryORSet(p.orSet).length}, PN:${queryPNCounter(p.pnCounter)})`;
    case 'client_transfer':
      return `Transfer ${p.fromAccount}->${p.toAccount} $${p.amount}`;
    case 'generic':
      return JSON.stringify(p.data);
  }
}

function getRoleBadgeClass(role: RaftNodeState['role']): string {
  switch (role) {
    case 'leader':
      return 'border-amber-400/50 bg-amber-500/20 text-amber-300';
    case 'candidate':
      return 'border-violet-400/50 bg-violet-500/20 text-violet-300';
    case 'crashed':
      return 'border-rose-500/50 bg-rose-500/20 text-rose-300';
    case 'paused':
      return 'border-amber-500/40 bg-amber-950/50 text-amber-200';
    case 'follower':
      return 'border-cyan-400/35 bg-cyan-500/10 text-cyan-300';
  }
}

function getTxStatusBadgeClass(status: TwoPCTransaction['status']): string {
  switch (status) {
    case 'committed':
      return 'border-emerald-400/45 bg-emerald-500/15 text-emerald-300';
    case 'aborted':
      return 'border-rose-500/45 bg-rose-500/15 text-rose-300';
    case 'uncertain':
      return 'border-amber-400/50 bg-amber-500/20 text-amber-200';
    case 'prepared':
    case 'committing':
      return 'border-cyan-400/45 bg-cyan-500/15 text-cyan-300';
    default:
      return 'border-violet-400/40 bg-violet-500/15 text-violet-300';
  }
}

export default function ChronosMultiverseWorkbenchPage(): React.ReactElement {
  const defaultPreset = SCENARIO_PRESETS[0]!;

  const engineRef = useRef<MultiverseEngine | null>(null);
  if (engineRef.current === null) {
    engineRef.current = MultiverseEngine.fromPreset(defaultPreset);
  }

  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const [renderVersion, setRenderVersion] = useState<number>(0);

  const [activePresetId, setActivePresetId] = useState<string>(defaultPreset.id);
  const [seedInput, setSeedInput] = useState<string>(defaultPreset.recommendedSeed);
  const [targetTicks, setTargetTicks] = useState<number>(defaultPreset.recommendedTicks);

  const [isPlaying, setIsPlaying] = useState<boolean>(false);
  const [speed, setSpeed] = useState<PlaybackSpeed>(1);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>('node-1');
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>('raft');
  const [packetFilter, setPacketFilter] = useState<'all' | 'raft' | '2pc' | 'crdt' | 'dropped'>('all');

  const [merkleModalOpen, setMerkleModalOpen] = useState<boolean>(false);
  const [merkleModalTab, setMerkleModalTab] = useState<'merkle' | 'diff'>('merkle');

  const [huntReport, setHuntReport] = useState<MonteCarloHuntReport | null>(null);
  const [shrinkResult, setShrinkResult] = useState<CounterexampleShrinkResult | null>(null);
  const [isHunting, setIsHunting] = useState<boolean>(false);
  const [isShrinking, setIsShrinking] = useState<boolean>(false);
  const [huntMaxTicks, setHuntMaxTicks] = useState<number>(95);

  const [capsuleBanner, setCapsuleBanner] = useState<CapsuleStatusBanner | null>(null);

  // Quick Fault Injection Toolbar state
  const [txFromAccount, setTxFromAccount] = useState<string>('acct-alpha-1');
  const [txToAccount, setTxToAccount] = useState<string>('acct-beta-1');
  const [txAmount, setTxAmount] = useState<number>(15_000);
  const [kvKey, setKvKey] = useState<string>('epoch-ledger');
  const [kvValue, setKvValue] = useState<string>('v1-committed');
  const [readTargetNode, setReadTargetNode] = useState<string>('leader');
  const [crdtNodeId, setCrdtNodeId] = useState<string>('node-1');
  const [crdtOp, setCrdtOp] = useState<CrdtOpKind>('orset_add');
  const [crdtValue, setCrdtValue] = useState<string>('risk-flag-alpha');
  const [crdtDelta, setCrdtDelta] = useState<number>(1);

  const forceUpdate = useCallback(() => {
    setRenderVersion((v) => v + 1);
  }, []);

  const engine = engineRef.current!;
  // Read live deterministic snapshot/branches directly tied to renderVersion
  const snapshot: ClusterSnapshot = useMemo(() => {
    void renderVersion;
    return engine.getCurrentSnapshot();
  }, [engine, renderVersion]);

  const branches: UniverseBranch[] = useMemo(() => {
    void renderVersion;
    return engine.listBranches();
  }, [engine, renderVersion]);

  const activeBranchId: string = useMemo(() => {
    void renderVersion;
    return engine.getActiveBranchId();
  }, [engine, renderVersion]);

  const activeBranch: UniverseBranch = useMemo(() => {
    const found = engine.getBranch(activeBranchId) ?? branches[0];
    if (found) {
      return found;
    }
    return {
      id: activeBranchId,
      name: 'Universe Prime (U-0)',
      parentBranchId: null,
      forkTick: 0,
      headTick: snapshot.tick,
      createdAtTick: 0,
      colorAccent: 'cyan',
      headMerkleRoot: snapshot.merkleRoot,
      hasViolations: snapshot.violations.length > 0,
      snapshotsByTick: { [snapshot.tick]: snapshot },
      recordedTicks: [snapshot.tick],
    };
  }, [engine, activeBranchId, branches, snapshot]);

  const activePreset: ScenarioPreset = useMemo(() => {
    try {
      return getScenarioPreset(activePresetId);
    } catch {
      return defaultPreset;
    }
  }, [activePresetId, defaultPreset]);

  const isTimeTraveling = snapshot.tick < activeBranch.headTick;

  // Compute current leader & partition counts
  const currentLeaderIds = useMemo(
    () =>
      Object.values(snapshot.raftNodes)
        .filter((n) => n.role === 'leader' && !snapshot.network.crashedNodes[n.nodeId])
        .map((n) => n.nodeId)
        .sort(),
    [snapshot.raftNodes, snapshot.network.crashedNodes]
  );

  const violatedInvariantCount = useMemo(
    () =>
      (Object.keys(snapshot.invariantReports) as InvariantId[]).filter(
        (id) => snapshot.invariantReports[id]?.status === 'violated'
      ).length,
    [snapshot.invariantReports]
  );

  const firstViolationTick = useMemo(() => {
    if (snapshot.violations.length === 0) return null;
    let min = snapshot.violations[0]!.tick;
    for (const v of snapshot.violations) {
      if (v.tick < min) min = v.tick;
    }
    return min;
  }, [snapshot.violations]);

  // Deterministic requestAnimationFrame playback loop
  useEffect(() => {
    if (!isPlaying) {
      return;
    }

    let rafId = 0;
    let lastTimestamp = 0;
    let accumulatedMs = 0;
    const msPerTick = 1000 / (BASE_TICKS_PER_SECOND * speed);

    const frame = (timestamp: number): void => {
      if (lastTimestamp === 0) {
        lastTimestamp = timestamp;
      }
      const deltaMs = Math.min(200, Math.max(0, timestamp - lastTimestamp));
      lastTimestamp = timestamp;
      accumulatedMs += deltaMs;

      const ticksDue = Math.min(5, Math.floor(accumulatedMs / msPerTick));
      if (ticksDue > 0) {
        accumulatedMs -= ticksDue * msPerTick;

        let shouldPause = false;
        for (let i = 0; i < ticksDue; i++) {
          const curSnap = engine.getCurrentSnapshot();
          const prevTick = curSnap.tick;
          const prevViolations = curSnap.violations.length;

          const nextSnap = engine.stepTick(1);
          const newViolationHit = nextSnap.violations.length > prevViolations;
          const reachedTargetBoundary =
            prevTick < targetTicks && nextSnap.tick >= targetTicks;

          if (newViolationHit || reachedTargetBoundary) {
            shouldPause = true;
            break;
          }
        }

        forceUpdate();
        if (shouldPause) {
          setIsPlaying(false);
          return;
        }
      }

      rafId = window.requestAnimationFrame(frame);
    };

    rafId = window.requestAnimationFrame(frame);
    return () => {
      window.cancelAnimationFrame(rafId);
    };
  }, [isPlaying, speed, targetTicks, engine, forceUpdate]);

  // Transport & Scenario Controls
  const handleSelectPreset = useCallback(
    (presetId: string) => {
      setIsPlaying(false);
      const preset = getScenarioPreset(presetId);
      setActivePresetId(preset.id);
      setSeedInput(preset.recommendedSeed);
      setTargetTicks(preset.recommendedTicks);
      engine.resetWithPreset(preset, preset.recommendedSeed);
      setHuntReport(null);
      setShrinkResult(null);
      setCapsuleBanner(null);
      forceUpdate();
    },
    [engine, forceUpdate]
  );

  const handleApplySeed = useCallback(() => {
    setIsPlaying(false);
    const cleaned = seedInput.trim() || activePreset.recommendedSeed;
    setSeedInput(cleaned);
    engine.resetWithPreset(activePreset, cleaned);
    setHuntReport(null);
    setShrinkResult(null);
    setCapsuleBanner(null);
    forceUpdate();
  }, [engine, activePreset, seedInput, forceUpdate]);

  const handleRandomHexSeed = useCallback(() => {
    setIsPlaying(false);
    const hex = generateHexSeed();
    setSeedInput(hex);
    engine.resetWithPreset(activePreset, hex);
    setHuntReport(null);
    setShrinkResult(null);
    setCapsuleBanner(null);
    forceUpdate();
  }, [engine, activePreset, forceUpdate]);

  const handleStepBack = useCallback(() => {
    setIsPlaying(false);
    const target = Math.max(0, snapshot.tick - 1);
    engine.timeTravelToTick(activeBranchId, target);
    forceUpdate();
  }, [engine, activeBranchId, snapshot.tick, forceUpdate]);

  const handleStepForward = useCallback(
    (count: number) => {
      setIsPlaying(false);
      engine.stepTick(count);
      forceUpdate();
    },
    [engine, forceUpdate]
  );

  const handleRunUntilViolation = useCallback(() => {
    setIsPlaying(false);
    const budget = Math.max(targetTicks - snapshot.tick, 120);
    engine.stepUntilViolation(budget);
    forceUpdate();
  }, [engine, targetTicks, snapshot.tick, forceUpdate]);

  const handleSeekTick = useCallback(
    (tick: number) => {
      setIsPlaying(false);
      const clamped = Math.max(0, Math.min(activeBranch.headTick, Math.round(tick)));
      engine.timeTravelToTick(activeBranchId, clamped);
      forceUpdate();
    },
    [engine, activeBranchId, activeBranch.headTick, forceUpdate]
  );

  const handleSelectBranch = useCallback(
    (branchId: string) => {
      setIsPlaying(false);
      engine.selectBranch(branchId);
      forceUpdate();
    },
    [engine, forceUpdate]
  );

  // Canvas & Fault Injection Callbacks
  const handleToggleNodeCrash = useCallback(
    (nodeId: string) => {
      setIsPlaying(false);
      const isCrashed = Boolean(snapshot.network.crashedNodes[nodeId]);
      engine.injectFault(
        isCrashed
          ? { type: 'NODE_RECOVER', nodeId }
          : { type: 'NODE_CRASH', nodeId },
        `${isCrashed ? 'Recover' : 'Crash'} ${nodeId} via Topology Canvas`
      );
      forceUpdate();
    },
    [engine, snapshot.network.crashedNodes, forceUpdate]
  );

  const handleInjectClockSkew = useCallback(
    (nodeId: string, skewMs: number) => {
      setIsPlaying(false);
      if (skewMs === 0) {
        engine.injectFault(
          { type: 'CLOCK_RESET', nodeId },
          `Reset physical clock skew on ${nodeId}`
        );
      } else {
        engine.injectFault(
          { type: 'CLOCK_SKEW', nodeId, skewOffsetMs: skewMs },
          `Inject ${skewMs >= 0 ? '+' : ''}${skewMs}ms clock skew on ${nodeId}`
        );
      }
      forceUpdate();
    },
    [engine, forceUpdate]
  );

  const handleToggleLinkPartition = useCallback(
    (from: string, to: string) => {
      setIsPlaying(false);
      const linkUV = snapshot.network.links[`${from}->${to}`];
      const linkVU = snapshot.network.links[`${to}->${from}`];
      const isPartitioned = Boolean(linkUV?.partitioned || linkVU?.partitioned);

      if (isPartitioned) {
        engine.injectFault(
          { type: 'LINK_HEAL', from, to },
          `Heal link ${from} -> ${to}`
        );
        engine.injectFault(
          { type: 'LINK_HEAL', from: to, to: from },
          `Heal link ${to} -> ${from}`
        );
      } else {
        engine.injectFault(
          {
            type: 'PARTITION_SPLIT',
            groupA: [from],
            groupB: [to],
            asymmetric: false,
          },
          `Cut bidirectional link ${from} <-> ${to}`
        );
      }
      forceUpdate();
    },
    [engine, snapshot.network.links, forceUpdate]
  );

  const handleInjectQuickFault = useCallback(
    (action: FaultAction, description: string) => {
      setIsPlaying(false);
      engine.injectFault(action, description);
      forceUpdate();
    },
    [engine, forceUpdate]
  );

  // Formal Prover & Multiverse Callbacks
  const handleToggleProtocolFlag = useCallback(
    (flag: keyof ProtocolFlags, value: boolean) => {
      setIsPlaying(false);
      engine.setProtocolFlags({ [flag]: value });
      forceUpdate();
    },
    [engine, forceUpdate]
  );

  const handleForkAtCurrentTick = useCallback(
    (params?: {
      name?: string;
      patchedFlags?: Partial<ProtocolFlags>;
      healPartitions?: boolean;
    }) => {
      setIsPlaying(false);
      const forkTick = snapshot.tick;
      const newBranchIndex = branches.length;
      const defaultName =
        params?.name ?? `Universe U-${newBranchIndex} @ T:${forkTick}`;
      const accents: Array<UniverseBranch['colorAccent']> = [
        'emerald',
        'violet',
        'cyan',
        'amber',
      ];
      const colorAccent = accents[newBranchIndex % accents.length] ?? 'emerald';

      engine.forkBranch({
        sourceBranchId: activeBranchId,
        forkTick,
        newBranchName: defaultName,
        colorAccent,
        ...(params?.patchedFlags ? { patchedFlags: params.patchedFlags } : {}),
        ...(params?.healPartitions ? { healPartitions: true } : {}),
      });
      forceUpdate();
    },
    [engine, activeBranchId, snapshot.tick, branches.length, forceUpdate]
  );

  const handleRunMonteCarloHunt = useCallback(
    (seedCount: number) => {
      setIsPlaying(false);
      setIsHunting(true);
      const flagsSnapshot: ProtocolFlags = { ...snapshot.protocolFlags };
      const baseSeed = seedInput.trim() || activePreset.recommendedSeed;
      const maxTicksPerSeed = Math.min(110, Math.max(80, targetTicks));
      setHuntMaxTicks(maxTicksPerSeed);

      window.setTimeout(() => {
        try {
          const seeds = generateSeedBatch(baseSeed, seedCount);
          const report = monteCarloHunter.runHunt({
            seeds,
            maxTicksPerSeed,
            protocolFlags: flagsSnapshot,
            faultDensity: MONTE_CARLO_FAULT_DENSITY,
            presetId: activePresetId,
            autoShrinkFirstFailure: false,
          });
          setHuntReport(report);
        } finally {
          setIsHunting(false);
        }
      }, 20);
    },
    [snapshot.protocolFlags, seedInput, activePreset.recommendedSeed, targetTicks, activePresetId]
  );

  const handleSelectBrokenSeed = useCallback(
    (seedRes: MonteCarloSeedResult) => {
      setIsPlaying(false);
      const testedFlags: ProtocolFlags = huntReport
        ? { ...huntReport.protocolFlags }
        : { ...snapshot.protocolFlags };
      const maxTicks = huntReport?.maxTicksPerSeed ?? huntMaxTicks;
      const chaosSchedule = generateChaosSchedule(
        seedRes.seed,
        maxTicks,
        MONTE_CARLO_FAULT_DENSITY
      );

      const syntheticPreset: ScenarioPreset = {
        id: `mc-seed-${seedRes.seed}`,
        name: `Monte Carlo Bug Seed (${seedRes.seed})`,
        subtitle: `Reconstructed chaos schedule (${chaosSchedule.length} faults)`,
        description: `Auto-reconstructed failing Monte Carlo counterexample for seed ${seedRes.seed}.`,
        category: 'fencing',
        difficulty: 'adversarial',
        recommendedSeed: seedRes.seed,
        recommendedTicks: maxTicks,
        protocolFlags: testedFlags,
        faultSchedule: chaosSchedule,
        expectedInvariantsTested: seedRes.violatedInvariants,
        expectedOutcome: 'violation',
      };

      setSeedInput(seedRes.seed);
      setTargetTicks(maxTicks);
      engine.resetWithPreset(syntheticPreset, seedRes.seed);
      const runTo = Math.max(1, seedRes.firstViolationTick ?? seedRes.ticksExecuted);
      engine.stepTick(runTo);
      setShrinkResult(null);
      setCapsuleBanner({
        tone: 'cyan',
        title: `Loaded Broken Seed ${seedRes.seed}`,
        detail: `Reconstructed ${chaosSchedule.length} chaos faults & stepped to Tick ${runTo}.`,
      });
      forceUpdate();
    },
    [engine, huntReport, snapshot.protocolFlags, huntMaxTicks, forceUpdate]
  );

  const handleRunShrinker = useCallback(() => {
    setIsPlaying(false);
    setIsShrinking(true);

    const headSnap = activeBranch.snapshotsByTick[activeBranch.headTick] ?? snapshot;
    const targetInvariant: InvariantId | undefined =
      snapshot.violations[0]?.invariantId ?? headSnap.violations[0]?.invariantId;

    const currentSchedule = headSnap.faultSchedule.map((item) => ({
      ...item,
      applied: false,
      appliedTick: undefined,
    }));
    const currentFlags: ProtocolFlags = { ...snapshot.protocolFlags };
    const currentSeed = snapshot.prng.seed;
    const maxTicks = Math.max(
      activeBranch.headTick,
      targetTicks,
      activePreset.recommendedTicks
    );

    window.setTimeout(() => {
      try {
        const res = shrinkCounterexample({
          seed: currentSeed,
          maxTicks,
          protocolFlags: currentFlags,
          faultSchedule: currentSchedule,
          ...(targetInvariant ? { targetInvariantId: targetInvariant } : {}),
        });
        setShrinkResult(res);
      } finally {
        setIsShrinking(false);
      }
    }, 20);
  }, [activeBranch, snapshot, targetTicks, activePreset.recommendedTicks]);

  // Capsule Export & Import
  const handleExportCapsule = useCallback(() => {
    setIsPlaying(false);
    const rawCapsule = engine.exportCapsule(
      `${activePreset.name} (${activeBranch.name})`,
      `Deterministic replay capsule exported at Tick ${snapshot.tick} (Merkle #${snapshot.merkleRoot.slice(0, 12)})`
    );
    const { crc32: _unusedCrc, ...capsuleWithoutCrc } = rawCapsule;
    const jsonString = encodeCapsule(capsuleWithoutCrc);
    const verification = decodeCapsule(jsonString);
    const finalCrc = verification.capsule?.crc32 ?? rawCapsule.crc32;

    const blob = new Blob([jsonString], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = `${rawCapsule.capsuleId || 'chronos-replay'}.chronos.json`;
    document.body.appendChild(anchor);
    anchor.click();
    document.body.removeChild(anchor);
    URL.revokeObjectURL(url);

    setCapsuleBanner({
      tone: 'emerald',
      title: 'Exported .chronos.json Capsule',
      detail: `IEEE 802.3 CRC32: 0x${finalCrc.toUpperCase()} · Seed "${rawCapsule.seed}" · ${rawCapsule.faultSchedule.length} faults`,
    });
  }, [engine, activePreset.name, activeBranch.name, snapshot.tick, snapshot.merkleRoot]);

  const handleImportFileChange = useCallback(
    async (e: React.ChangeEvent<HTMLInputElement>) => {
      const file = e.target.files?.[0];
      e.target.value = '';
      if (!file) {
        return;
      }

      setIsPlaying(false);
      try {
        const text = await file.text();
        const decoded = decodeCapsule(text);
        if (!decoded.valid || !decoded.capsule) {
          setCapsuleBanner({
            tone: 'rose',
            title: 'Capsule Validation Failed',
            detail: decoded.error ?? 'Unknown CRC32 or schema validation failure.',
          });
          return;
        }

        const cap: ChronosCapsule = decoded.capsule;
        engine.importCapsule(cap);
        setSeedInput(cap.seed);
        setTargetTicks(cap.targetTicks);
        if (cap.presetId && SCENARIO_PRESETS.some((p) => p.id === cap.presetId)) {
          setActivePresetId(cap.presetId);
        }
        setHuntReport(null);
        setShrinkResult(null);
        setCapsuleBanner({
          tone: 'emerald',
          title: `CRC32 Verified · Imported "${file.name}"`,
          detail: `CRC32: 0x${cap.crc32.toUpperCase()} · Replayed ${cap.targetTicks} ticks · Root #${engine.getCurrentSnapshot().merkleRoot.slice(0, 12)}`,
        });
        forceUpdate();
      } catch (err: unknown) {
        const message = err instanceof Error ? err.message : 'Unable to read capsule file';
        setCapsuleBanner({
          tone: 'rose',
          title: 'Capsule Import Error',
          detail: message,
        });
      }
    },
    [engine, forceUpdate]
  );

  // Derived telemetry collections for Inspector Tabs
  const sortedNodeIds = useMemo(() => {
    const ids = snapshot.network.nodeIds.length > 0
      ? snapshot.network.nodeIds
      : [...DEFAULT_NODE_IDS];
    return [...ids].sort();
  }, [snapshot.network.nodeIds]);

  const sortedShardIds: ShardId[] = useMemo(() => {
    const known: ShardId[] = [...DEFAULT_SHARD_IDS];
    return known.filter((id) => Boolean(snapshot.shards[id]));
  }, [snapshot.shards]);

  const transactionsList = useMemo(
    () =>
      Object.values(snapshot.transactions).sort(
        (a, b) => b.startedTick - a.startedTick || a.txId.localeCompare(b.txId)
      ),
    [snapshot.transactions]
  );

  const crdtsConverged = useMemo(() => areCRDTsConverged(snapshot), [snapshot]);

  const recentPackets = useMemo(() => {
    const combined = [
      ...snapshot.network.packetsInFlight,
      ...snapshot.network.packetHistory,
    ];
    const seen = new Set<string>();
    const unique: VirtualPacket[] = [];
    for (let i = combined.length - 1; i >= 0; i--) {
      const pkt = combined[i];
      if (!pkt || seen.has(pkt.id)) continue;
      seen.add(pkt.id);
      if (packetFilter === 'dropped' && pkt.status !== 'dropped') continue;
      if (
        packetFilter !== 'all' &&
        packetFilter !== 'dropped' &&
        pkt.protocol !== packetFilter
      ) {
        continue;
      }
      unique.push(pkt);
      if (unique.length >= 100) break;
    }
    return unique;
  }, [snapshot.network.packetsInFlight, snapshot.network.packetHistory, packetFilter]);

  const recentEvents = useMemo(
    () => [...snapshot.eventLog].reverse().slice(0, 80),
    [snapshot.eventLog]
  );

  const scrubberPercent =
    activeBranch.headTick > 0
      ? Math.min(100, Math.max(0, (snapshot.tick / activeBranch.headTick) * 100))
      : 0;

  return (
    <div className="min-h-screen flex flex-col text-slate-100">
      {/* =================================================================== */}
      {/* TOP TEMPORAL CONTROL BAR                                            */}
      {/* =================================================================== */}
      <header className="sticky top-0 z-30 border-b border-slate-800/90 bg-[#030712]/92 backdrop-blur-xl">
        <div className="mx-auto max-w-[1920px] space-y-2.5 px-3 py-2.5 sm:px-5">
          {/* Row 1: Identity, Scenario Selector, Hex Seed, Merkle Root, Capsule I/O */}
          <div className="flex flex-wrap items-center justify-between gap-2.5">
            {/* Brand + Active Scenario Selector */}
            <div className="flex flex-wrap items-center gap-2.5">
              <div className="flex items-center gap-2">
                <div className="flex h-8 w-8 items-center justify-center rounded-lg border border-cyan-400/50 bg-cyan-500/10 text-cyan-300 shadow-glow-cyan">
                  <Cpu className="h-4 w-4" />
                </div>
                <div>
                  <div className="flex items-center gap-2">
                    <h1 className="font-mono text-xs font-extrabold uppercase tracking-widest text-slate-100 sm:text-sm">
                      Chronos Multiverse
                    </h1>
                    <span className="hidden rounded border border-violet-400/40 bg-violet-500/15 px-1.5 py-0.5 font-mono text-[9.5px] font-bold text-violet-300 sm:inline-block">
                      DES + TLA+
                    </span>
                  </div>
                  <p className="font-mono text-[9.5px] text-slate-400">
                    Deterministic Distributed Systems Workbench
                  </p>
                </div>
              </div>

              <div className="hidden h-7 w-px bg-slate-800 md:block" />

              {/* Scenario Preset Selector */}
              <div className="flex items-center gap-1.5">
                <label
                  htmlFor="scenario-preset-select"
                  className="font-mono text-[10px] font-bold uppercase tracking-wider text-slate-400"
                >
                  Scenario
                </label>
                <select
                  id="scenario-preset-select"
                  value={activePresetId}
                  onChange={(e) => handleSelectPreset(e.target.value)}
                  className="max-w-[270px] rounded-lg border border-slate-700/90 bg-[#090f1f] px-2.5 py-1.5 font-mono text-[11px] font-semibold text-cyan-200 focus:border-cyan-400 focus:outline-none sm:max-w-[330px]"
                >
                  {SCENARIO_PRESETS.map((preset, idx) => (
                    <option key={preset.id} value={preset.id}>
                      {idx + 1}. {preset.name}
                    </option>
                  ))}
                </select>
                <span
                  className={`hidden rounded-md border px-2 py-1 font-mono text-[9.5px] font-bold uppercase xl:inline-block ${
                    activePreset.expectedOutcome === 'violation'
                      ? 'border-rose-500/45 bg-rose-500/15 text-rose-300'
                      : 'border-emerald-400/45 bg-emerald-500/15 text-emerald-300'
                  }`}
                >
                  {activePreset.expectedOutcome === 'violation'
                    ? 'Adversarial Bug'
                    : 'Safe Target'}
                </span>
              </div>
            </div>

            {/* Editable Hexadecimal Seed + Merkle Pill + Compare + Capsule I/O */}
            <div className="flex flex-wrap items-center gap-2">
              {/* Editable Hex Seed */}
              <form
                onSubmit={(e) => {
                  e.preventDefault();
                  handleApplySeed();
                }}
                className="flex items-center gap-1 rounded-lg border border-slate-800 bg-[#090f1f] px-2 py-1"
              >
                <span className="font-mono text-[10px] font-bold uppercase text-slate-500">
                  Seed
                </span>
                <input
                  type="text"
                  value={seedInput}
                  onChange={(e) => setSeedInput(e.target.value)}
                  aria-label="Deterministic hexadecimal or string seed"
                  placeholder="0xdeadbeef"
                  className="w-40 bg-transparent px-1 font-mono text-[11px] text-amber-200 placeholder:text-slate-600 focus:outline-none chronos-tabular"
                />
                <button
                  type="button"
                  onClick={handleRandomHexSeed}
                  title="Generate random 48-bit hex seed (0x...)"
                  className="rounded border border-slate-700 bg-slate-900 px-1.5 py-0.5 font-mono text-[9.5px] text-slate-300 hover:border-amber-400/50 hover:text-amber-300"
                >
                  <Shuffle className="h-3 w-3" />
                </button>
                <button
                  type="submit"
                  className="inline-flex items-center gap-1 rounded border border-cyan-400/50 bg-cyan-500/15 px-2 py-0.5 font-mono text-[10px] font-bold text-cyan-200 hover:bg-cyan-500/25"
                >
                  <RotateCcw className="h-3 w-3" />
                  <span>Apply</span>
                </button>
              </form>

              {/* Live Merkle Root Pill */}
              <button
                type="button"
                onClick={() => {
                  setMerkleModalTab('merkle');
                  setMerkleModalOpen(true);
                }}
                title={`Full SHA-256 Merkle Root: ${snapshot.merkleRoot} (Click to inspect & verify proofs)`}
                className={`inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1.5 font-mono text-[11px] transition-colors chronos-tabular ${
                  violatedInvariantCount > 0
                    ? 'border-rose-500/55 bg-rose-950/35 text-rose-200 shadow-glow-rose hover:bg-rose-950/55'
                    : 'border-emerald-400/45 bg-emerald-950/25 text-emerald-200 shadow-glow-emerald hover:bg-emerald-950/45'
                }`}
              >
                <Binary className="h-3.5 w-3.5 text-cyan-300" />
                <span className="text-slate-400">MERKLE</span>
                <span className="font-bold">#{snapshot.merkleRoot.slice(0, 12)}</span>
              </button>

              {/* Compare Universes */}
              <button
                type="button"
                onClick={() => {
                  setMerkleModalTab('diff');
                  setMerkleModalOpen(true);
                }}
                className="inline-flex items-center gap-1.5 rounded-lg border border-violet-400/55 bg-violet-500/15 px-2.5 py-1.5 font-mono text-[11px] font-bold text-violet-200 shadow-glow-violet transition-colors hover:bg-violet-500/25"
              >
                <GitCompare className="h-3.5 w-3.5" />
                <span>Compare Universes</span>
              </button>

              {/* Capsule Export & Import */}
              <div className="flex items-center gap-1.5">
                <button
                  type="button"
                  onClick={handleExportCapsule}
                  className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-[#090f1f] px-2.5 py-1.5 font-mono text-[10.5px] font-semibold text-slate-200 transition-colors hover:border-cyan-400/50 hover:text-cyan-200"
                >
                  <Download className="h-3.5 w-3.5 text-cyan-400" />
                  <span>Export .chronos.json</span>
                </button>

                <input
                  ref={fileInputRef}
                  type="file"
                  accept=".json,.chronos.json,application/json"
                  onChange={handleImportFileChange}
                  className="hidden"
                />
                <button
                  type="button"
                  onClick={() => fileInputRef.current?.click()}
                  className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-[#090f1f] px-2.5 py-1.5 font-mono text-[10.5px] font-semibold text-slate-200 transition-colors hover:border-emerald-400/50 hover:text-emerald-200"
                >
                  <Upload className="h-3.5 w-3.5 text-emerald-400" />
                  <span>Import Capsule</span>
                </button>
              </div>
            </div>
          </div>

          {/* Row 2: Temporal Transport Controls, Speed Selector & Microsecond Scrubber */}
          <div className="flex flex-wrap items-center gap-2.5 rounded-xl border border-slate-800/90 bg-[#090f1f]/90 px-3 py-2">
            {/* Transport Buttons */}
            <div className="flex flex-wrap items-center gap-1.5">
              <button
                type="button"
                onClick={handleStepBack}
                disabled={snapshot.tick <= 0}
                title="Step Back -1 Tick (Time Travel)"
                className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-[#030712] px-2 py-1.5 font-mono text-[10.5px] font-semibold text-slate-200 transition-colors hover:border-cyan-400/50 hover:text-cyan-200 disabled:cursor-not-allowed disabled:opacity-40"
              >
                <SkipBack className="h-3.5 w-3.5" />
                <span>-1</span>
              </button>

              <button
                type="button"
                onClick={() => setIsPlaying((p) => !p)}
                className={`inline-flex min-w-[92px] items-center justify-center gap-1.5 rounded-lg border px-3 py-1.5 font-mono text-[11px] font-bold transition-colors ${
                  isPlaying
                    ? 'border-amber-400/60 bg-amber-500/20 text-amber-200 shadow-glow-amber hover:bg-amber-500/30'
                    : 'border-cyan-400/60 bg-cyan-500/20 text-cyan-200 shadow-glow-cyan hover:bg-cyan-500/30'
                }`}
              >
                {isPlaying ? (
                  <>
                    <Pause className="h-3.5 w-3.5" />
                    <span>Pause</span>
                  </>
                ) : (
                  <>
                    <Play className="h-3.5 w-3.5" />
                    <span>Play</span>
                  </>
                )}
              </button>

              <button
                type="button"
                onClick={() => handleStepForward(1)}
                title="Step Forward +1 Tick"
                className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-[#030712] px-2 py-1.5 font-mono text-[10.5px] font-semibold text-slate-200 transition-colors hover:border-cyan-400/50 hover:text-cyan-200"
              >
                <span>+1</span>
                <SkipForward className="h-3.5 w-3.5" />
              </button>

              <button
                type="button"
                onClick={() => handleStepForward(10)}
                title="Step Forward +10 Ticks"
                className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-[#030712] px-2 py-1.5 font-mono text-[10.5px] font-semibold text-slate-200 transition-colors hover:border-cyan-400/50 hover:text-cyan-200"
              >
                <span>+10</span>
                <FastForward className="h-3.5 w-3.5" />
              </button>

              <button
                type="button"
                onClick={handleRunUntilViolation}
                title="Fast-forward deterministically until invariant violation or max ticks"
                className="inline-flex items-center gap-1.5 rounded-lg border border-rose-500/50 bg-rose-500/15 px-2.5 py-1.5 font-mono text-[10.5px] font-bold text-rose-200 transition-colors hover:bg-rose-500/25"
              >
                <Zap className="h-3.5 w-3.5" />
                <span>Run Until Violation</span>
              </button>
            </div>

            {/* Speed Selector */}
            <div className="flex items-center rounded-lg border border-slate-800 bg-[#030712] p-0.5 font-mono text-[10px]">
              {SPEED_OPTIONS.map((opt) => (
                <button
                  key={opt}
                  type="button"
                  onClick={() => setSpeed(opt)}
                  className={`rounded px-1.5 py-1 transition-colors chronos-tabular ${
                    speed === opt
                      ? 'bg-cyan-500/25 font-bold text-cyan-200'
                      : 'text-slate-400 hover:text-slate-200'
                  }`}
                >
                  {opt}x
                </button>
              ))}
            </div>

            {/* Live Microsecond / Tick Scrubber */}
            <div className="flex min-w-[260px] flex-1 items-center gap-3">
              <div className="flex flex-col font-mono text-[10px] leading-tight chronos-tabular">
                <span className="font-bold text-cyan-300">
                  T:{snapshot.tick} <span className="text-slate-500">/ {activeBranch.headTick}</span>
                </span>
                <span className="text-slate-400">
                  {(snapshot.tick * DEFAULT_TICK_MS).toLocaleString('en-US')}ms ·{' '}
                  {(snapshot.tick * DEFAULT_TICK_MS * 1000).toLocaleString('en-US')}µs
                </span>
              </div>

              <div className="relative flex-1">
                <input
                  type="range"
                  min={0}
                  max={Math.max(0, activeBranch.headTick)}
                  value={snapshot.tick}
                  aria-label="Deterministic timeline tick scrubber"
                  onChange={(e) => handleSeekTick(Number(e.target.value))}
                  className="chronos-scrubber w-full"
                />
                <div className="mt-0.5 flex items-center justify-between font-mono text-[9px] text-slate-500 chronos-tabular">
                  <span>0µs</span>
                  <span>
                    {Math.round(scrubberPercent)}% · Target {targetTicks}t
                  </span>
                  <span>{(activeBranch.headTick * DEFAULT_TICK_MS * 1000).toLocaleString('en-US')}µs</span>
                </div>
              </div>
            </div>

            {/* Branch & Telemetry Status Badges */}
            <div className="flex flex-wrap items-center gap-2 font-mono text-[10px] chronos-tabular">
              <span className="inline-flex items-center gap-1 rounded border border-cyan-500/35 bg-cyan-950/40 px-2 py-1 text-cyan-200">
                <GitBranch className="h-3 w-3" />
                <span>{activeBranch.name}</span>
              </span>

              {isTimeTraveling && (
                <span className="inline-flex items-center gap-1 rounded border border-amber-400/50 bg-amber-500/15 px-2 py-1 font-bold text-amber-200">
                  <Clock className="h-3 w-3" />
                  <span>TIME-TRAVELING</span>
                </span>
              )}

              {firstViolationTick !== null ? (
                <button
                  type="button"
                  onClick={() => handleSeekTick(firstViolationTick)}
                  className="inline-flex items-center gap-1 rounded border border-rose-500/60 bg-rose-500/20 px-2 py-1 font-bold text-rose-200 shadow-glow-rose hover:bg-rose-500/30"
                >
                  <ShieldAlert className="h-3 w-3" />
                  <span>
                    {violatedInvariantCount} VIOLATED @ T:{firstViolationTick}
                  </span>
                </button>
              ) : (
                <span className="inline-flex items-center gap-1 rounded border border-emerald-400/40 bg-emerald-500/10 px-2 py-1 font-bold text-emerald-300">
                  <ShieldCheck className="h-3 w-3" />
                  <span>ALL INVARIANTS HOLDING</span>
                </span>
              )}
            </div>
          </div>

          {/* Row 3: Scenario Context & Optional Capsule CRC32 Feedback Banner */}
          <div className="flex flex-wrap items-center justify-between gap-2 px-1 font-mono text-[10.5px]">
            <div className="flex flex-wrap items-center gap-2 text-slate-400">
              <span className="text-cyan-300/90 font-semibold">{activePreset.subtitle}</span>
              <span className="text-slate-700">|</span>
              <span className="chronos-tabular">
                PRNG xoshiro256**: <b className="text-slate-200">{snapshot.prng.words[0]?.slice(0, 8)}…</b>{' '}
                (draws: <b className="text-cyan-300">{snapshot.prng.drawCount}</b>)
              </span>
              <span className="text-slate-700">|</span>
              <span className="chronos-tabular">
                Leaders:{' '}
                <b className="text-amber-300">
                  {currentLeaderIds.length > 0 ? currentLeaderIds.join(', ') : 'Electing…'}
                </b>
              </span>
            </div>

            {capsuleBanner && (
              <div
                className={`flex items-center gap-2 rounded-md border px-2.5 py-1 text-[10px] ${
                  capsuleBanner.tone === 'emerald'
                    ? 'border-emerald-400/50 bg-emerald-500/15 text-emerald-200'
                    : capsuleBanner.tone === 'rose'
                      ? 'border-rose-500/60 bg-rose-500/20 text-rose-200'
                      : 'border-cyan-400/50 bg-cyan-500/15 text-cyan-200'
                }`}
              >
                {capsuleBanner.tone === 'rose' ? (
                  <XCircle className="h-3.5 w-3.5 shrink-0" />
                ) : (
                  <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
                )}
                <span className="font-bold">{capsuleBanner.title}:</span>
                <span>{capsuleBanner.detail}</span>
              </div>
            )}
          </div>
        </div>
      </header>

      {/* =================================================================== */}
      {/* MAIN MULTI-CANVAS & TELEMETRY WORKBENCH                             */}
      {/* =================================================================== */}
      <main className="mx-auto w-full max-w-[1920px] flex-1 p-3 sm:p-5">
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
          {/* LEFT / CENTER WORKSPACE: 3 Interactive Canvases + Live Telemetry Tabs */}
          <div className="space-y-4 xl:col-span-7">
            {/* CANVAS 1: ClusterFabricCanvas + Quick Fault Injection Toolbar */}
            <section className="chronos-panel rounded-xl p-3 space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <Network className="h-4 w-4 text-cyan-400" />
                  <h2 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                    Orbital Cluster Fabric &amp; Live RPC Packet Mesh
                  </h2>
                </div>
                <div className="flex flex-wrap items-center gap-2 font-mono text-[10px] text-slate-400 chronos-tabular">
                  <span>
                    Partitions:{' '}
                    <b
                      className={
                        snapshot.network.partitionGroups.length > 1
                          ? 'text-rose-400'
                          : 'text-emerald-300'
                      }
                    >
                      {snapshot.network.partitionGroups.length} group(s)
                    </b>
                  </span>
                  <span className="text-slate-700">|</span>
                  <span>
                    In-Flight: <b className="text-cyan-300">{snapshot.network.packetsInFlight.length}</b>
                  </span>
                  <span>
                    Delivered: <b className="text-emerald-300">{snapshot.network.totalPacketsDelivered}</b>
                  </span>
                  <span>
                    Dropped: <b className="text-rose-400">{snapshot.network.totalPacketsDropped}</b>
                  </span>
                </div>
              </div>

              {/* Quick Fault Injection & Workload Toolbar */}
              <div className="flex flex-wrap items-center gap-2 rounded-lg border border-slate-800/90 bg-[#030712]/90 p-2 font-mono text-[10px]">
                {/* Inject 2PC Transfer */}
                <div className="flex flex-wrap items-center gap-1 rounded border border-slate-800 bg-[#090f1f] px-2 py-1">
                  <ArrowRightLeft className="h-3 w-3 text-violet-400" />
                  <select
                    value={txFromAccount}
                    onChange={(e) => setTxFromAccount(e.target.value)}
                    aria-label="Transfer source account"
                    className="bg-transparent text-slate-200 focus:outline-none"
                  >
                    {ACCOUNT_OPTIONS.map((acct) => (
                      <option key={acct} value={acct} className="bg-[#090f1f]">
                        {acct.replace('acct-', '')}
                      </option>
                    ))}
                  </select>
                  <span className="text-slate-500">→</span>
                  <select
                    value={txToAccount}
                    onChange={(e) => setTxToAccount(e.target.value)}
                    aria-label="Transfer target account"
                    className="bg-transparent text-slate-200 focus:outline-none"
                  >
                    {ACCOUNT_OPTIONS.map((acct) => (
                      <option key={acct} value={acct} className="bg-[#090f1f]">
                        {acct.replace('acct-', '')}
                      </option>
                    ))}
                  </select>
                  <input
                    type="number"
                    min={1}
                    max={200000}
                    step={500}
                    value={txAmount}
                    onChange={(e) => setTxAmount(Math.max(1, Number(e.target.value) || 1))}
                    aria-label="Transfer amount"
                    className="w-16 rounded border border-slate-800 bg-[#030712] px-1 py-0.5 text-emerald-300 focus:border-cyan-400 focus:outline-none chronos-tabular"
                  />
                  <button
                    type="button"
                    onClick={() =>
                      handleInjectQuickFault(
                        {
                          type: 'INJECT_TRANSFER',
                          fromAccount: txFromAccount,
                          toAccount: txToAccount,
                          amount: txAmount,
                        },
                        `Manual 2PC transfer ${txFromAccount} -> ${txToAccount} ($${txAmount})`
                      )
                    }
                    className="rounded border border-violet-400/50 bg-violet-500/20 px-2 py-0.5 font-bold text-violet-200 hover:bg-violet-500/30"
                  >
                    Inject Transfer
                  </button>
                </div>

                {/* Write & Read Raft KV */}
                <div className="flex flex-wrap items-center gap-1 rounded border border-slate-800 bg-[#090f1f] px-2 py-1">
                  <Database className="h-3 w-3 text-cyan-400" />
                  <input
                    type="text"
                    value={kvKey}
                    onChange={(e) => setKvKey(e.target.value)}
                    aria-label="Raft KV key"
                    className="w-24 rounded border border-slate-800 bg-[#030712] px-1.5 py-0.5 text-cyan-200 focus:border-cyan-400 focus:outline-none"
                  />
                  <input
                    type="text"
                    value={kvValue}
                    onChange={(e) => setKvValue(e.target.value)}
                    aria-label="Raft KV value"
                    className="w-24 rounded border border-slate-800 bg-[#030712] px-1.5 py-0.5 text-slate-200 focus:border-cyan-400 focus:outline-none"
                  />
                  <button
                    type="button"
                    onClick={() =>
                      handleInjectQuickFault(
                        {
                          type: 'CLIENT_RAFT_WRITE',
                          key: kvKey.trim() || 'epoch-ledger',
                          value: kvValue.trim() || 'val',
                          clientId: 'workbench-client',
                        },
                        `Manual Raft write ${kvKey}=${kvValue}`
                      )
                    }
                    className="inline-flex items-center gap-1 rounded border border-cyan-400/50 bg-cyan-500/15 px-2 py-0.5 font-bold text-cyan-200 hover:bg-cyan-500/25"
                  >
                    <Send className="h-2.5 w-2.5" />
                    <span>Write Raft KV</span>
                  </button>
                  <select
                    value={readTargetNode}
                    onChange={(e) => setReadTargetNode(e.target.value)}
                    aria-label="Read target node"
                    className="rounded border border-slate-800 bg-[#030712] px-1 py-0.5 text-slate-300 focus:outline-none"
                  >
                    <option value="leader">Leader</option>
                    {sortedNodeIds.map((id) => (
                      <option key={id} value={id}>
                        {id}
                      </option>
                    ))}
                  </select>
                  <button
                    type="button"
                    onClick={() =>
                      handleInjectQuickFault(
                        {
                          type: 'CLIENT_RAFT_READ',
                          key: kvKey.trim() || 'epoch-ledger',
                          ...(readTargetNode !== 'leader' ? { targetNodeId: readTargetNode } : {}),
                          clientId: 'workbench-client',
                        },
                        `Manual Raft read ${kvKey} on ${readTargetNode}`
                      )
                    }
                    className="rounded border border-emerald-400/45 bg-emerald-500/15 px-2 py-0.5 font-bold text-emerald-200 hover:bg-emerald-500/25"
                  >
                    Read Raft KV
                  </button>
                </div>

                {/* CRDT Op */}
                <div className="flex flex-wrap items-center gap-1 rounded border border-slate-800 bg-[#090f1f] px-2 py-1">
                  <Sparkles className="h-3 w-3 text-emerald-400" />
                  <select
                    value={crdtNodeId}
                    onChange={(e) => setCrdtNodeId(e.target.value)}
                    aria-label="CRDT target node"
                    className="bg-transparent text-slate-200 focus:outline-none"
                  >
                    {sortedNodeIds.map((id) => (
                      <option key={id} value={id} className="bg-[#090f1f]">
                        {id}
                      </option>
                    ))}
                  </select>
                  <select
                    value={crdtOp}
                    onChange={(e) => setCrdtOp(e.target.value as CrdtOpKind)}
                    aria-label="CRDT operation"
                    className="bg-transparent text-emerald-300 focus:outline-none"
                  >
                    <option value="orset_add" className="bg-[#090f1f]">OR-Set +</option>
                    <option value="orset_remove" className="bg-[#090f1f]">OR-Set -</option>
                    <option value="counter_inc" className="bg-[#090f1f]">PN +Δ</option>
                    <option value="counter_dec" className="bg-[#090f1f]">PN -Δ</option>
                  </select>
                  {crdtOp === 'orset_add' || crdtOp === 'orset_remove' ? (
                    <input
                      type="text"
                      value={crdtValue}
                      onChange={(e) => setCrdtValue(e.target.value)}
                      aria-label="CRDT element value"
                      className="w-24 rounded border border-slate-800 bg-[#030712] px-1.5 py-0.5 text-emerald-200 focus:border-emerald-400 focus:outline-none"
                    />
                  ) : (
                    <input
                      type="number"
                      min={1}
                      max={100}
                      value={crdtDelta}
                      onChange={(e) => setCrdtDelta(Math.max(1, Number(e.target.value) || 1))}
                      aria-label="CRDT counter delta"
                      className="w-12 rounded border border-slate-800 bg-[#030712] px-1 py-0.5 text-emerald-200 focus:border-emerald-400 focus:outline-none chronos-tabular"
                    />
                  )}
                  <button
                    type="button"
                    onClick={() =>
                      handleInjectQuickFault(
                        {
                          type: 'CRDT_OP',
                          nodeId: crdtNodeId,
                          op: crdtOp,
                          ...(crdtOp === 'orset_add' || crdtOp === 'orset_remove'
                            ? { value: crdtValue.trim() || 'risk-flag' }
                            : { delta: crdtDelta }),
                        },
                        `CRDT ${crdtOp} on ${crdtNodeId}`
                      )
                    }
                    className="inline-flex items-center gap-1 rounded border border-emerald-400/50 bg-emerald-500/15 px-2 py-0.5 font-bold text-emerald-200 hover:bg-emerald-500/25"
                  >
                    <Plus className="h-2.5 w-2.5" />
                    <span>CRDT Op</span>
                  </button>
                </div>

                {/* Heal All Partitions */}
                <button
                  type="button"
                  onClick={() =>
                    handleInjectQuickFault(
                      { type: 'PARTITION_HEAL' },
                      'Heal all network partitions across cluster mesh'
                    )
                  }
                  className="inline-flex items-center gap-1 rounded border border-emerald-400/55 bg-emerald-500/20 px-2.5 py-1 font-bold text-emerald-200 hover:bg-emerald-500/30"
                >
                  <RefreshCw className="h-3 w-3" />
                  <span>Heal All Partitions</span>
                </button>
              </div>

              <div className="h-[410px] w-full sm:h-[440px]">
                <ClusterFabricCanvas
                  snapshot={snapshot}
                  selectedNodeId={selectedNodeId}
                  onSelectNode={setSelectedNodeId}
                  onToggleNodeCrash={handleToggleNodeCrash}
                  onInjectClockSkew={handleInjectClockSkew}
                  onToggleLinkPartition={handleToggleLinkPartition}
                />
              </div>
            </section>

            {/* CANVAS 2: SpaceTimeCanvas (Causal Lamport Space-Time Diagram) */}
            <section className="chronos-panel rounded-xl p-3 space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <Activity className="h-4 w-4 text-cyan-400" />
                  <h2 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                    Causal Lamport Space-Time Diagram &amp; Time-Travel Needle
                  </h2>
                </div>
                <span className="font-mono text-[10px] text-slate-400 chronos-tabular">
                  {snapshot.network.packetHistory.length} historical RPC vectors · Click or drag to seek
                </span>
              </div>
              <div className="h-[300px] w-full">
                <SpaceTimeCanvas
                  branch={activeBranch}
                  currentTick={snapshot.tick}
                  onSeekTick={handleSeekTick}
                />
              </div>
            </section>

            {/* CANVAS 3: MultiverseDagCanvas (Cosmic Multiverse Branching DAG) */}
            <section className="chronos-panel rounded-xl p-3 space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <GitBranch className="h-4 w-4 text-emerald-400" />
                  <h2 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                    Multiverse Branching DAG (Copy-on-Write Parallel Realities)
                  </h2>
                </div>
                <span className="font-mono text-[10px] text-slate-400 chronos-tabular">
                  {branches.length} reality branch{branches.length === 1 ? '' : 'es'} · Click any branch to switch
                </span>
              </div>
              <div className="h-[245px] w-full">
                <MultiverseDagCanvas
                  branches={branches}
                  activeBranchId={activeBranchId}
                  currentTick={snapshot.tick}
                  onSelectBranch={handleSelectBranch}
                />
              </div>
            </section>

            {/* LIVE TELEMETRY & LEDGER INSPECTOR TABS */}
            <section className="chronos-panel rounded-xl p-3 space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800/90 pb-2.5">
                <div className="flex items-center gap-2">
                  <Terminal className="h-4 w-4 text-cyan-400" />
                  <h2 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100">
                    Distributed State Telemetry &amp; Protocol Ledger
                  </h2>
                </div>

                <div className="flex flex-wrap items-center gap-1 rounded-lg border border-slate-800 bg-[#030712] p-0.5 font-mono text-[10.5px]">
                  {INSPECTOR_TABS.map((tab) => (
                    <button
                      key={tab.id}
                      type="button"
                      onClick={() => setInspectorTab(tab.id)}
                      className={`rounded-md px-2.5 py-1 transition-colors ${
                        inspectorTab === tab.id
                          ? 'bg-cyan-500/20 font-bold text-cyan-200 shadow-glow-cyan'
                          : 'text-slate-400 hover:text-slate-200'
                      }`}
                    >
                      {tab.label}
                    </button>
                  ))}
                </div>
              </div>

              {/* TAB 1: Raft Logs & Terms */}
              {inspectorTab === 'raft' && (
                <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">
                  {sortedNodeIds.map((nodeId) => {
                    const node = snapshot.raftNodes[nodeId];
                    if (!node) return null;
                    const clock = snapshot.clocks[nodeId];
                    const kvEntries = Object.entries(node.kvState);
                    return (
                      <div
                        key={nodeId}
                        className={`flex flex-col rounded-xl border p-3 font-mono text-[10.5px] ${
                          selectedNodeId === nodeId
                            ? 'border-cyan-400/60 bg-[#090f1f]'
                            : 'border-slate-800/90 bg-[#090f1f]/75'
                        }`}
                      >
                        <div className="flex items-center justify-between border-b border-slate-800 pb-1.5">
                          <button
                            type="button"
                            onClick={() => setSelectedNodeId(nodeId)}
                            className="font-bold text-cyan-300 hover:underline"
                          >
                            {node.nodeId}
                          </button>
                          <span
                            className={`rounded border px-1.5 py-0.5 text-[9.5px] font-bold uppercase ${getRoleBadgeClass(
                              node.role
                            )}`}
                          >
                            {node.role}
                          </span>
                        </div>

                        <div className="mt-2 grid grid-cols-2 gap-x-2 gap-y-1 text-[10px] text-slate-400 chronos-tabular">
                          <span>
                            Term: <b className="text-slate-100">{node.currentTerm}</b>
                          </span>
                          <span>
                            Fence: <b className="text-amber-300">{node.fencingToken}</b>
                          </span>
                          <span>
                            VotedFor: <b className="text-slate-200">{node.votedFor ?? '—'}</b>
                          </span>
                          <span>
                            Leader: <b className="text-amber-300">{node.leaderId ?? '—'}</b>
                          </span>
                          <span>
                            CommitIdx: <b className="text-emerald-300">{node.commitIndex}</b>
                          </span>
                          <span>
                            Applied: <b className="text-cyan-300">{node.lastApplied}</b>
                          </span>
                        </div>

                        {clock && (
                          <div className="mt-1.5 truncate rounded bg-[#030712] px-2 py-1 text-[9.5px] text-slate-400 chronos-tabular">
                            HLC: <b className="text-cyan-300">{HybridLogicalClock.format(clock.hlc)}</b>{' '}
                            {clock.skewOffsetMs !== 0 && (
                              <span className="text-rose-300">({clock.skewOffsetMs}ms)</span>
                            )}
                          </div>
                        )}

                        {kvEntries.length > 0 && (
                          <div className="mt-2 rounded border border-slate-800/80 bg-[#030712] p-1.5 text-[9.5px]">
                            <div className="text-slate-500">KV State ({kvEntries.length}):</div>
                            <div className="mt-0.5 max-h-14 space-y-0.5 overflow-y-auto">
                              {kvEntries.map(([k, v]) => (
                                <div key={k} className="truncate text-emerald-300">
                                  {k} = {JSON.stringify(v)}
                                </div>
                              ))}
                            </div>
                          </div>
                        )}

                        <div className="mt-2 flex-1">
                          <div className="mb-1 flex items-center justify-between text-[9.5px] text-slate-500">
                            <span>Replicated Log ({node.log.length})</span>
                            <span>idx:term · cmd</span>
                          </div>
                          <div className="max-h-32 space-y-1 overflow-y-auto pr-1">
                            {node.log.length === 0 ? (
                              <div className="text-[9.5px] text-slate-600">Empty log</div>
                            ) : (
                              node.log
                                .slice(-14)
                                .reverse()
                                .map((entry) => (
                                  <div
                                    key={`${entry.index}-${entry.term}-${entry.command.id}`}
                                    className={`flex items-center justify-between gap-1.5 rounded border px-1.5 py-0.5 text-[9.5px] chronos-tabular ${
                                      entry.committed
                                        ? 'border-emerald-500/30 bg-emerald-950/20 text-slate-200'
                                        : 'border-amber-500/30 bg-amber-950/15 text-amber-200'
                                    }`}
                                  >
                                    <span className="truncate">
                                      <b className="text-cyan-300">
                                        #{entry.index}:T{entry.term}
                                      </b>{' '}
                                      {entry.command.kind}
                                      {entry.command.key ? `(${entry.command.key})` : ''}
                                      {entry.command.txId ? `(${entry.command.txId})` : ''}
                                    </span>
                                    <span className="shrink-0 text-[9px] text-slate-400">
                                      {entry.applied ? 'APP' : entry.committed ? 'CMT' : 'UNCMT'}
                                    </span>
                                  </div>
                                ))
                            )}
                          </div>
                        </div>
                      </div>
                    );
                  })}
                </div>
              )}

              {/* TAB 2: Shards, WAL & 2PC Ledger */}
              {inspectorTab === 'ledger' && (
                <div className="space-y-4">
                  {/* 3 Storage Shards */}
                  <div className="grid grid-cols-1 gap-3 lg:grid-cols-3">
                    {sortedShardIds.map((shardId) => {
                      const shard = snapshot.shards[shardId];
                      if (!shard) return null;
                      const accounts = Object.values(shard.accounts);
                      const lockEntries = Object.entries(shard.activeLocks);
                      return (
                        <div
                          key={shardId}
                          className="rounded-xl border border-slate-800/90 bg-[#090f1f]/80 p-3 font-mono text-[10.5px]"
                        >
                          <div className="flex items-center justify-between border-b border-slate-800 pb-1.5">
                            <span className="font-bold text-violet-300">{shard.shardId}</span>
                            <span className="rounded border border-cyan-400/35 bg-cyan-500/10 px-1.5 py-0.5 text-[9.5px] text-cyan-200 chronos-tabular">
                              Max FT: {shard.highestFencingTokenSeen}
                            </span>
                          </div>

                          <div className="mt-1.5 flex items-center justify-between text-[10px] text-slate-400">
                            <span>
                              Leader: <b className="text-slate-200">{shard.leaderNodeId}</b>
                            </span>
                            <span>
                              Locks:{' '}
                              <b className={lockEntries.length > 0 ? 'text-amber-300' : 'text-slate-300'}>
                                {lockEntries.length}
                              </b>
                            </span>
                          </div>

                          {/* Accounts */}
                          <div className="mt-2 space-y-1">
                            {accounts.map((acct) => (
                              <div
                                key={acct.accountId}
                                className="flex items-center justify-between rounded border border-slate-800/80 bg-[#030712] px-2 py-1 text-[10px] chronos-tabular"
                              >
                                <div className="flex items-center gap-1.5">
                                  {acct.lockedByTxId && (
                                    <Lock className="h-3 w-3 text-amber-400" />
                                  )}
                                  <span className="text-slate-200">{acct.accountId}</span>
                                </div>
                                <div className="text-right">
                                  <span
                                    className={
                                      acct.balance < 0
                                        ? 'font-bold text-rose-400'
                                        : 'font-bold text-emerald-300'
                                    }
                                  >
                                    ${acct.balance.toLocaleString('en-US')}
                                  </span>
                                  {(acct.escrowLocked ?? 0) > 0 && (
                                    <span className="ml-1.5 text-[9.5px] text-violet-300">
                                      (+${(acct.escrowLocked ?? 0).toLocaleString('en-US')} esc)
                                    </span>
                                  )}
                                </div>
                              </div>
                            ))}
                          </div>

                          {/* Recent WAL */}
                          <div className="mt-2.5">
                            <div className="mb-1 text-[9.5px] uppercase tracking-wider text-slate-500">
                              Write-Ahead Log ({shard.wal.length} records)
                            </div>
                            <div className="max-h-28 space-y-1 overflow-y-auto pr-1">
                              {shard.wal.length === 0 ? (
                                <div className="text-[9.5px] text-slate-600">No WAL entries yet</div>
                              ) : (
                                shard.wal
                                  .slice(-10)
                                  .reverse()
                                  .map((rec) => (
                                    <div
                                      key={`${shard.shardId}-${rec.lsn}`}
                                      className="flex items-center justify-between gap-1 rounded border border-slate-800/80 bg-[#030712] px-1.5 py-0.5 text-[9.5px] chronos-tabular"
                                    >
                                      <span className="truncate text-slate-300">
                                        <b className="text-cyan-300">#{rec.lsn}</b> {rec.operation}{' '}
                                        {rec.accountId.replace('acct-', '')} ({rec.delta >= 0 ? '+' : ''}
                                        {rec.delta})
                                      </span>
                                      <span className="shrink-0 text-amber-300">
                                        FT:{rec.fencingToken} · T:{rec.tick}
                                      </span>
                                    </div>
                                  ))
                              )}
                            </div>
                          </div>
                        </div>
                      );
                    })}
                  </div>

                  {/* 2PC Transaction Ledger */}
                  <div className="rounded-xl border border-slate-800/90 bg-[#090f1f]/75 p-3">
                    <div className="mb-2 flex items-center justify-between font-mono text-[11px]">
                      <span className="font-bold uppercase tracking-wider text-slate-200">
                        2PC Cross-Shard Transaction Ledger ({transactionsList.length})
                      </span>
                      <span className="text-[10px] text-slate-400">
                        Atomic Prepare → Vote → Commit / Abort
                      </span>
                    </div>

                    {transactionsList.length === 0 ? (
                      <div className="py-4 text-center font-mono text-[10.5px] text-slate-500">
                        No 2PC transactions executed yet. Advance ticks or click &quot;Inject Transfer&quot;.
                      </div>
                    ) : (
                      <div className="max-h-52 overflow-auto">
                        <table className="w-full border-collapse text-left font-mono text-[10px] chronos-tabular">
                          <thead>
                            <tr className="border-b border-slate-800 text-[9.5px] uppercase text-slate-500">
                              <th className="py-1.5 pr-2">Tx ID</th>
                              <th className="py-1.5 pr-2">Status</th>
                              <th className="py-1.5 pr-2">Transfer Route</th>
                              <th className="py-1.5 pr-2">Amount</th>
                              <th className="py-1.5 pr-2">Fence</th>
                              <th className="py-1.5 pr-2">Votes</th>
                              <th className="py-1.5">Ticks / Reason</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-slate-800/60">
                            {transactionsList.map((tx) => (
                              <tr key={tx.txId} className="hover:bg-slate-900/50">
                                <td className="py-1.5 pr-2 font-bold text-cyan-300">{tx.txId}</td>
                                <td className="py-1.5 pr-2">
                                  <span
                                    className={`rounded border px-1.5 py-0.5 text-[9px] font-bold uppercase ${getTxStatusBadgeClass(
                                      tx.status
                                    )}`}
                                  >
                                    {tx.status}
                                  </span>
                                </td>
                                <td className="py-1.5 pr-2 text-slate-200">
                                  {tx.fromAccount.replace('acct-', '')} →{' '}
                                  {tx.toAccount.replace('acct-', '')}
                                </td>
                                <td className="py-1.5 pr-2 font-semibold text-emerald-300">
                                  ${tx.amount.toLocaleString('en-US')}
                                </td>
                                <td className="py-1.5 pr-2 text-amber-300">FT:{tx.fencingToken}</td>
                                <td className="py-1.5 pr-2 text-slate-400">
                                  {Object.entries(tx.participantVotes)
                                    .map(([s, v]) => `${s.replace('Shard-', '')}:${v}`)
                                    .join(', ')}
                                </td>
                                <td className="py-1.5 text-slate-400">
                                  T:{tx.startedTick}→{tx.updatedTick}
                                  {tx.abortReason ? ` · ${tx.abortReason}` : ''}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                </div>
              )}

              {/* TAB 3: CRDT Convergence */}
              {inspectorTab === 'crdt' && (
                <div className="space-y-3">
                  <div
                    className={`flex flex-wrap items-center justify-between gap-2 rounded-lg border px-3 py-2 font-mono text-[11px] ${
                      crdtsConverged
                        ? 'border-emerald-500/40 bg-emerald-950/20 text-emerald-200'
                        : 'border-amber-500/45 bg-amber-950/20 text-amber-200'
                    }`}
                  >
                    <div className="flex items-center gap-2">
                      {crdtsConverged ? (
                        <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                      ) : (
                        <AlertTriangle className="h-4 w-4 text-amber-400" />
                      )}
                      <span className="font-bold uppercase tracking-wider">
                        {crdtsConverged
                          ? 'Strong Eventual Consistency: All Active CRDT Replicas Converged'
                          : 'Replicas Diverged — Anti-Entropy Gossip Propagating Deltas'}
                      </span>
                    </div>
                    <span className="text-[10px] text-slate-400">
                      OR-Set (Add-Wins) + PN-Counter Join-Semilattice
                    </span>
                  </div>

                  <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">
                    {sortedNodeIds.map((nodeId) => {
                      const crdt = snapshot.crdtNodes[nodeId];
                      if (!crdt) return null;
                      const activeElements = queryORSet(crdt.orSet);
                      const counterVal = queryPNCounter(crdt.pnCounter);
                      const crashed = Boolean(snapshot.network.crashedNodes[nodeId]);
                      return (
                        <div
                          key={nodeId}
                          className="rounded-xl border border-slate-800/90 bg-[#090f1f]/80 p-3 font-mono text-[10.5px]"
                        >
                          <div className="flex items-center justify-between border-b border-slate-800 pb-1.5">
                            <span className="font-bold text-emerald-300">{nodeId}</span>
                            <span className="text-[9.5px] text-slate-400 chronos-tabular">
                              {crashed ? (
                                <span className="text-rose-400 font-bold">CRASHED</span>
                              ) : (
                                `Gen:${crdt.gossipGeneration} · Merge@T:${crdt.lastMergeTick}`
                              )}
                            </span>
                          </div>

                          <div className="mt-2 flex items-center justify-between rounded bg-[#030712] px-2.5 py-1.5 chronos-tabular">
                            <span className="text-slate-400">PN-Counter Value</span>
                            <span className="text-sm font-bold text-cyan-300">{counterVal}</span>
                          </div>

                          <div className="mt-2">
                            <div className="mb-1 text-[9.5px] uppercase text-slate-500">
                              OR-Set Active Members ({activeElements.length})
                            </div>
                            {activeElements.length === 0 ? (
                              <div className="rounded border border-dashed border-slate-800 px-2 py-1.5 text-[9.5px] text-slate-600">
                                ∅ Empty Set
                              </div>
                            ) : (
                              <div className="flex flex-wrap gap-1">
                                {activeElements.map((val) => (
                                  <span
                                    key={val}
                                    className="rounded border border-emerald-500/35 bg-emerald-500/15 px-1.5 py-0.5 text-[9.5px] text-emerald-200"
                                  >
                                    {val}
                                  </span>
                                ))}
                              </div>
                            )}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}

              {/* TAB 4: Packets & HLC Clocks */}
              {inspectorTab === 'packets' && (
                <div className="space-y-3">
                  {/* Clocks Strip */}
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-5">
                    {sortedNodeIds.map((nodeId) => {
                      const clk = snapshot.clocks[nodeId];
                      if (!clk) return null;
                      return (
                        <div
                          key={nodeId}
                          className="rounded-lg border border-slate-800/90 bg-[#090f1f]/80 p-2 font-mono text-[10px] chronos-tabular"
                        >
                          <div className="flex items-center justify-between">
                            <span className="font-bold text-cyan-300">{nodeId}</span>
                            <span
                              className={
                                clk.skewOffsetMs !== 0 ? 'font-bold text-rose-300' : 'text-slate-400'
                              }
                            >
                              {clk.skewOffsetMs >= 0 ? `+${clk.skewOffsetMs}` : clk.skewOffsetMs}ms
                            </span>
                          </div>
                          <div className="mt-1 text-[9.5px] text-slate-400">
                            Phys: <b className="text-slate-200">{Math.round(clk.localPhysicalMs)}ms</b> ·
                            Drift: <b className="text-slate-200">{clk.driftRate.toFixed(2)}x</b>
                          </div>
                          <div className="mt-0.5 truncate text-[9.5px] text-emerald-300">
                            HLC: {HybridLogicalClock.format(clk.hlc)}
                          </div>
                        </div>
                      );
                    })}
                  </div>

                  {/* Packet Filters */}
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-1.5 font-mono text-[10px]">
                      {(['all', 'raft', '2pc', 'crdt', 'dropped'] as const).map((f) => (
                        <button
                          key={f}
                          type="button"
                          onClick={() => setPacketFilter(f)}
                          className={`rounded-md border px-2 py-1 uppercase transition-colors ${
                            packetFilter === f
                              ? 'border-cyan-400/60 bg-cyan-500/20 font-bold text-cyan-200'
                              : 'border-slate-800 bg-[#030712] text-slate-400 hover:text-slate-200'
                          }`}
                        >
                          {f}
                        </button>
                      ))}
                    </div>
                    <span className="font-mono text-[10px] text-slate-500 chronos-tabular">
                      Showing latest {recentPackets.length} packets (Total sent:{' '}
                      {snapshot.network.totalPacketsSent})
                    </span>
                  </div>

                  <div className="max-h-64 overflow-auto rounded-lg border border-slate-800/90 bg-[#030712]">
                    <table className="w-full border-collapse text-left font-mono text-[10px] chronos-tabular">
                      <thead className="sticky top-0 bg-[#090f1f]">
                        <tr className="border-b border-slate-800 text-[9.5px] uppercase text-slate-500">
                          <th className="px-2 py-1.5">Seq</th>
                          <th className="px-2 py-1.5">Ticks</th>
                          <th className="px-2 py-1.5">Type</th>
                          <th className="px-2 py-1.5">Route</th>
                          <th className="px-2 py-1.5">Status</th>
                          <th className="px-2 py-1.5">HLC</th>
                          <th className="px-2 py-1.5">Payload</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-800/60">
                        {recentPackets.map((pkt) => (
                          <tr key={pkt.id} className="hover:bg-slate-900/60">
                            <td className="px-2 py-1 text-slate-500">#{pkt.seq}</td>
                            <td className="px-2 py-1 text-slate-300">
                              T{pkt.sentTick}→T{pkt.deliveredTick ?? pkt.deliverTick}
                            </td>
                            <td className="px-2 py-1 font-semibold text-cyan-300">{pkt.type}</td>
                            <td className="px-2 py-1 text-slate-200">
                              {pkt.from} → {pkt.to}
                            </td>
                            <td className="px-2 py-1">
                              <span
                                className={`rounded px-1.5 py-0.5 text-[9px] font-bold uppercase ${
                                  pkt.status === 'dropped'
                                    ? 'bg-rose-500/20 text-rose-300'
                                    : pkt.status === 'in_flight'
                                      ? 'bg-amber-500/20 text-amber-300'
                                      : 'bg-emerald-500/15 text-emerald-300'
                                }`}
                              >
                                {pkt.status}
                              </span>
                            </td>
                            <td className="px-2 py-1 text-slate-400">
                              {pkt.hlc.physicalMs}:{pkt.hlc.logical}
                            </td>
                            <td className="max-w-xs truncate px-2 py-1 text-slate-300">
                              {summarizePacketPayload(pkt)}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              {/* TAB 5: Events & Fault Schedule */}
              {inspectorTab === 'events' && (
                <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
                  {/* Fault Schedule */}
                  <div className="rounded-xl border border-slate-800/90 bg-[#090f1f]/75 p-3">
                    <div className="mb-2 flex items-center justify-between font-mono text-[11px]">
                      <span className="font-bold uppercase tracking-wider text-amber-300">
                        Fault &amp; Chaos Schedule ({snapshot.faultSchedule.length})
                      </span>
                      <span className="text-[10px] text-slate-400">Click tick to time-travel</span>
                    </div>
                    <div className="max-h-60 space-y-1.5 overflow-y-auto pr-1 font-mono text-[10px]">
                      {snapshot.faultSchedule.length === 0 ? (
                        <div className="py-4 text-center text-slate-500">
                          No scheduled faults in this universe.
                        </div>
                      ) : (
                        snapshot.faultSchedule
                          .slice()
                          .sort((a, b) => a.triggerTick - b.triggerTick)
                          .map((item) => (
                            <button
                              key={item.id}
                              type="button"
                              onClick={() => {
                                if (item.triggerTick <= activeBranch.headTick) {
                                  handleSeekTick(item.triggerTick);
                                }
                              }}
                              className={`flex w-full items-center justify-between gap-2 rounded-lg border px-2.5 py-1.5 text-left transition-colors ${
                                item.applied
                                  ? 'border-emerald-500/35 bg-emerald-950/15 text-slate-200'
                                  : 'border-slate-800 bg-[#030712] text-slate-400 hover:border-cyan-400/50'
                              }`}
                            >
                              <div className="flex min-w-0 items-center gap-2">
                                <span className="shrink-0 rounded bg-slate-800 px-1.5 py-0.5 text-[9.5px] font-bold text-cyan-300 chronos-tabular">
                                  T:{item.triggerTick}
                                </span>
                                <span className="shrink-0 rounded border border-slate-700 px-1 py-0.5 text-[9px] text-amber-300">
                                  {item.action.type}
                                </span>
                                <span className="truncate">{item.description}</span>
                              </div>
                              <span
                                className={`shrink-0 text-[9px] font-bold uppercase ${
                                  item.applied ? 'text-emerald-300' : 'text-slate-500'
                                }`}
                              >
                                {item.applied ? `APPLIED @${item.appliedTick ?? item.triggerTick}` : 'QUEUED'}
                              </span>
                            </button>
                          ))
                      )}
                    </div>
                  </div>

                  {/* Discrete Event Log */}
                  <div className="rounded-xl border border-slate-800/90 bg-[#090f1f]/75 p-3">
                    <div className="mb-2 flex items-center justify-between font-mono text-[11px]">
                      <span className="font-bold uppercase tracking-wider text-cyan-300">
                        DES Event Queue Log ({snapshot.eventLog.length} executed ·{' '}
                        {snapshot.pendingEvents.length} pending)
                      </span>
                    </div>
                    <div className="max-h-60 space-y-1 overflow-y-auto pr-1 font-mono text-[10px]">
                      {recentEvents.map((ev) => (
                        <div
                          key={ev.id}
                          className="flex items-center justify-between gap-2 rounded border border-slate-800/80 bg-[#030712] px-2 py-1 chronos-tabular"
                        >
                          <div className="min-w-0">
                            <span className="text-slate-500">#{ev.seq}</span>{' '}
                            <span className="font-bold text-cyan-300">
                              T:{ev.executedTick ?? ev.scheduledTick}
                            </span>{' '}
                            <span className="text-violet-300">{ev.kind}</span>{' '}
                            <span className="text-slate-300">{ev.description}</span>
                          </div>
                          <span className="shrink-0 text-[9px] text-slate-500">
                            {ev.targetNodeId}
                          </span>
                        </div>
                      ))}
                    </div>
                  </div>
                </div>
              )}
            </section>
          </div>

          {/* RIGHT INSPECTOR COLUMN: Formal TLA+ Prover, Protocol Toggle Lab, Monte Carlo & ddmin */}
          <aside className="xl:col-span-5">
            <div className="xl:sticky xl:top-[132px]">
              <FormalProverPanel
                snapshot={snapshot}
                activeBranch={activeBranch}
                onToggleProtocolFlag={handleToggleProtocolFlag}
                onForkAtCurrentTick={handleForkAtCurrentTick}
                onRunMonteCarloHunt={handleRunMonteCarloHunt}
                onRunShrinker={handleRunShrinker}
                onSelectBrokenSeed={handleSelectBrokenSeed}
                onSeekTick={handleSeekTick}
                huntReport={huntReport}
                shrinkResult={shrinkResult}
                isHunting={isHunting}
                isShrinking={isShrinking}
              />
            </div>
          </aside>
        </div>
      </main>

      {/* =================================================================== */}
      {/* CRYPTOGRAPHIC MERKLE & PARALLEL UNIVERSE DIFF MODAL                 */}
      {/* =================================================================== */}
      <MerkleAndDiffModal
        isOpen={merkleModalOpen}
        onClose={() => setMerkleModalOpen(false)}
        snapshot={snapshot}
        branches={branches}
        activeBranchId={activeBranchId}
        initialTab={merkleModalTab}
      />
    </div>
  );
}
