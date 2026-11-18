'use client';

import React, { useEffect, useMemo, useState } from 'react';
import {
  ArrowLeftRight,
  Binary,
  Check,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Copy,
  Database,
  GitCompare,
  Layers,
  RefreshCw,
  Search,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  X,
  XCircle,
} from 'lucide-react';
import { merkleVerifier } from '../core/merkle';
import type {
  ClusterSnapshot,
  ClusterStateDiff,
  DiffChangeKind,
  DiffSubsystem,
  MerkleInclusionProof,
  MerkleNode,
  StateDiffEntry,
  UniverseBranch,
} from '../core/types';

export interface MerkleAndDiffModalProps {
  isOpen: boolean;
  onClose: () => void;
  snapshot: ClusterSnapshot;
  branches: UniverseBranch[];
  activeBranchId: string;
  initialTab?: 'merkle' | 'diff';
  mode?: 'modal' | 'embedded';
}

interface TamperSimulationState {
  tamperedProof: MerkleInclusionProof;
  originalNibble: string;
  tamperedNibble: string;
  verificationPassed: boolean;
}

const SUBSYSTEM_FILTER_OPTIONS: ReadonlyArray<{
  id: 'all' | DiffSubsystem;
  label: string;
}> = [
  { id: 'all', label: 'All' },
  { id: 'raft', label: 'raft' },
  { id: 'shards', label: 'shards' },
  { id: 'transactions', label: 'transactions' },
  { id: 'crdt', label: 'crdt' },
  { id: 'invariants', label: 'invariants' },
  { id: 'network', label: 'network' },
  { id: 'clocks', label: 'clocks' },
  { id: 'prng', label: 'prng' },
  { id: 'events', label: 'events' },
];

function formatBytes(byteSize?: number): string {
  if (byteSize === undefined || !Number.isFinite(byteSize)) {
    return '--';
  }
  if (byteSize < 1024) {
    return `${byteSize} B`;
  }
  return `${(byteSize / 1024).toFixed(1)} KB`;
}

function formatJsonPreview(
  value: unknown,
  maxChars = 2800
): { text: string; truncated: boolean; totalChars: number } {
  const full = value === undefined ? 'undefined' : JSON.stringify(value, null, 2);
  if (full.length <= maxChars) {
    return { text: full, truncated: false, totalChars: full.length };
  }
  return {
    text: `${full.slice(0, maxChars)}\n... [truncated ${full.length - maxChars} chars]`,
    truncated: true,
    totalChars: full.length,
  };
}

function collectDisplayChildren(node: MerkleNode, showPairNodes: boolean): MerkleNode[] {
  const children = node.children ?? [];
  if (showPairNodes) {
    return children;
  }
  const flattened: MerkleNode[] = [];
  const unwrap = (candidate: MerkleNode): void => {
    if (candidate.path.includes('.__pair_') && candidate.children && candidate.children.length > 0) {
      for (const grandChild of candidate.children) {
        unwrap(grandChild);
      }
      return;
    }
    flattened.push(candidate);
  };
  for (const child of children) {
    unwrap(child);
  }
  return flattened;
}

function collectExpandablePaths(node: MerkleNode, showPairNodes: boolean): string[] {
  const paths: string[] = [];
  const visit = (cur: MerkleNode): void => {
    const visibleChildren = collectDisplayChildren(cur, showPairNodes);
    if (visibleChildren.length > 0) {
      paths.push(cur.path);
      for (const child of visibleChildren) {
        visit(child);
      }
    }
  };
  visit(node);
  return paths;
}

function collectLeafPaths(node: MerkleNode): string[] {
  const leaves: string[] = [];
  const visit = (cur: MerkleNode): void => {
    if (cur.kind === 'leaf') {
      leaves.push(cur.path);
      return;
    }
    if (cur.children) {
      for (const child of cur.children) {
        visit(child);
      }
    }
  };
  visit(node);
  return leaves;
}

function extractLeafValue(snapshot: ClusterSnapshot, path: string): unknown {
  if (path === 'prng') return snapshot.prng;
  if (path === 'protocolFlags') return snapshot.protocolFlags;
  if (path === 'waitForGraph') return snapshot.waitForGraph;
  if (path === 'pendingEvents') return snapshot.pendingEvents;
  if (path === 'faultSchedule') return snapshot.faultSchedule;
  if (path === 'linearizabilityHistory') return snapshot.linearizabilityHistory;
  if (path === 'violations') return snapshot.violations;

  if (path === 'clocks') return snapshot.clocks;
  if (path.startsWith('clocks.')) {
    return snapshot.clocks[path.slice('clocks.'.length)];
  }

  if (path === 'network.nodeIds') return snapshot.network.nodeIds;
  if (path === 'network.partitionGroups') return snapshot.network.partitionGroups;
  if (path === 'network.crashedNodes') return snapshot.network.crashedNodes;
  if (path === 'network.pausedNodes') return snapshot.network.pausedNodes;
  if (path === 'network.links') return snapshot.network.links;
  if (path === 'network.packetsInFlight') return snapshot.network.packetsInFlight;
  if (path === 'network.packetHistory') return snapshot.network.packetHistory;
  if (path === 'network.counters') {
    return {
      totalPacketsSent: snapshot.network.totalPacketsSent,
      totalPacketsDelivered: snapshot.network.totalPacketsDelivered,
      totalPacketsDropped: snapshot.network.totalPacketsDropped,
      totalPacketsDuplicated: snapshot.network.totalPacketsDuplicated,
      totalPacketsCorrupted: snapshot.network.totalPacketsCorrupted,
    };
  }

  if (path === 'raftNodes') return snapshot.raftNodes;
  if (path.startsWith('raftNodes.')) {
    return snapshot.raftNodes[path.slice('raftNodes.'.length)];
  }

  if (path === 'shards') return snapshot.shards;
  if (path.startsWith('shards.')) {
    const key = path.slice('shards.'.length) as keyof ClusterSnapshot['shards'];
    return snapshot.shards[key];
  }

  if (path === 'transactions') return snapshot.transactions;
  if (path.startsWith('transactions.')) {
    return snapshot.transactions[path.slice('transactions.'.length)];
  }

  if (path === 'crdtNodes') return snapshot.crdtNodes;
  if (path.startsWith('crdtNodes.')) {
    return snapshot.crdtNodes[path.slice('crdtNodes.'.length)];
  }

  if (path === 'invariantReports') return snapshot.invariantReports;
  if (path.startsWith('invariantReports.')) {
    const key = path.slice('invariantReports.'.length) as keyof ClusterSnapshot['invariantReports'];
    return snapshot.invariantReports[key];
  }

  return undefined;
}

function buildTamperedProof(proof: MerkleInclusionProof): TamperSimulationState {
  const originalNibble = proof.leafHash.charAt(0) || '0';
  const parsed = Number.parseInt(originalNibble, 16);
  const safeParsed = Number.isNaN(parsed) ? 0 : parsed;
  const tamperedNibble = (safeParsed ^ 0x1).toString(16);
  const tamperedLeafHash = `${tamperedNibble}${proof.leafHash.slice(1)}`;

  const tamperedProof: MerkleInclusionProof = {
    rootHash: proof.rootHash,
    targetPath: proof.targetPath,
    leafHash: tamperedLeafHash,
    steps: proof.steps.map((step) => ({ ...step })),
    // Keep original verified flag to prove verifyInclusionProof recomputes hashes instead of trusting metadata.
    verified: proof.verified,
  };

  const verificationPassed = merkleVerifier.verifyInclusionProof(tamperedProof);
  return {
    tamperedProof,
    originalNibble,
    tamperedNibble,
    verificationPassed,
  };
}

function getBranchTicks(
  branch: UniverseBranch | undefined,
  activeBranchId: string,
  liveSnapshot: ClusterSnapshot
): number[] {
  if (!branch) {
    return [];
  }
  const tickSet = new Set<number>(branch.recordedTicks);
  for (const rawKey of Object.keys(branch.snapshotsByTick)) {
    const num = Number(rawKey);
    if (Number.isFinite(num)) {
      tickSet.add(num);
    }
  }
  if (branch.id === activeBranchId) {
    tickSet.add(liveSnapshot.tick);
  }
  return Array.from(tickSet).sort((a, b) => a - b);
}

function resolveBranchSnapshot(
  branch: UniverseBranch | undefined,
  tick: number,
  activeBranchId: string,
  liveSnapshot: ClusterSnapshot
): ClusterSnapshot | null {
  if (!branch) {
    return null;
  }
  if (branch.id === activeBranchId && tick === liveSnapshot.tick) {
    return liveSnapshot;
  }
  const exact = branch.snapshotsByTick[tick];
  if (exact) {
    return exact;
  }
  const ticks = getBranchTicks(branch, activeBranchId, liveSnapshot);
  if (ticks.length === 0) {
    return branch.id === activeBranchId ? liveSnapshot : null;
  }
  const nearest = ticks.reduce((best, candidate) =>
    Math.abs(candidate - tick) < Math.abs(best - tick) ? candidate : best
  );
  if (branch.id === activeBranchId && nearest === liveSnapshot.tick) {
    return liveSnapshot;
  }
  return branch.snapshotsByTick[nearest] ?? null;
}

interface MerkleTreeRowProps {
  node: MerkleNode;
  depth: number;
  expandedPaths: Set<string>;
  selectedLeafPath: string | null;
  showPairNodes: boolean;
  onToggleExpand: (path: string) => void;
  onSelectLeaf: (path: string) => void;
}

function MerkleTreeRow({
  node,
  depth,
  expandedPaths,
  selectedLeafPath,
  showPairNodes,
  onToggleExpand,
  onSelectLeaf,
}: MerkleTreeRowProps) {
  const children = collectDisplayChildren(node, showPairNodes);
  const isExpandable = children.length > 0;
  const isExpanded = expandedPaths.has(node.path);
  const isSelected = node.kind === 'leaf' && selectedLeafPath === node.path;
  const isPairNode = node.path.includes('.__pair_');

  const kindBadgeClass =
    node.kind === 'root'
      ? 'border-cyan-400/50 bg-cyan-500/15 text-cyan-300'
      : node.kind === 'branch'
        ? isPairNode
          ? 'border-slate-700 bg-slate-800/70 text-slate-400'
          : 'border-violet-500/40 bg-violet-500/15 text-violet-300'
        : 'border-emerald-400/40 bg-emerald-500/15 text-emerald-300';

  return (
    <div>
      <button
        type="button"
        onClick={() => {
          if (node.kind === 'leaf') {
            onSelectLeaf(node.path);
          } else if (isExpandable) {
            onToggleExpand(node.path);
          }
        }}
        style={{ paddingLeft: `${depth * 14 + 8}px` }}
        className={`group flex w-full items-center justify-between gap-2 rounded-md border px-2 py-1.5 text-left font-mono text-[11px] transition-colors ${
          isSelected
            ? 'border-cyan-400/70 bg-cyan-950/40 text-cyan-100 shadow-glow-cyan'
            : 'border-transparent hover:border-slate-800 hover:bg-slate-900/70 text-slate-300'
        }`}
      >
        <div className="flex min-w-0 items-center gap-1.5">
          {isExpandable ? (
            <span
              onClick={(e) => {
                e.stopPropagation();
                onToggleExpand(node.path);
              }}
              className="flex h-4 w-4 shrink-0 items-center justify-center rounded text-slate-400 hover:bg-slate-800 hover:text-cyan-300"
            >
              {isExpanded ? <ChevronDown className="h-3.5 w-3.5" /> : <ChevronRight className="h-3.5 w-3.5" />}
            </span>
          ) : (
            <span className="h-4 w-4 shrink-0 text-center text-[10px] text-emerald-400/70">•</span>
          )}

          <span className={`shrink-0 rounded border px-1 py-0.5 text-[9px] font-bold uppercase ${kindBadgeClass}`}>
            {isPairNode ? 'PAIR' : node.kind}
          </span>

          <span className="truncate font-semibold text-slate-100">{node.label}</span>
          {node.path !== node.label && !isPairNode && (
            <span className="hidden truncate text-[10px] text-slate-500 xl:inline">
              {node.path}
            </span>
          )}
        </div>

        <div className="flex shrink-0 items-center gap-2 text-[10px]">
          <span className="rounded bg-slate-900/90 px-1.5 py-0.5 text-slate-400">
            {formatBytes(node.byteSize)}
          </span>
          <span className="text-cyan-300/90">
            {node.hash.slice(0, 10)}…{node.hash.slice(-4)}
          </span>
        </div>
      </button>

      {isExpandable && isExpanded && (
        <div className="mt-0.5 space-y-0.5">
          {children.map((child) => (
            <MerkleTreeRow
              key={child.path}
              node={child}
              depth={depth + 1}
              expandedPaths={expandedPaths}
              selectedLeafPath={selectedLeafPath}
              showPairNodes={showPairNodes}
              onToggleExpand={onToggleExpand}
              onSelectLeaf={onSelectLeaf}
            />
          ))}
        </div>
      )}
    </div>
  );
}

interface DiffEntryCardProps {
  entry: StateDiffEntry;
}

function DiffEntryCard({ entry }: DiffEntryCardProps) {
  const [expandedJson, setExpandedJson] = useState(false);

  const kindStyle =
    entry.kind === 'added'
      ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-300'
      : entry.kind === 'removed'
        ? 'border-rose-500/40 bg-rose-500/15 text-rose-300'
        : 'border-amber-500/40 bg-amber-500/15 text-amber-300';

  const maxChars = expandedJson ? 24000 : 1200;
  const beforePreview = formatJsonPreview(entry.beforeValue, maxChars);
  const afterPreview = formatJsonPreview(entry.afterValue, maxChars);
  const canExpand = beforePreview.truncated || afterPreview.truncated;

  return (
    <div className="rounded-lg border border-slate-800/90 bg-[#090f1f]/80 p-3">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800/80 pb-2">
        <div className="flex min-w-0 flex-wrap items-center gap-2 font-mono text-[11px]">
          <span className={`rounded border px-1.5 py-0.5 text-[9.5px] font-bold uppercase ${kindStyle}`}>
            {entry.kind}
          </span>
          <span className="rounded border border-violet-500/35 bg-violet-500/10 px-1.5 py-0.5 text-[9.5px] text-violet-300">
            {entry.subsystem}
          </span>
          <span className="truncate font-semibold text-cyan-300">{entry.path}</span>
        </div>

        <div className="flex items-center gap-2 font-mono text-[10px] text-slate-400">
          {entry.beforeHash && (
            <span title={`Before SHA-256: ${entry.beforeHash}`} className="rounded bg-slate-900 px-1.5 py-0.5 text-rose-300/90">
              A:#{entry.beforeHash.slice(0, 10)}
            </span>
          )}
          {entry.afterHash && (
            <span title={`After SHA-256: ${entry.afterHash}`} className="rounded bg-slate-900 px-1.5 py-0.5 text-emerald-300/90">
              B:#{entry.afterHash.slice(0, 10)}
            </span>
          )}
          {canExpand && (
            <button
              type="button"
              onClick={() => setExpandedJson((prev) => !prev)}
              className="rounded border border-slate-700 bg-slate-900 px-2 py-0.5 text-[10px] text-cyan-300 hover:border-cyan-400/50"
            >
              {expandedJson ? 'Compact' : 'Expand JSON'}
            </button>
          )}
        </div>
      </div>

      <p className="mt-1.5 font-mono text-[10.5px] text-slate-400">{entry.summary}</p>

      <div className="mt-2.5 grid grid-cols-1 gap-2.5 md:grid-cols-2">
        <div className="rounded-md border border-rose-500/20 bg-[#030712]/90 p-2">
          <div className="mb-1 flex items-center justify-between font-mono text-[9.5px] uppercase tracking-wider text-rose-300/90">
            <span>Universe A (Before)</span>
            {entry.beforeHash && <span className="text-slate-500">{entry.beforeHash.slice(0, 12)}</span>}
          </div>
          <pre className="max-h-56 overflow-auto whitespace-pre-wrap break-all font-mono text-[10.5px] leading-relaxed text-slate-300">
            {entry.kind === 'added' ? '— (absent in Universe A) —' : beforePreview.text}
          </pre>
        </div>

        <div className="rounded-md border border-emerald-500/20 bg-[#030712]/90 p-2">
          <div className="mb-1 flex items-center justify-between font-mono text-[9.5px] uppercase tracking-wider text-emerald-300/90">
            <span>Universe B (After)</span>
            {entry.afterHash && <span className="text-slate-500">{entry.afterHash.slice(0, 12)}</span>}
          </div>
          <pre className="max-h-56 overflow-auto whitespace-pre-wrap break-all font-mono text-[10.5px] leading-relaxed text-slate-200">
            {entry.kind === 'removed' ? '— (removed in Universe B) —' : afterPreview.text}
          </pre>
        </div>
      </div>
    </div>
  );
}

export function MerkleAndDiffModal({
  isOpen,
  onClose,
  snapshot,
  branches,
  activeBranchId,
  initialTab = 'merkle',
  mode = 'modal',
}: MerkleAndDiffModalProps) {
  const [activeTab, setActiveTab] = useState<'merkle' | 'diff'>(initialTab);
  const [showPairNodes, setShowPairNodes] = useState(false);
  const [expandedPaths, setExpandedPaths] = useState<Set<string>>(
    () => new Set(['root', 'raftNodes', 'shards', 'network'])
  );
  const [selectedLeafPath, setSelectedLeafPath] = useState<string | null>(null);
  const [tamperSim, setTamperSim] = useState<TamperSimulationState | null>(null);
  const [copiedHashKey, setCopiedHashKey] = useState<string | null>(null);
  const [showLeafPayload, setShowLeafPayload] = useState(true);

  const [baseBranchId, setBaseBranchId] = useState<string>(() => {
    const active = branches.find((b) => b.id === activeBranchId);
    if (active?.parentBranchId && branches.some((b) => b.id === active.parentBranchId)) {
      return active.parentBranchId;
    }
    return branches.find((b) => b.id !== activeBranchId)?.id ?? activeBranchId;
  });
  const [baseTick, setBaseTick] = useState<number>(() => {
    const active = branches.find((b) => b.id === activeBranchId);
    if (active?.parentBranchId) {
      const parent = branches.find((b) => b.id === active.parentBranchId);
      const parentTicks = getBranchTicks(parent, activeBranchId, snapshot);
      if (parentTicks.includes(active.forkTick)) {
        return active.forkTick;
      }
      return parentTicks[parentTicks.length - 1] ?? snapshot.tick;
    }
    const ticks = getBranchTicks(active, activeBranchId, snapshot);
    return ticks[0] ?? snapshot.tick;
  });
  const [targetBranchId, setTargetBranchId] = useState<string>(activeBranchId);
  const [targetTick, setTargetTick] = useState<number>(snapshot.tick);
  const [diffSelectionTouched, setDiffSelectionTouched] = useState(false);
  const [subsystemFilter, setSubsystemFilter] = useState<'all' | DiffSubsystem>('all');
  const [kindFilter, setKindFilter] = useState<'all' | DiffChangeKind>('all');
  const [pathQuery, setPathQuery] = useState('');

  useEffect(() => {
    if (isOpen) {
      setActiveTab(initialTab);
    }
  }, [isOpen, initialTab]);

  useEffect(() => {
    if (!isOpen || mode === 'embedded') {
      return;
    }
    const onKeyDown = (e: KeyboardEvent): void => {
      if (e.key === 'Escape') {
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [isOpen, mode, onClose]);

  const activeBranch = useMemo(
    () => branches.find((b) => b.id === activeBranchId) ?? branches[0],
    [branches, activeBranchId]
  );

  const merkleTree = useMemo(
    () => merkleVerifier.computeSnapshotMerkleTree(snapshot),
    [snapshot]
  );

  const allLeafPaths = useMemo(() => collectLeafPaths(merkleTree), [merkleTree]);

  useEffect(() => {
    if (allLeafPaths.length === 0) {
      setSelectedLeafPath(null);
      return;
    }
    if (!selectedLeafPath || !allLeafPaths.includes(selectedLeafPath)) {
      const preferred =
        allLeafPaths.find((p) => p.startsWith('raftNodes.')) ??
        allLeafPaths.find((p) => p.startsWith('shards.')) ??
        allLeafPaths[0];
      setSelectedLeafPath(preferred ?? null);
      setTamperSim(null);
    }
  }, [allLeafPaths, selectedLeafPath]);

  const inclusionProof = useMemo(() => {
    if (!selectedLeafPath) {
      return null;
    }
    return merkleVerifier.generateInclusionProof(merkleTree, selectedLeafPath);
  }, [merkleTree, selectedLeafPath]);

  const authenticVerified = useMemo(() => {
    if (!inclusionProof) {
      return false;
    }
    return merkleVerifier.verifyInclusionProof(inclusionProof);
  }, [inclusionProof]);

  useEffect(() => {
    setTamperSim(null);
  }, [selectedLeafPath, merkleTree.hash]);

  const selectedLeafPayload = useMemo(() => {
    if (!selectedLeafPath) {
      return undefined;
    }
    return extractLeafValue(snapshot, selectedLeafPath);
  }, [snapshot, selectedLeafPath]);

  // Keep Universe A vs B branch/tick selectors initialized to sensible defaults.
  useEffect(() => {
    if (branches.length === 0) {
      return;
    }
    const baseExists = branches.some((b) => b.id === baseBranchId);
    const targetExists = branches.some((b) => b.id === targetBranchId);

    const active = branches.find((b) => b.id === activeBranchId) ?? branches[0];
    const nextTargetBranch = targetExists
      ? branches.find((b) => b.id === targetBranchId) ?? active
      : active;

    let nextBaseBranch = baseExists
      ? branches.find((b) => b.id === baseBranchId)
      : undefined;

    if (!diffSelectionTouched && branches.length > 1) {
      const preferredParent = active?.parentBranchId
        ? branches.find((b) => b.id === active.parentBranchId)
        : undefined;
      nextBaseBranch =
        preferredParent ?? branches.find((b) => b.id !== nextTargetBranch.id) ?? nextTargetBranch;
    } else if (!nextBaseBranch) {
      nextBaseBranch =
        branches.find((b) => b.id !== nextTargetBranch.id) ?? nextTargetBranch;
    }

    if (nextBaseBranch && nextBaseBranch.id !== baseBranchId) {
      setBaseBranchId(nextBaseBranch.id);
      const bTicks = getBranchTicks(nextBaseBranch, activeBranchId, snapshot);
      const defaultBaseTick =
        nextTargetBranch.id !== nextBaseBranch.id
          ? bTicks.includes(nextTargetBranch.forkTick)
            ? nextTargetBranch.forkTick
            : bTicks[bTicks.length - 1] ?? snapshot.tick
          : bTicks[0] ?? snapshot.tick;
      setBaseTick(defaultBaseTick);
    }

    if (nextTargetBranch.id !== targetBranchId) {
      setTargetBranchId(nextTargetBranch.id);
      const tTicks = getBranchTicks(nextTargetBranch, activeBranchId, snapshot);
      setTargetTick(tTicks[tTicks.length - 1] ?? snapshot.tick);
    }
  }, [branches, activeBranchId, baseBranchId, targetBranchId, diffSelectionTouched, snapshot]);

  const baseBranchObj = useMemo(
    () => branches.find((b) => b.id === baseBranchId) ?? branches[0],
    [branches, baseBranchId]
  );
  const targetBranchObj = useMemo(
    () => branches.find((b) => b.id === targetBranchId) ?? branches[0],
    [branches, targetBranchId]
  );

  const baseAvailableTicks = useMemo(
    () => getBranchTicks(baseBranchObj, activeBranchId, snapshot),
    [baseBranchObj, activeBranchId, snapshot]
  );
  const targetAvailableTicks = useMemo(
    () => getBranchTicks(targetBranchObj, activeBranchId, snapshot),
    [targetBranchObj, activeBranchId, snapshot]
  );

  useEffect(() => {
    if (baseAvailableTicks.length > 0 && !baseAvailableTicks.includes(baseTick)) {
      setBaseTick(baseAvailableTicks[0] ?? 0);
    }
  }, [baseAvailableTicks, baseTick]);

  useEffect(() => {
    if (targetAvailableTicks.length > 0 && !targetAvailableTicks.includes(targetTick)) {
      setTargetTick(targetAvailableTicks[targetAvailableTicks.length - 1] ?? 0);
    }
  }, [targetAvailableTicks, targetTick]);

  const baseSnapshot = useMemo(
    () => resolveBranchSnapshot(baseBranchObj, baseTick, activeBranchId, snapshot),
    [baseBranchObj, baseTick, activeBranchId, snapshot]
  );
  const targetSnapshot = useMemo(
    () => resolveBranchSnapshot(targetBranchObj, targetTick, activeBranchId, snapshot),
    [targetBranchObj, targetTick, activeBranchId, snapshot]
  );

  const stateDiff: ClusterStateDiff | null = useMemo(() => {
    if (!baseSnapshot || !targetSnapshot) {
      return null;
    }
    return merkleVerifier.diffSnapshots(baseSnapshot, targetSnapshot);
  }, [baseSnapshot, targetSnapshot]);

  const subsystemCounts = useMemo(() => {
    const counts: Record<string, number> = { all: stateDiff?.entries.length ?? 0 };
    if (stateDiff) {
      for (const entry of stateDiff.entries) {
        counts[entry.subsystem] = (counts[entry.subsystem] ?? 0) + 1;
      }
    }
    return counts;
  }, [stateDiff]);

  const filteredDiffEntries = useMemo(() => {
    if (!stateDiff) {
      return [];
    }
    const q = pathQuery.trim().toLowerCase();
    return stateDiff.entries.filter((entry) => {
      if (subsystemFilter !== 'all' && entry.subsystem !== subsystemFilter) {
        return false;
      }
      if (kindFilter !== 'all' && entry.kind !== kindFilter) {
        return false;
      }
      if (q && !entry.path.toLowerCase().includes(q) && !entry.summary.toLowerCase().includes(q)) {
        return false;
      }
      return true;
    });
  }, [stateDiff, subsystemFilter, kindFilter, pathQuery]);

  if (!isOpen) {
    return null;
  }

  const handleCopy = (key: string, text: string): void => {
    if (typeof navigator !== 'undefined' && navigator.clipboard) {
      void navigator.clipboard.writeText(text);
    }
    setCopiedHashKey(key);
    window.setTimeout(() => {
      setCopiedHashKey((prev) => (prev === key ? null : prev));
    }, 1500);
  };

  const handleToggleExpand = (path: string): void => {
    setExpandedPaths((prev) => {
      const next = new Set(prev);
      if (next.has(path)) {
        next.delete(path);
      } else {
        next.add(path);
      }
      return next;
    });
  };

  const handleExpandAll = (): void => {
    setExpandedPaths(new Set(collectExpandablePaths(merkleTree, showPairNodes)));
  };

  const handleCollapseAll = (): void => {
    setExpandedPaths(new Set(['root']));
  };

  const handleSimulateTamper = (): void => {
    if (!inclusionProof) {
      return;
    }
    setTamperSim(buildTamperedProof(inclusionProof));
  };

  const handleSwapUniverses = (): void => {
    setDiffSelectionTouched(true);
    setBaseBranchId(targetBranchId);
    setTargetBranchId(baseBranchId);
    setBaseTick(targetTick);
    setTargetTick(baseTick);
  };

  const activeProof = tamperSim ? tamperSim.tamperedProof : inclusionProof;
  const activeProofVerified = tamperSim ? tamperSim.verificationPassed : authenticVerified;
  const leafPayloadPreview = formatJsonPreview(selectedLeafPayload, 3000);

  const panelContent = (
    <div
      className={`flex w-full flex-col overflow-hidden bg-[#030712] text-slate-100 ${
        mode === 'embedded'
          ? 'h-full rounded-xl border border-slate-800/90'
          : 'max-h-[90vh] max-w-7xl rounded-2xl border border-cyan-500/30 shadow-2xl shadow-cyan-950/50'
      }`}
    >
      {/* Header */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800/90 bg-[#090f1f]/95 px-4 py-3">
        <div className="flex flex-wrap items-center gap-3">
          <div className="flex h-8 w-8 items-center justify-center rounded-lg border border-cyan-400/40 bg-cyan-500/10 text-cyan-400 shadow-glow-cyan">
            <Binary className="h-4 w-4" />
          </div>
          <div>
            <h2 className="font-mono text-xs font-bold uppercase tracking-wider text-slate-100 sm:text-sm">
              Cryptographic Merkle &amp; Multiverse Diff Inspector
            </h2>
            <div className="mt-0.5 flex flex-wrap items-center gap-2 font-mono text-[10.5px] text-slate-400">
              <span className="text-cyan-300">
                {activeBranch?.name ?? activeBranchId}
              </span>
              <span className="text-slate-600">|</span>
              <span>Tick {snapshot.tick}</span>
              <span className="text-slate-600">|</span>
              <span className="text-emerald-300">
                Root #{merkleTree.hash.slice(0, 12)}…
              </span>
            </div>
          </div>
        </div>

        <div className="flex items-center gap-2">
          <div className="flex rounded-lg border border-slate-800 bg-[#030712] p-0.5 font-mono text-[11px]">
            <button
              type="button"
              onClick={() => setActiveTab('merkle')}
              className={`flex items-center gap-1.5 rounded-md px-3 py-1.5 transition-colors ${
                activeTab === 'merkle'
                  ? 'bg-cyan-500/15 text-cyan-300 shadow-glow-cyan'
                  : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              <ShieldCheck className="h-3.5 w-3.5" />
              <span>Merkle Proof</span>
            </button>
            <button
              type="button"
              onClick={() => setActiveTab('diff')}
              className={`flex items-center gap-1.5 rounded-md px-3 py-1.5 transition-colors ${
                activeTab === 'diff'
                  ? 'bg-violet-500/20 text-violet-300 shadow-glow-violet'
                  : 'text-slate-400 hover:text-slate-200'
              }`}
            >
              <GitCompare className="h-3.5 w-3.5" />
              <span>Universe Diff</span>
              {stateDiff && !stateDiff.identical && (
                <span className="rounded-full bg-amber-500/20 px-1.5 py-0.5 text-[9.5px] font-bold text-amber-300">
                  {stateDiff.entries.length}
                </span>
              )}
            </button>
          </div>

          {mode !== 'embedded' && (
            <button
              type="button"
              onClick={onClose}
              aria-label="Close inspector modal"
              className="rounded-lg border border-slate-800 bg-slate-900/90 p-1.5 text-slate-400 transition-colors hover:border-rose-500/50 hover:text-rose-300"
            >
              <X className="h-4 w-4" />
            </button>
          )}
        </div>
      </div>

      {/* Body */}
      <div className="min-h-0 flex-1 overflow-y-auto p-4">
        {activeTab === 'merkle' ? (
          <div className="space-y-4">
            {/* Root Hash Banner */}
            <div className="rounded-xl border border-cyan-500/30 bg-[#090f1f]/90 p-3">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2 font-mono text-[11px] uppercase tracking-wider text-cyan-300">
                  <Database className="h-3.5 w-3.5" />
                  <span>Canonical SHA-256 Snapshot Root</span>
                  <span className="rounded border border-slate-700 bg-slate-900 px-1.5 py-0.5 text-[9.5px] text-slate-300">
                    {formatBytes(merkleTree.byteSize)} canonical state
                  </span>
                </div>

                <div className="flex flex-wrap items-center gap-2 font-mono text-[10.5px]">
                  <button
                    type="button"
                    onClick={() => setShowPairNodes((prev) => !prev)}
                    className={`rounded border px-2 py-1 transition-colors ${
                      showPairNodes
                        ? 'border-violet-400/50 bg-violet-500/15 text-violet-300'
                        : 'border-slate-700 bg-slate-900 text-slate-400 hover:text-slate-200'
                    }`}
                  >
                    {showPairNodes ? 'Showing Binary Pair Nodes' : 'Logical Subsystem View'}
                  </button>
                  <button
                    type="button"
                    onClick={handleExpandAll}
                    className="rounded border border-slate-700 bg-slate-900 px-2 py-1 text-slate-300 hover:border-cyan-400/40 hover:text-cyan-300"
                  >
                    Expand All
                  </button>
                  <button
                    type="button"
                    onClick={handleCollapseAll}
                    className="rounded border border-slate-700 bg-slate-900 px-2 py-1 text-slate-300 hover:border-cyan-400/40 hover:text-cyan-300"
                  >
                    Collapse
                  </button>
                </div>
              </div>

              <div className="mt-2 flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-[#030712] px-3 py-2">
                <code className="break-all font-mono text-xs font-semibold tracking-wide text-emerald-300">
                  {merkleTree.hash}
                </code>
                <button
                  type="button"
                  onClick={() => handleCopy('root', merkleTree.hash)}
                  className="flex shrink-0 items-center gap-1 rounded border border-slate-700 bg-slate-900 px-2 py-1 font-mono text-[10px] text-slate-300 hover:border-cyan-400/50 hover:text-cyan-300"
                >
                  {copiedHashKey === 'root' ? (
                    <>
                      <Check className="h-3 w-3 text-emerald-400" />
                      <span className="text-emerald-300">Copied</span>
                    </>
                  ) : (
                    <>
                      <Copy className="h-3 w-3" />
                      <span>Copy 64-Hex</span>
                    </>
                  )}
                </button>
              </div>
            </div>

            {/* Split Tree Browser & Proof Verifier */}
            <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
              {/* Left: Expandable Merkle Tree */}
              <div className="flex flex-col rounded-xl border border-slate-800/90 bg-[#090f1f]/75 p-3 lg:col-span-6">
                <div className="mb-2 flex items-center justify-between border-b border-slate-800 pb-2">
                  <div className="flex items-center gap-1.5 font-mono text-[11px] font-semibold uppercase tracking-wider text-slate-200">
                    <Layers className="h-3.5 w-3.5 text-cyan-400" />
                    <span>Merkle Tree Explorer ({allLeafPaths.length} leaves)</span>
                  </div>
                  <span className="font-mono text-[10px] text-slate-400">
                    Click any leaf for proof
                  </span>
                </div>

                <div className="max-h-[470px] space-y-0.5 overflow-y-auto pr-1">
                  <MerkleTreeRow
                    node={merkleTree}
                    depth={0}
                    expandedPaths={expandedPaths}
                    selectedLeafPath={selectedLeafPath}
                    showPairNodes={showPairNodes}
                    onToggleExpand={handleToggleExpand}
                    onSelectLeaf={(path) => setSelectedLeafPath(path)}
                  />
                </div>
              </div>

              {/* Right: Inclusion Proof & Tamper Lab */}
              <div className="flex flex-col space-y-3 rounded-xl border border-slate-800/90 bg-[#090f1f]/75 p-3 lg:col-span-6">
                <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-2">
                  <div className="flex items-center gap-1.5 font-mono text-[11px] font-semibold uppercase tracking-wider text-slate-200">
                    <Sparkles className="h-3.5 w-3.5 text-violet-400" />
                    <span>Cryptographic Inclusion Proof</span>
                  </div>

                  {activeProof && (
                    <span
                      className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 font-mono text-[10px] font-bold ${
                        activeProofVerified
                          ? 'border-emerald-400/50 bg-emerald-500/15 text-emerald-300 shadow-glow-emerald'
                          : 'border-rose-500/60 bg-rose-500/20 text-rose-300 shadow-glow-rose'
                      }`}
                    >
                      {activeProofVerified ? (
                        <>
                          <CheckCircle2 className="h-3.5 w-3.5" />
                          <span>PROOF VERIFIED</span>
                        </>
                      ) : (
                        <>
                          <XCircle className="h-3.5 w-3.5" />
                          <span>VERIFICATION FAILED: TAMPER DETECTED</span>
                        </>
                      )}
                    </span>
                  )}
                </div>

                {activeProof ? (
                  <>
                    {/* Leaf Summary & Tamper Trigger */}
                    <div className="rounded-lg border border-slate-800 bg-[#030712] p-2.5 font-mono text-[10.5px]">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div>
                          <span className="text-slate-500">Target Leaf: </span>
                          <span className="font-bold text-cyan-300">{activeProof.targetPath}</span>
                        </div>

                        <div className="flex items-center gap-2">
                          {tamperSim ? (
                            <button
                              type="button"
                              onClick={() => setTamperSim(null)}
                              className="inline-flex items-center gap-1 rounded border border-emerald-500/50 bg-emerald-500/15 px-2.5 py-1 font-bold text-emerald-300 transition-colors hover:bg-emerald-500/25"
                            >
                              <RefreshCw className="h-3 w-3" />
                              <span>Restore Authentic Proof</span>
                            </button>
                          ) : (
                            <button
                              type="button"
                              onClick={handleSimulateTamper}
                              className="inline-flex items-center gap-1 rounded border border-rose-500/50 bg-rose-500/15 px-2.5 py-1 font-bold text-rose-300 transition-colors hover:bg-rose-500/25"
                            >
                              <ShieldAlert className="h-3 w-3" />
                              <span>Simulate 1-Bit Tamper Test</span>
                            </button>
                          )}
                        </div>
                      </div>

                      <div className="mt-2 space-y-1">
                        <div className="text-[10px] text-slate-400">
                          <span className="text-slate-500">Leaf Hash: </span>
                          {tamperSim ? (
                            <code className="break-all text-rose-300">
                              <span className="rounded bg-rose-500/30 px-1 font-bold text-rose-200 underline">
                                {activeProof.leafHash.charAt(0)}
                              </span>
                              {activeProof.leafHash.slice(1)}
                            </code>
                          ) : (
                            <code className="break-all text-emerald-300">{activeProof.leafHash}</code>
                          )}
                        </div>

                        {tamperSim && (
                          <div className="mt-2 rounded border border-rose-500/50 bg-rose-950/40 p-2 text-[10px] text-rose-200">
                            <div className="font-bold text-rose-300">
                              VERIFICATION FAILED: TAMPER DETECTED
                            </div>
                            <p className="mt-0.5 text-rose-200/90">
                              Flipped 1 bit in leading hex nibble (
                              <code>0x{tamperSim.originalNibble}</code> →{' '}
                              <code>0x{tamperSim.tamperedNibble}</code>).{' '}
                              <code>merkleVerifier.verifyInclusionProof(tampered)</code> recomputed
                              the binary SHA-256 path and returned{' '}
                              <span className="font-bold text-rose-300">false</span> due to root
                              hash mismatch.
                            </p>
                          </div>
                        )}
                      </div>
                    </div>

                    {/* Sibling Proof Steps */}
                    <div className="space-y-1.5">
                      <div className="flex items-center justify-between font-mono text-[10px] uppercase tracking-wider text-slate-400">
                        <span>Sibling Proof Path ({activeProof.steps.length} SHA-256 steps)</span>
                        <span>Leaf → Root</span>
                      </div>

                      <div className="max-h-52 space-y-1.5 overflow-y-auto pr-1">
                        {activeProof.steps.map((step, idx) => (
                          <div
                            key={`${step.label}-${idx}`}
                            className="flex flex-col gap-1 rounded-md border border-slate-800/90 bg-[#030712]/90 px-2.5 py-1.5 font-mono text-[10px]"
                          >
                            <div className="flex items-center justify-between gap-2">
                              <div className="flex items-center gap-1.5">
                                <span className="text-slate-500">#{idx + 1}</span>
                                <span
                                  className={`rounded border px-1.5 py-0.5 text-[9px] font-bold uppercase ${
                                    step.position === 'left'
                                      ? 'border-amber-400/40 bg-amber-500/15 text-amber-300'
                                      : 'border-violet-400/40 bg-violet-500/15 text-violet-300'
                                  }`}
                                >
                                  {step.position}
                                </span>
                                <span className="font-semibold text-slate-200">{step.label}</span>
                              </div>
                              <span className="text-[9.5px] text-slate-500">
                                {step.position === 'left' ? 'H(sibling | cur)' : 'H(cur | sibling)'}
                              </span>
                            </div>
                            <code className="break-all text-[9.5px] text-cyan-300/85">
                              {step.siblingHash}
                            </code>
                          </div>
                        ))}
                      </div>
                    </div>

                    {/* Leaf Value JSON */}
                    <div className="rounded-lg border border-slate-800 bg-[#030712] p-2.5">
                      <button
                        type="button"
                        onClick={() => setShowLeafPayload((prev) => !prev)}
                        className="flex w-full items-center justify-between font-mono text-[10.5px] text-slate-300"
                      >
                        <span className="uppercase tracking-wider text-slate-400">
                          Canonical Leaf Payload ({leafPayloadPreview.totalChars} chars)
                        </span>
                        {showLeafPayload ? (
                          <ChevronDown className="h-3.5 w-3.5 text-slate-400" />
                        ) : (
                          <ChevronRight className="h-3.5 w-3.5 text-slate-400" />
                        )}
                      </button>
                      {showLeafPayload && (
                        <pre className="mt-2 max-h-40 overflow-auto whitespace-pre-wrap break-all font-mono text-[10px] leading-relaxed text-slate-300">
                          {leafPayloadPreview.text}
                        </pre>
                      )}
                    </div>
                  </>
                ) : (
                  <div className="flex h-48 items-center justify-center rounded-lg border border-dashed border-slate-800 font-mono text-xs text-slate-500">
                    Select any leaf node in the Merkle tree to inspect its inclusion proof.
                  </div>
                )}
              </div>
            </div>
          </div>
        ) : (
          <div className="space-y-4">
            {/* Branch & Tick Selectors */}
            <div className="grid grid-cols-1 gap-3 rounded-xl border border-slate-800/90 bg-[#090f1f]/90 p-3 md:grid-cols-11 md:items-end">
              {/* Universe A */}
              <div className="space-y-1.5 md:col-span-5">
                <div className="font-mono text-[10px] font-bold uppercase tracking-wider text-rose-300">
                  Universe A (Base)
                </div>
                <div className="grid grid-cols-3 gap-2">
                  <select
                    value={baseBranchObj?.id ?? ''}
                    onChange={(e) => {
                      const nextId = e.target.value;
                      setDiffSelectionTouched(true);
                      setBaseBranchId(nextId);
                      const nextB = branches.find((b) => b.id === nextId);
                      const nextTicks = getBranchTicks(nextB, activeBranchId, snapshot);
                      if (nextTicks.length > 0 && !nextTicks.includes(baseTick)) {
                        setBaseTick(nextTicks[nextTicks.length - 1] ?? 0);
                      }
                    }}
                    className="col-span-2 rounded-lg border border-slate-700 bg-[#030712] px-2.5 py-1.5 font-mono text-[11px] text-slate-100 focus:border-cyan-400 focus:outline-none"
                  >
                    {branches.map((branch) => (
                      <option key={branch.id} value={branch.id}>
                        {branch.name} ({branch.id})
                      </option>
                    ))}
                  </select>
                  <select
                    value={baseTick}
                    onChange={(e) => {
                      setDiffSelectionTouched(true);
                      setBaseTick(Number(e.target.value));
                    }}
                    className="rounded-lg border border-slate-700 bg-[#030712] px-2.5 py-1.5 font-mono text-[11px] text-cyan-300 focus:border-cyan-400 focus:outline-none"
                  >
                    {baseAvailableTicks.map((t) => (
                      <option key={t} value={t}>
                        T:{t}
                      </option>
                    ))}
                  </select>
                </div>
              </div>

              {/* Swap */}
              <div className="flex justify-center md:col-span-1">
                <button
                  type="button"
                  onClick={handleSwapUniverses}
                  title="Swap Base and Target"
                  className="flex h-8 w-8 items-center justify-center rounded-lg border border-slate-700 bg-slate-900 text-slate-300 transition-colors hover:border-cyan-400/60 hover:text-cyan-300"
                >
                  <ArrowLeftRight className="h-3.5 w-3.5" />
                </button>
              </div>

              {/* Universe B */}
              <div className="space-y-1.5 md:col-span-5">
                <div className="font-mono text-[10px] font-bold uppercase tracking-wider text-emerald-300">
                  Universe B (Target)
                </div>
                <div className="grid grid-cols-3 gap-2">
                  <select
                    value={targetBranchObj?.id ?? ''}
                    onChange={(e) => {
                      const nextId = e.target.value;
                      setDiffSelectionTouched(true);
                      setTargetBranchId(nextId);
                      const nextB = branches.find((b) => b.id === nextId);
                      const nextTicks = getBranchTicks(nextB, activeBranchId, snapshot);
                      if (nextTicks.length > 0 && !nextTicks.includes(targetTick)) {
                        setTargetTick(nextTicks[nextTicks.length - 1] ?? 0);
                      }
                    }}
                    className="col-span-2 rounded-lg border border-slate-700 bg-[#030712] px-2.5 py-1.5 font-mono text-[11px] text-slate-100 focus:border-cyan-400 focus:outline-none"
                  >
                    {branches.map((branch) => (
                      <option key={branch.id} value={branch.id}>
                        {branch.name} ({branch.id})
                      </option>
                    ))}
                  </select>
                  <select
                    value={targetTick}
                    onChange={(e) => {
                      setDiffSelectionTouched(true);
                      setTargetTick(Number(e.target.value));
                    }}
                    className="rounded-lg border border-slate-700 bg-[#030712] px-2.5 py-1.5 font-mono text-[11px] text-emerald-300 focus:border-cyan-400 focus:outline-none"
                  >
                    {targetAvailableTicks.map((t) => (
                      <option key={t} value={t}>
                        T:{t}
                      </option>
                    ))}
                  </select>
                </div>
              </div>
            </div>

            {/* Diff Summary & Filters */}
            {stateDiff ? (
              <>
                <div
                  className={`flex flex-wrap items-center justify-between gap-3 rounded-xl border p-3 ${
                    stateDiff.identical
                      ? 'border-emerald-500/40 bg-emerald-950/20 shadow-glow-emerald'
                      : 'border-amber-500/40 bg-amber-950/15'
                  }`}
                >
                  <div className="space-y-1 font-mono text-[11px]">
                    <div className="flex items-center gap-2">
                      {stateDiff.identical ? (
                        <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                      ) : (
                        <GitCompare className="h-4 w-4 text-amber-400" />
                      )}
                      <span
                        className={`font-bold uppercase tracking-wider ${
                          stateDiff.identical ? 'text-emerald-300' : 'text-amber-300'
                        }`}
                      >
                        {stateDiff.identical
                          ? 'BIT-IDENTICAL REALITIES (MERKLE ROOTS MATCH)'
                          : `STATE DIVERGENCE DETECTED (${stateDiff.entries.length} DIFFS)`}
                      </span>
                    </div>
                    <div className="flex flex-wrap items-center gap-3 text-[10px] text-slate-400">
                      <span>
                        A: <code className="text-rose-300">#{stateDiff.baseMerkleRoot.slice(0, 16)}</code>
                      </span>
                      <span>
                        B: <code className="text-emerald-300">#{stateDiff.targetMerkleRoot.slice(0, 16)}</code>
                      </span>
                    </div>
                  </div>

                  <div className="flex flex-wrap items-center gap-2 font-mono text-[10.5px]">
                    <button
                      type="button"
                      onClick={() => setKindFilter((k) => (k === 'added' ? 'all' : 'added'))}
                      className={`rounded-md border px-2 py-1 font-semibold ${
                        kindFilter === 'added'
                          ? 'border-emerald-400 bg-emerald-500/25 text-emerald-200'
                          : 'border-emerald-500/30 bg-emerald-500/10 text-emerald-300'
                      }`}
                    >
                      +{stateDiff.summaryCounts.added} Added
                    </button>
                    <button
                      type="button"
                      onClick={() => setKindFilter((k) => (k === 'removed' ? 'all' : 'removed'))}
                      className={`rounded-md border px-2 py-1 font-semibold ${
                        kindFilter === 'removed'
                          ? 'border-rose-400 bg-rose-500/25 text-rose-200'
                          : 'border-rose-500/30 bg-rose-500/10 text-rose-300'
                      }`}
                    >
                      -{stateDiff.summaryCounts.removed} Removed
                    </button>
                    <button
                      type="button"
                      onClick={() => setKindFilter((k) => (k === 'modified' ? 'all' : 'modified'))}
                      className={`rounded-md border px-2 py-1 font-semibold ${
                        kindFilter === 'modified'
                          ? 'border-amber-400 bg-amber-500/25 text-amber-200'
                          : 'border-amber-500/30 bg-amber-500/10 text-amber-300'
                      }`}
                    >
                      ~{stateDiff.summaryCounts.modified} Modified
                    </button>
                  </div>
                </div>

                {/* Subsystem Filter Pills + Search */}
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-1.5 font-mono text-[10.5px]">
                    {SUBSYSTEM_FILTER_OPTIONS.map((opt) => {
                      const count = subsystemCounts[opt.id] ?? 0;
                      const active = subsystemFilter === opt.id;
                      return (
                        <button
                          key={opt.id}
                          type="button"
                          onClick={() => setSubsystemFilter(opt.id)}
                          className={`inline-flex items-center gap-1 rounded-full border px-2.5 py-1 transition-colors ${
                            active
                              ? 'border-cyan-400/70 bg-cyan-500/20 text-cyan-200'
                              : 'border-slate-800 bg-[#090f1f] text-slate-400 hover:border-slate-700 hover:text-slate-200'
                          }`}
                        >
                          <span>{opt.label}</span>
                          <span className="rounded bg-slate-900/90 px-1 text-[9.5px] text-slate-400">
                            {count}
                          </span>
                        </button>
                      );
                    })}
                  </div>

                  <div className="relative min-w-[200px]">
                    <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-slate-500" />
                    <input
                      type="text"
                      value={pathQuery}
                      onChange={(e) => setPathQuery(e.target.value)}
                      placeholder="Filter path..."
                      className="w-full rounded-lg border border-slate-800 bg-[#090f1f] py-1.5 pl-8 pr-3 font-mono text-[11px] text-slate-200 placeholder:text-slate-500 focus:border-cyan-400 focus:outline-none"
                    />
                  </div>
                </div>

                {/* Diff Cards */}
                {filteredDiffEntries.length > 0 ? (
                  <div className="space-y-2.5">
                    {filteredDiffEntries.map((entry) => (
                      <DiffEntryCard key={`${entry.kind}:${entry.path}`} entry={entry} />
                    ))}
                  </div>
                ) : (
                  <div className="rounded-xl border border-dashed border-slate-800 bg-[#090f1f]/40 py-10 text-center font-mono text-xs text-slate-400">
                    {stateDiff.identical
                      ? 'No state divergence between selected Universe A and Universe B snapshots.'
                      : 'No diff entries match the active subsystem or search filter.'}
                  </div>
                )}
              </>
            ) : (
              <div className="rounded-xl border border-dashed border-slate-800 py-10 text-center font-mono text-xs text-slate-500">
                Select recorded branch ticks to compute differential Merkle comparison.
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );

  if (mode === 'embedded') {
    return panelContent;
  }

  return (
    <div
      role="dialog"
      aria-modal="true"
      aria-label="Merkle Proof and Multiverse Diff Inspector"
      onClick={onClose}
      className="fixed inset-0 z-50 flex items-center justify-center bg-[#030712]/80 p-3 backdrop-blur-sm sm:p-6"
    >
      <div onClick={(e) => e.stopPropagation()} className="w-full max-w-7xl">
        {panelContent}
      </div>
    </div>
  );
}

export default MerkleAndDiffModal;
