'use client';

import React, { useEffect, useMemo, useRef, useState } from 'react';
import type {
  ClusterSnapshot,
  InvariantViolation,
  PacketType,
  ShardId,
  UniverseBranch,
  VirtualPacket,
} from '../core/types';

export interface SpaceTimeCanvasProps {
  branch: UniverseBranch;
  currentTick: number;
  onSeekTick: (tick: number) => void;
}

interface CrashOrPartitionBand {
  entityId: string;
  startTick: number;
  endTick: number;
  kind: 'crash' | 'pause' | 'partition';
}

interface MerkleCheckpoint {
  tick: number;
  merkleRoot: string;
  totalPacketsSent: number;
  violationCount: number;
}

interface ViolationMarker {
  violation: InvariantViolation;
  entityId: string;
}

interface ProcessedTimeline {
  raftIds: string[];
  shardIds: ShardId[];
  packets: VirtualPacket[];
  bands: CrashOrPartitionBand[];
  checkpoints: MerkleCheckpoint[];
  violations: ViolationMarker[];
  globalPartitionSpans: Array<{ startTick: number; endTick: number }>;
}

type SpaceTimeHover =
  | { kind: 'packet'; packet: VirtualPacket; x: number; y: number }
  | { kind: 'violation'; violation: InvariantViolation; x: number; y: number }
  | { kind: 'checkpoint'; checkpoint: MerkleCheckpoint; x: number; y: number };

interface DrawnPacketHit {
  packet: VirtualPacket;
  ax: number;
  ay: number;
  bx: number;
  by: number;
}

interface DrawnPointHit {
  x: number;
  y: number;
  violation?: InvariantViolation;
  checkpoint?: MerkleCheckpoint;
}

const COLORS = {
  obsidian: '#030712',
  abyssal900: '#090f1f',
  cyan: '#22d3ee',
  violet: '#8b5cf6',
  emerald: '#34d399',
  amber: '#fbbf24',
  rose: '#f43f5e',
  slate200: '#e2e8f0',
  slate400: '#94a3b8',
  slate500: '#64748b',
} as const;

const MONO_FONT =
  'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace';

const GUTTER_W = 108;
const RIGHT_PAD = 20;
const TOP_RULER_H = 44;
const BOTTOM_PAD = 14;

const DEFAULT_RAFTS = ['node-1', 'node-2', 'node-3', 'node-4', 'node-5'];
const DEFAULT_SHARDS: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];

function clamp(val: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, val));
}

function getPacketColor(pkt: VirtualPacket): string {
  if (pkt.status === 'dropped') {
    return COLORS.rose;
  }
  const type: PacketType = pkt.type;
  if (
    type === 'RAFT_REQUEST_VOTE' ||
    type === 'RAFT_REQUEST_VOTE_RESPONSE' ||
    type === 'RAFT_PRE_VOTE' ||
    type === 'RAFT_PRE_VOTE_RESPONSE'
  ) {
    return COLORS.amber;
  }
  if (type.startsWith('2PC_') || pkt.protocol === '2pc') {
    return COLORS.violet;
  }
  if (type.startsWith('CRDT_') || pkt.protocol === 'crdt' || pkt.protocol === 'gossip') {
    return COLORS.emerald;
  }
  return COLORS.cyan;
}

function distToSegment(
  px: number,
  py: number,
  ax: number,
  ay: number,
  bx: number,
  by: number
): number {
  const dx = bx - ax;
  const dy = by - ay;
  const lenSq = dx * dx + dy * dy;
  if (lenSq <= 0.0001) {
    return Math.hypot(px - ax, py - ay);
  }
  const t = clamp(((px - ax) * dx + (py - ay) * dy) / lenSq, 0, 1);
  return Math.hypot(px - (ax + t * dx), py - (ay + t * dy));
}

function findNearestSnapshot(
  branch: UniverseBranch,
  targetTick: number
): ClusterSnapshot | undefined {
  if (branch.snapshotsByTick[targetTick]) {
    return branch.snapshotsByTick[targetTick];
  }
  const ticks = branch.recordedTicks;
  if (ticks.length === 0) {
    return undefined;
  }
  let best = ticks[0];
  for (let i = 0; i < ticks.length; i++) {
    if (ticks[i] <= targetTick) {
      best = ticks[i];
    } else {
      break;
    }
  }
  return branch.snapshotsByTick[best];
}

function shortInvariantName(id: string): string {
  switch (id) {
    case 'INV_ELECTION_SAFETY':
      return 'ELECTION';
    case 'INV_LOG_MATCHING':
      return 'LOG_MATCH';
    case 'INV_MONETARY_CONSERVATION':
      return 'SUPPLY';
    case 'INV_FENCING_ISOLATION':
      return 'FENCING';
    case 'INV_LINEARIZABILITY':
      return 'LINEARIZ';
    case 'INV_DEADLOCK_FREEDOM':
      return 'DEADLOCK';
    default:
      return id.replace('INV_', '');
  }
}

function isEntityInPartitionMinority(
  snap: ClusterSnapshot,
  entityId: string,
  raftIds: readonly string[]
): boolean {
  if (!raftIds.includes(entityId)) {
    return false;
  }
  const groups = snap.network.partitionGroups;
  if (groups.length > 1) {
    let largestLen = 0;
    for (const g of groups) {
      if (g.length > largestLen) {
        largestLen = g.length;
      }
    }
    const ownGroup = groups.find((g) => g.includes(entityId));
    if (ownGroup && ownGroup.length < largestLen) {
      return true;
    }
    // In an equal split (e.g. 2 vs 2), both separated sides have partitioned links
    if (ownGroup && ownGroup.length === largestLen && groups.filter((g) => g.length === largestLen).length > 1) {
      return true;
    }
    return false;
  }

  // Fallback for asymmetric or link-level cuts where partitionGroups wasn't split
  const activeOthers = raftIds.filter((id) => id !== entityId && !snap.network.crashedNodes[id]);
  if (activeOthers.length === 0) {
    return false;
  }
  let cutCount = 0;
  for (const other of activeOthers) {
    const lOut = snap.network.links[`${entityId}->${other}`];
    const lIn = snap.network.links[`${other}->${entityId}`];
    if (lOut?.partitioned || lIn?.partitioned) {
      cutCount += 1;
    }
  }
  return cutCount >= Math.max(2, Math.ceil(activeOthers.length / 2));
}

export function SpaceTimeCanvas({
  branch,
  currentTick,
  onSeekTick,
}: SpaceTimeCanvasProps): React.ReactElement {
  const canvasHostRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);

  const [zoom, setZoom] = useState<number>(1);
  const [panStartTick, setPanStartTick] = useState<number>(0);
  const [hover, setHover] = useState<SpaceTimeHover | null>(null);

  const timelineData: ProcessedTimeline = useMemo(() => {
    const rawTicksSet = new Set<number>(
      branch.recordedTicks.length > 0
        ? branch.recordedTicks
        : Object.keys(branch.snapshotsByTick)
            .map((k) => Number(k))
            .filter((n) => !Number.isNaN(n))
    );
    if (branch.snapshotsByTick[branch.headTick]) {
      rawTicksSet.add(branch.headTick);
    }
    const rawTicks = Array.from(rawTicksSet).sort((a, b) => a - b);

    const headSnap =
      branch.snapshotsByTick[branch.headTick] ??
      (rawTicks.length > 0
        ? branch.snapshotsByTick[rawTicks[rawTicks.length - 1]]
        : undefined);

    const raftIds =
      headSnap && headSnap.network.nodeIds.length > 0
        ? headSnap.network.nodeIds.filter((id) => Boolean(headSnap.raftNodes[id]))
        : headSnap
          ? Object.keys(headSnap.raftNodes).sort()
          : DEFAULT_RAFTS;

    const shardIds: ShardId[] = headSnap
      ? DEFAULT_SHARDS.filter((id) => Boolean(headSnap.shards[id]))
      : DEFAULT_SHARDS;

    const packetMap = new Map<string, VirtualPacket>();
    const violationMap = new Map<string, InvariantViolation>();
    const checkpoints: MerkleCheckpoint[] = [];
    const bands: CrashOrPartitionBand[] = [];
    const globalPartitionSpans: Array<{ startTick: number; endTick: number }> = [];

    const activeBandStarts = new Map<string, number>();
    const allEntities = [...raftIds, ...shardIds];

    for (let idx = 0; idx < rawTicks.length; idx++) {
      const t = rawTicks[idx];
      const snap = branch.snapshotsByTick[t];
      if (!snap) {
        continue;
      }

      const nextT = idx + 1 < rawTicks.length ? rawTicks[idx + 1] : Math.max(branch.headTick, t + 1);

      for (const pkt of snap.network.packetHistory) {
        packetMap.set(pkt.id, pkt);
      }
      for (const pkt of snap.network.packetsInFlight) {
        if (!packetMap.has(pkt.id)) {
          packetMap.set(pkt.id, pkt);
        }
      }

      for (const v of snap.violations) {
        violationMap.set(v.id, v);
      }

      checkpoints.push({
        tick: snap.tick,
        merkleRoot: snap.merkleRoot,
        totalPacketsSent: snap.network.totalPacketsSent,
        violationCount: snap.violations.length,
      });

      const isGlobalSplit =
        snap.network.partitionGroups.length > 1 ||
        Object.values(snap.network.links).some((l) => l.partitioned);
      if (isGlobalSplit) {
        const last = globalPartitionSpans[globalPartitionSpans.length - 1];
        if (last && last.endTick >= t) {
          last.endTick = nextT;
        } else {
          globalPartitionSpans.push({ startTick: t, endTick: nextT });
        }
      }

      for (const entityId of allEntities) {
        const crashed =
          Boolean(snap.network.crashedNodes[entityId]) ||
          snap.raftNodes[entityId]?.role === 'crashed';
        const paused =
          Boolean(snap.network.pausedNodes[entityId]) ||
          snap.raftNodes[entityId]?.role === 'paused';
        const partitioned = isEntityInPartitionMinority(snap, entityId, raftIds);

        const updateBand = (kind: 'crash' | 'pause' | 'partition', active: boolean): void => {
          const key = `${entityId}:${kind}`;
          const started = activeBandStarts.get(key);
          if (active && started === undefined) {
            activeBandStarts.set(key, t);
          } else if (!active && started !== undefined) {
            bands.push({ entityId, startTick: started, endTick: t, kind });
            activeBandStarts.delete(key);
          }
        };

        updateBand('crash', crashed);
        updateBand('pause', paused && !crashed);
        updateBand('partition', partitioned && !crashed);
      }
    }

    const flushEnd = Math.max(branch.headTick + 0.5, 1);
    for (const [key, startTick] of activeBandStarts.entries()) {
      const splitIdx = key.lastIndexOf(':');
      const entityId = key.slice(0, splitIdx);
      const kind = key.slice(splitIdx + 1) as 'crash' | 'pause' | 'partition';
      bands.push({ entityId, startTick, endTick: flushEnd, kind });
    }

    const violations: ViolationMarker[] = [];
    for (const v of violationMap.values()) {
      if (v.involvedNodeIds.length > 0) {
        for (const nid of v.involvedNodeIds) {
          violations.push({ violation: v, entityId: nid });
        }
      } else {
        violations.push({
          violation: v,
          entityId: raftIds[0] ?? 'node-1',
        });
      }
    }

    const packets = Array.from(packetMap.values()).sort(
      (a, b) => a.sentTick - b.sentTick || a.seq - b.seq
    );

    return {
      raftIds,
      shardIds,
      packets,
      bands,
      checkpoints,
      violations,
      globalPartitionSpans,
    };
  }, [branch, branch.headTick, branch.recordedTicks.length, branch.headMerkleRoot]);

  const branchRef = useRef<UniverseBranch>(branch);
  const currentTickRef = useRef<number>(currentTick);
  const timelineRef = useRef<ProcessedTimeline>(timelineData);
  const zoomRef = useRef<number>(zoom);
  const panStartRef = useRef<number>(panStartTick);
  const hoverRef = useRef<SpaceTimeHover | null>(hover);

  branchRef.current = branch;
  currentTickRef.current = currentTick;
  timelineRef.current = timelineData;
  zoomRef.current = zoom;
  panStartRef.current = panStartTick;
  hoverRef.current = hover;

  const sizeRef = useRef<{ width: number; height: number }>({ width: 760, height: 320 });
  const dragModeRef = useRef<'none' | 'scrub' | 'pan'>('none');
  const panAnchorRef = useRef<{ startX: number; startPanTick: number }>({
    startX: 0,
    startPanTick: 0,
  });

  const drawnPacketsRef = useRef<DrawnPacketHit[]>([]);
  const drawnViolationsRef = useRef<DrawnPointHit[]>([]);
  const drawnCheckpointsRef = useRef<DrawnPointHit[]>([]);

  useEffect(() => {
    if (zoom <= 1.001) {
      setPanStartTick(0);
    } else {
      const maxTick = Math.max(10, branch.headTick);
      const span = maxTick / zoom;
      setPanStartTick((prev) => clamp(prev, 0, Math.max(0, maxTick - span)));
    }
  }, [zoom, branch.headTick, branch.id]);

  useEffect(() => {
    const host = canvasHostRef.current;
    if (!host) {
      return;
    }
    const updateSize = (): void => {
      const rect = host.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        sizeRef.current = { width: rect.width, height: rect.height };
      }
    };
    updateSize();
    const observer = new ResizeObserver(updateSize);
    observer.observe(host);
    return () => observer.disconnect();
  }, []);

  const getViewportWindow = (): {
    maxTick: number;
    viewStart: number;
    viewEnd: number;
    plotWidth: number;
  } => {
    const maxTick = Math.max(10, branchRef.current.headTick);
    const z = zoomRef.current;
    const span = maxTick / z;
    const viewStart = z <= 1.001 ? 0 : clamp(panStartRef.current, 0, Math.max(0, maxTick - span));
    const viewEnd = viewStart + span;
    const plotWidth = Math.max(120, sizeRef.current.width - GUTTER_W - RIGHT_PAD);
    return { maxTick, viewStart, viewEnd, plotWidth };
  };

  useEffect(() => {
    let rafId = 0;

    const renderFrame = (nowMs: number): void => {
      const canvas = canvasRef.current;
      if (!canvas) {
        rafId = window.requestAnimationFrame(renderFrame);
        return;
      }
      const ctx = canvas.getContext('2d');
      if (!ctx) {
        rafId = window.requestAnimationFrame(renderFrame);
        return;
      }

      const { width, height } = sizeRef.current;
      const dpr = Math.min(window.devicePixelRatio || 1, 2.5);
      const targetW = Math.max(1, Math.floor(width * dpr));
      const targetH = Math.max(1, Math.floor(height * dpr));
      if (canvas.width !== targetW || canvas.height !== targetH) {
        canvas.width = targetW;
        canvas.height = targetH;
      }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

      const tSec = nowMs / 1000;
      const b = branchRef.current;
      const curTick = currentTickRef.current;
      const data = timelineRef.current;
      const { maxTick, viewStart, viewEnd, plotWidth } = getViewportWindow();
      const span = Math.max(1, viewEnd - viewStart);

      const tickToX = (tick: number): number =>
        GUTTER_W + ((tick - viewStart) / span) * plotWidth;

      ctx.fillStyle = COLORS.obsidian;
      ctx.fillRect(0, 0, width, height);

      const allEntities: string[] = [...data.raftIds, ...data.shardIds];
      const totalLanes = Math.max(1, allEntities.length);
      const usableH = Math.max(120, height - TOP_RULER_H - BOTTOM_PAD);
      const laneGap = usableH / totalLanes;
      const laneYMap = new Map<string, number>();

      allEntities.forEach((id, idx) => {
        laneYMap.set(id, TOP_RULER_H + (idx + 0.5) * laneGap);
      });

      // 1. Global partition backdrop bands
      ctx.save();
      for (const pSpan of data.globalPartitionSpans) {
        if (pSpan.endTick < viewStart || pSpan.startTick > viewEnd) {
          continue;
        }
        const x1 = clamp(tickToX(pSpan.startTick), GUTTER_W, width - RIGHT_PAD);
        const x2 = clamp(tickToX(pSpan.endTick), GUTTER_W, width - RIGHT_PAD);
        ctx.fillStyle = 'rgba(244, 63, 94, 0.055)';
        ctx.fillRect(x1, TOP_RULER_H, Math.max(2, x2 - x1), usableH);
      }
      ctx.restore();

      // 2. Vertical tick gridlines & top ruler
      ctx.save();
      const targetTickSteps = Math.max(4, Math.floor(plotWidth / 72));
      const rawStep = span / targetTickSteps;
      const pow10 = Math.pow(10, Math.floor(Math.log10(Math.max(0.1, rawStep))));
      const norm = rawStep / pow10;
      const niceStep =
        norm <= 1 ? pow10 : norm <= 2 ? 2 * pow10 : norm <= 5 ? 5 * pow10 : 10 * pow10;
      const step = Math.max(1, Math.round(niceStep));

      const firstGridTick = Math.ceil(viewStart / step) * step;
      ctx.font = `600 9.5px ${MONO_FONT}`;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';

      for (let t = firstGridTick; t <= viewEnd + 0.001; t += step) {
        const gx = tickToX(t);
        ctx.strokeStyle = 'rgba(34, 211, 238, 0.06)';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(gx, TOP_RULER_H);
        ctx.lineTo(gx, height - BOTTOM_PAD);
        ctx.stroke();

        ctx.fillStyle = COLORS.slate400;
        ctx.fillText(`T${t}`, gx, 13);
      }

      if (b.forkTick > 0 && b.forkTick >= viewStart && b.forkTick <= viewEnd) {
        const fx = tickToX(b.forkTick);
        ctx.setLineDash([4, 4]);
        ctx.strokeStyle = 'rgba(139, 92, 246, 0.6)';
        ctx.beginPath();
        ctx.moveTo(fx, TOP_RULER_H);
        ctx.lineTo(fx, height - BOTTOM_PAD);
        ctx.stroke();
        ctx.setLineDash([]);
      }

      ctx.strokeStyle = 'rgba(51, 65, 85, 0.7)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(0, TOP_RULER_H);
      ctx.lineTo(width, TOP_RULER_H);
      ctx.stroke();
      ctx.restore();

      // 3. Shaded Crash / Pause / Partition bands along lifelines
      ctx.save();
      const bandH = Math.max(11, laneGap * 0.62);
      for (const band of data.bands) {
        if (band.endTick < viewStart || band.startTick > viewEnd) {
          continue;
        }
        const ly = laneYMap.get(band.entityId);
        if (ly === undefined) {
          continue;
        }
        const bx1 = clamp(tickToX(band.startTick), GUTTER_W, width - RIGHT_PAD);
        const bx2 = clamp(tickToX(band.endTick), GUTTER_W, width - RIGHT_PAD);
        const bw = Math.max(3, bx2 - bx1);

        if (band.kind === 'crash') {
          ctx.fillStyle = 'rgba(244, 63, 94, 0.26)';
          ctx.fillRect(bx1, ly - bandH / 2, bw, bandH);
          ctx.strokeStyle = 'rgba(244, 63, 94, 0.65)';
          ctx.lineWidth = 1;
          ctx.strokeRect(bx1, ly - bandH / 2, bw, bandH);
          if (bw > 40) {
            ctx.font = `700 8px ${MONO_FONT}`;
            ctx.fillStyle = COLORS.rose;
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';
            ctx.fillText('CRASHED', bx1 + bw / 2, ly);
          }
        } else if (band.kind === 'pause') {
          ctx.fillStyle = 'rgba(251, 191, 36, 0.16)';
          ctx.fillRect(bx1, ly - bandH / 2, bw, bandH);
          ctx.strokeStyle = 'rgba(251, 191, 36, 0.45)';
          ctx.strokeRect(bx1, ly - bandH / 2, bw, bandH);
        } else {
          ctx.fillStyle = 'rgba(244, 63, 94, 0.14)';
          ctx.fillRect(bx1, ly - bandH / 2, bw, bandH);
          ctx.setLineDash([3, 3]);
          ctx.strokeStyle = 'rgba(244, 63, 94, 0.5)';
          ctx.strokeRect(bx1, ly - bandH / 2, bw, bandH);
          ctx.setLineDash([]);
          if (bw > 56) {
            ctx.font = `700 7.5px ${MONO_FONT}`;
            ctx.fillStyle = 'rgba(244, 63, 94, 0.85)';
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';
            ctx.fillText('ISOLATED', bx1 + bw / 2, ly);
          }
        }
      }
      ctx.restore();

      // 4. Horizontal lifelines
      const snapAtCur = findNearestSnapshot(b, curTick);
      ctx.save();
      allEntities.forEach((id, idx) => {
        const y = laneYMap.get(id) ?? 0;
        const isShard = id.startsWith('Shard-');

        if (idx === data.raftIds.length && data.raftIds.length > 0) {
          const divY = y - laneGap * 0.5;
          ctx.strokeStyle = 'rgba(139, 92, 246, 0.28)';
          ctx.setLineDash([5, 5]);
          ctx.beginPath();
          ctx.moveTo(8, divY);
          ctx.lineTo(width - RIGHT_PAD, divY);
          ctx.stroke();
          ctx.setLineDash([]);
        }

        ctx.strokeStyle = isShard
          ? 'rgba(139, 92, 246, 0.22)'
          : 'rgba(34, 211, 238, 0.18)';
        ctx.lineWidth = 1.25;
        ctx.beginPath();
        ctx.moveTo(GUTTER_W, y);
        ctx.lineTo(width - RIGHT_PAD, y);
        ctx.stroke();
      });
      ctx.restore();

      // 5. Diagonal causal message vectors
      const nextDrawnPackets: DrawnPacketHit[] = [];
      const curHover = hoverRef.current;

      ctx.save();
      ctx.beginPath();
      ctx.rect(GUTTER_W, TOP_RULER_H, plotWidth, usableH);
      ctx.clip();

      for (const pkt of data.packets) {
        const rawEnd = pkt.deliveredTick ?? pkt.deliverTick;
        const endTick = rawEnd <= pkt.sentTick ? pkt.sentTick + 0.45 : rawEnd;
        if (endTick < viewStart - 1 || pkt.sentTick > viewEnd + 1) {
          continue;
        }

        const y1 = laneYMap.get(pkt.from);
        const y2 = laneYMap.get(pkt.to);
        if (y1 === undefined || y2 === undefined) {
          continue;
        }

        const x1 = tickToX(pkt.sentTick);
        const x2 = tickToX(endTick);
        const color = getPacketColor(pkt);
        const isFuture = pkt.sentTick > curTick;
        const isHovered =
          curHover?.kind === 'packet' && curHover.packet.id === pkt.id;

        ctx.save();
        ctx.globalAlpha = isHovered ? 1 : isFuture ? 0.24 : 0.85;

        if (pkt.from === pkt.to) {
          ctx.beginPath();
          ctx.arc((x1 + x2) / 2, y1, 8, Math.PI, 0);
          ctx.strokeStyle = color;
          ctx.lineWidth = isHovered ? 2.4 : 1.4;
          ctx.stroke();
          nextDrawnPackets.push({ packet: pkt, ax: x1, ay: y1, bx: x2, by: y1 - 8 });
          ctx.restore();
          continue;
        }

        if (pkt.status === 'dropped') {
          const mx = x1 + (x2 - x1) * 0.55;
          const my = y1 + (y2 - y1) * 0.55;

          ctx.setLineDash([4, 3]);
          ctx.strokeStyle = COLORS.rose;
          ctx.lineWidth = isHovered ? 2.5 : 1.5;
          ctx.beginPath();
          ctx.moveTo(x1, y1);
          ctx.lineTo(mx, my);
          ctx.stroke();

          ctx.globalAlpha = isHovered ? 0.45 : isFuture ? 0.1 : 0.22;
          ctx.setLineDash([2, 4]);
          ctx.beginPath();
          ctx.moveTo(mx, my);
          ctx.lineTo(x2, y2);
          ctx.stroke();
          ctx.setLineDash([]);

          ctx.globalAlpha = isHovered ? 1 : isFuture ? 0.35 : 0.96;
          const xr = isHovered ? 5.5 : 4.2;
          ctx.beginPath();
          ctx.moveTo(mx - xr, my - xr);
          ctx.lineTo(mx + xr, my + xr);
          ctx.moveTo(mx + xr, my - xr);
          ctx.lineTo(mx - xr, my + xr);
          ctx.strokeStyle = COLORS.rose;
          ctx.lineWidth = 2;
          ctx.stroke();

          nextDrawnPackets.push({ packet: pkt, ax: x1, ay: y1, bx: mx, by: my });
        } else {
          if (pkt.status === 'in_flight') {
            ctx.setLineDash([5, 3]);
          }
          ctx.strokeStyle = color;
          ctx.lineWidth = isHovered ? 2.6 : 1.35;
          ctx.beginPath();
          ctx.moveTo(x1, y1);
          ctx.lineTo(x2, y2);
          ctx.stroke();
          ctx.setLineDash([]);

          ctx.beginPath();
          ctx.arc(x1, y1, isHovered ? 3 : 2, 0, Math.PI * 2);
          ctx.fillStyle = color;
          ctx.fill();

          const angle = Math.atan2(y2 - y1, x2 - x1);
          const headLen = isHovered ? 7.5 : 5.5;
          ctx.beginPath();
          ctx.moveTo(x2, y2);
          ctx.lineTo(
            x2 - headLen * Math.cos(angle - Math.PI / 6),
            y2 - headLen * Math.sin(angle - Math.PI / 6)
          );
          ctx.lineTo(
            x2 - headLen * Math.cos(angle + Math.PI / 6),
            y2 - headLen * Math.sin(angle + Math.PI / 6)
          );
          ctx.closePath();
          ctx.fillStyle = color;
          ctx.fill();

          nextDrawnPackets.push({ packet: pkt, ax: x1, ay: y1, bx: x2, by: y2 });
        }

        ctx.restore();
      }
      ctx.restore();
      drawnPacketsRef.current = nextDrawnPackets;

      // 6. Merkle Checkpoint Diamond Markers along top checkpoint rail
      const checkpointRailY = 31;
      const nextCheckpoints: DrawnPointHit[] = [];
      let lastCpX = -999;

      ctx.save();
      ctx.strokeStyle = 'rgba(34, 211, 238, 0.16)';
      ctx.beginPath();
      ctx.moveTo(GUTTER_W, checkpointRailY);
      ctx.lineTo(width - RIGHT_PAD, checkpointRailY);
      ctx.stroke();

      for (let i = 0; i < data.checkpoints.length; i++) {
        const cp = data.checkpoints[i];
        if (cp.tick < viewStart || cp.tick > viewEnd) {
          continue;
        }
        const cx = tickToX(cp.tick);
        const isMustDraw =
          i === 0 ||
          i === data.checkpoints.length - 1 ||
          cp.tick === curTick ||
          cp.tick === b.forkTick ||
          cp.violationCount > 0;
        if (!isMustDraw && cx - lastCpX < 10) {
          continue;
        }
        lastCpX = cx;

        const isHovered =
          curHover?.kind === 'checkpoint' && curHover.checkpoint.tick === cp.tick;
        const isCurrent = cp.tick === curTick;
        const r = isHovered || isCurrent ? 5.5 : 4;

        ctx.beginPath();
        ctx.moveTo(cx, checkpointRailY - r);
        ctx.lineTo(cx + r, checkpointRailY);
        ctx.lineTo(cx, checkpointRailY + r);
        ctx.lineTo(cx - r, checkpointRailY);
        ctx.closePath();

        ctx.fillStyle =
          cp.violationCount > 0
            ? COLORS.rose
            : isCurrent
              ? COLORS.cyan
              : COLORS.emerald;
        ctx.fill();
        ctx.strokeStyle = COLORS.obsidian;
        ctx.lineWidth = 1;
        ctx.stroke();

        nextCheckpoints.push({ x: cx, y: checkpointRailY, checkpoint: cp });
      }
      ctx.restore();
      drawnCheckpointsRef.current = nextCheckpoints;

      // 7. Pulsing Rose Explosion Markers for Invariant Violations
      const nextViolations: DrawnPointHit[] = [];
      ctx.save();
      for (const vm of data.violations) {
        if (vm.violation.tick < viewStart - 1 || vm.violation.tick > viewEnd + 1) {
          continue;
        }
        const vx = tickToX(vm.violation.tick);
        const vy = laneYMap.get(vm.entityId);
        if (vy === undefined) {
          continue;
        }

        const pulse = (tSec * 1.8) % 1;
        const ringR = 8 + pulse * 14;
        ctx.beginPath();
        ctx.arc(vx, vy, ringR, 0, Math.PI * 2);
        ctx.strokeStyle = `rgba(244, 63, 94, ${(1 - pulse) * 0.7})`;
        ctx.lineWidth = 1.6;
        ctx.stroke();

        ctx.beginPath();
        const spikes = 8;
        for (let s = 0; s < spikes * 2; s++) {
          const ang = (s * Math.PI) / spikes + tSec * 0.7;
          const rad = s % 2 === 0 ? 10 : 4.5;
          const sx = vx + Math.cos(ang) * rad;
          const sy = vy + Math.sin(ang) * rad;
          if (s === 0) {
            ctx.moveTo(sx, sy);
          } else {
            ctx.lineTo(sx, sy);
          }
        }
        ctx.closePath();
        ctx.fillStyle = COLORS.rose;
        ctx.shadowColor = COLORS.rose;
        ctx.shadowBlur = 12;
        ctx.fill();
        ctx.shadowBlur = 0;

        ctx.font = `800 8.5px ${MONO_FONT}`;
        ctx.fillStyle = '#ffffff';
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText('!', vx, vy + 0.5);

        ctx.font = `700 8px ${MONO_FONT}`;
        ctx.fillStyle = COLORS.rose;
        ctx.fillText(shortInvariantName(vm.violation.invariantId), vx, vy - 14);

        nextViolations.push({ x: vx, y: vy, violation: vm.violation });
      }
      ctx.restore();
      drawnViolationsRef.current = nextViolations;

      // 8. Left Sticky Gutter
      ctx.save();
      ctx.fillStyle = 'rgba(3, 7, 18, 0.97)';
      ctx.fillRect(0, 0, GUTTER_W, height);
      ctx.strokeStyle = 'rgba(51, 65, 85, 0.7)';
      ctx.beginPath();
      ctx.moveTo(GUTTER_W, 0);
      ctx.lineTo(GUTTER_W, height);
      ctx.stroke();

      ctx.font = `700 9.5px ${MONO_FONT}`;
      ctx.fillStyle = COLORS.cyan;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillText('MERKLE ◆', 10, checkpointRailY);

      ctx.font = `600 9px ${MONO_FONT}`;
      ctx.fillStyle = COLORS.slate400;
      ctx.fillText(`0..${maxTick}t`, 10, 13);

      for (const id of allEntities) {
        const y = laneYMap.get(id) ?? 0;
        const isShard = id.startsWith('Shard-');
        const crashed = Boolean(snapAtCur?.network.crashedNodes[id]);
        const isLeader = snapAtCur?.raftNodes[id]?.role === 'leader' && !crashed;

        ctx.beginPath();
        ctx.arc(14, y, 3.5, 0, Math.PI * 2);
        ctx.fillStyle = crashed
          ? COLORS.rose
          : isLeader
            ? COLORS.amber
            : isShard
              ? COLORS.violet
              : COLORS.cyan;
        ctx.fill();

        const label = isShard ? id.replace('Shard-', 'S:') : id;
        ctx.font = `600 10px ${MONO_FONT}`;
        ctx.fillStyle = crashed
          ? COLORS.rose
          : isLeader
            ? COLORS.amber
            : COLORS.slate200;
        ctx.textAlign = 'left';
        ctx.textBaseline = 'middle';
        ctx.fillText(label, 23, y);
      }
      ctx.restore();

      // 9. Glowing Cyan Time-Travel Scrubber Needle at currentTick
      if (curTick >= viewStart - 0.5 && curTick <= viewEnd + 0.5) {
        const nx = clamp(tickToX(curTick), GUTTER_W, width - RIGHT_PAD);
        ctx.save();
        ctx.shadowColor = COLORS.cyan;
        ctx.shadowBlur = 14;
        ctx.strokeStyle = COLORS.cyan;
        ctx.lineWidth = 2;
        ctx.beginPath();
        ctx.moveTo(nx, 18);
        ctx.lineTo(nx, height - BOTTOM_PAD + 4);
        ctx.stroke();
        ctx.shadowBlur = 0;

        const badgeText = `T:${curTick}`;
        ctx.font = `700 9.5px ${MONO_FONT}`;
        const bw = ctx.measureText(badgeText).width + 12;
        const bx = clamp(nx - bw / 2, GUTTER_W, width - RIGHT_PAD - bw);
        ctx.beginPath();
        ctx.roundRect(bx, 3, bw, 16, 4);
        ctx.fillStyle = COLORS.cyan;
        ctx.fill();

        ctx.fillStyle = COLORS.obsidian;
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(badgeText, bx + bw / 2, 11.5);
        ctx.restore();
      }

      rafId = window.requestAnimationFrame(renderFrame);
    };

    rafId = window.requestAnimationFrame(renderFrame);
    return () => window.cancelAnimationFrame(rafId);
  }, []);

  const clientXToTick = (clientX: number): number => {
    const canvas = canvasRef.current;
    if (!canvas) {
      return currentTick;
    }
    const rect = canvas.getBoundingClientRect();
    const x = clientX - rect.left;
    const { maxTick, viewStart, viewEnd, plotWidth } = getViewportWindow();
    const ratio = clamp((x - GUTTER_W) / plotWidth, 0, 1);
    const rawTick = viewStart + ratio * (viewEnd - viewStart);
    return clamp(Math.round(rawTick), 0, Math.max(0, branch.headTick, maxTick));
  };

  const handlePointerDown = (e: React.PointerEvent<HTMLCanvasElement>): void => {
    const canvas = canvasRef.current;
    if (!canvas) {
      return;
    }
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;

    if (e.button === 1 || e.button === 2 || e.shiftKey || e.altKey) {
      dragModeRef.current = 'pan';
      panAnchorRef.current = { startX: x, startPanTick: panStartTick };
      canvas.setPointerCapture(e.pointerId);
      return;
    }

    if (x >= GUTTER_W - 6) {
      dragModeRef.current = 'scrub';
      canvas.setPointerCapture(e.pointerId);
      const sought = clamp(clientXToTick(e.clientX), 0, branch.headTick);
      onSeekTick(sought);
    }
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLCanvasElement>): void => {
    const canvas = canvasRef.current;
    if (!canvas) {
      return;
    }
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;

    if (dragModeRef.current === 'scrub') {
      const sought = clamp(clientXToTick(e.clientX), 0, branch.headTick);
      onSeekTick(sought);
      return;
    }

    if (dragModeRef.current === 'pan') {
      const { maxTick, plotWidth } = getViewportWindow();
      const span = maxTick / zoom;
      const dx = x - panAnchorRef.current.startX;
      const deltaTicks = -(dx / plotWidth) * span;
      setPanStartTick(clamp(panAnchorRef.current.startPanTick + deltaTicks, 0, Math.max(0, maxTick - span)));
      return;
    }

    for (const vHit of drawnViolationsRef.current) {
      if (Math.hypot(x - vHit.x, y - vHit.y) <= 13 && vHit.violation) {
        setHover({ kind: 'violation', violation: vHit.violation, x, y });
        return;
      }
    }

    for (const cHit of drawnCheckpointsRef.current) {
      if (Math.hypot(x - cHit.x, y - cHit.y) <= 10 && cHit.checkpoint) {
        setHover({ kind: 'checkpoint', checkpoint: cHit.checkpoint, x, y });
        return;
      }
    }

    let bestPacket: VirtualPacket | null = null;
    let bestDist = 7;
    for (const pHit of drawnPacketsRef.current) {
      const d = distToSegment(x, y, pHit.ax, pHit.ay, pHit.bx, pHit.by);
      if (d < bestDist) {
        bestDist = d;
        bestPacket = pHit.packet;
      }
    }
    if (bestPacket) {
      setHover({ kind: 'packet', packet: bestPacket, x, y });
      return;
    }

    setHover(null);
  };

  const handlePointerUp = (e: React.PointerEvent<HTMLCanvasElement>): void => {
    const canvas = canvasRef.current;
    if (canvas && canvas.hasPointerCapture(e.pointerId)) {
      canvas.releasePointerCapture(e.pointerId);
    }
    dragModeRef.current = 'none';
  };

  const handleWheel = (e: React.WheelEvent<HTMLCanvasElement>): void => {
    const canvas = canvasRef.current;
    if (!canvas) {
      return;
    }
    const { maxTick, viewStart, viewEnd, plotWidth } = getViewportWindow();
    if (e.shiftKey || Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
      const delta = Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : e.deltaY;
      const span = maxTick / zoom;
      const shiftTicks = (delta / plotWidth) * span;
      setPanStartTick((prev) => clamp(prev + shiftTicks, 0, Math.max(0, maxTick - span)));
      return;
    }

    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const ratio = clamp((x - GUTTER_W) / plotWidth, 0, 1);
    const anchorTick = viewStart + ratio * (viewEnd - viewStart);

    const factor = e.deltaY < 0 ? 1.25 : 0.8;
    const nextZoom = clamp(zoom * factor, 1, 24);
    const nextSpan = maxTick / nextZoom;
    const nextStart = clamp(anchorTick - ratio * nextSpan, 0, Math.max(0, maxTick - nextSpan));
    setZoom(nextZoom);
    setPanStartTick(nextStart);
  };

  const panByFraction = (dir: -1 | 1): void => {
    const maxTick = Math.max(10, branch.headTick);
    const span = maxTick / zoom;
    setPanStartTick((prev) => clamp(prev + dir * span * 0.25, 0, Math.max(0, maxTick - span)));
  };

  const renderTooltip = (): React.ReactNode => {
    if (!hover) {
      return null;
    }
    const leftPx = clamp(hover.x + 14, 12, Math.max(12, sizeRef.current.width - 260));
    const topPx = clamp(hover.y - 14, 10, Math.max(10, sizeRef.current.height - 130));

    if (hover.kind === 'violation') {
      const v = hover.violation;
      return (
        <div
          className="pointer-events-none absolute z-20 w-64 rounded-lg border border-rose-500/50 bg-[#030712]/95 p-2.5 font-mono text-[10.5px] text-slate-200 shadow-glow-rose backdrop-blur-md"
          style={{ left: leftPx, top: topPx }}
        >
          <div className="flex items-center justify-between border-b border-rose-900/50 pb-1">
            <span className="font-bold text-rose-400">{v.invariantId}</span>
            <span className="rounded bg-rose-500/20 px-1.5 py-0.5 text-[9px] text-rose-300">
              T:{v.tick}
            </span>
          </div>
          <p className="mt-1 text-[10px] font-semibold text-slate-100">{v.summary}</p>
          <p className="mt-0.5 line-clamp-3 text-[9.5px] text-slate-400">{v.details}</p>
          <div className="mt-1 text-[9px] text-slate-500">
            Merkle: {v.merkleRoot.slice(0, 12)}
          </div>
        </div>
      );
    }

    if (hover.kind === 'checkpoint') {
      const cp = hover.checkpoint;
      return (
        <div
          className="pointer-events-none absolute z-20 w-56 rounded-lg border border-emerald-400/40 bg-[#030712]/95 p-2 font-mono text-[10px] text-slate-200 shadow-glow-emerald backdrop-blur-md"
          style={{ left: leftPx, top: topPx }}
        >
          <div className="flex items-center justify-between border-b border-slate-800 pb-1">
            <span className="font-bold text-emerald-300">Merkle Checkpoint</span>
            <span className="text-cyan-300">T:{cp.tick}</span>
          </div>
          <div className="mt-1 space-y-0.5 text-[9.5px] text-slate-400">
            <div>Hash: <b className="text-slate-200">{cp.merkleRoot.slice(0, 16)}…</b></div>
            <div>Packets Sent: <b className="text-cyan-300">{cp.totalPacketsSent}</b></div>
            <div>
              Violations:{' '}
              <b className={cp.violationCount > 0 ? 'text-rose-400' : 'text-emerald-300'}>
                {cp.violationCount}
              </b>
            </div>
          </div>
        </div>
      );
    }

    const pkt = hover.packet;
    const latency = (pkt.deliveredTick ?? pkt.deliverTick) - pkt.sentTick;
    return (
      <div
        className="pointer-events-none absolute z-20 w-60 rounded-lg border border-cyan-400/40 bg-[#030712]/95 p-2 font-mono text-[10px] text-slate-200 shadow-glow-cyan backdrop-blur-md"
        style={{ left: leftPx, top: topPx }}
      >
        <div className="flex items-center justify-between border-b border-slate-800 pb-1">
          <span className="font-bold text-cyan-300">{pkt.type}</span>
          <span
            className={`text-[9px] font-bold uppercase ${
              pkt.status === 'dropped' ? 'text-rose-400' : 'text-emerald-400'
            }`}
          >
            {pkt.status}
          </span>
        </div>
        <div className="mt-1 space-y-0.5 text-[9.5px] text-slate-400">
          <div>Route: <b className="text-slate-200">{pkt.from} → {pkt.to}</b></div>
          <div>
            Ticks: <b className="text-slate-200">T{pkt.sentTick} → T{pkt.deliveredTick ?? pkt.deliverTick}</b> ({latency}t)
          </div>
          <div>HLC: <b className="text-cyan-300">{pkt.hlc.physicalMs}:{pkt.hlc.logical}</b></div>
        </div>
      </div>
    );
  };

  return (
    <div className="flex h-full min-h-[260px] w-full select-none flex-col overflow-hidden rounded-xl border border-slate-800/90 bg-[#030712]">
      {/* Dedicated Top Space-Time Telemetry & Zoom Toolbar */}
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-slate-800/80 bg-[#090f1f]/90 px-3 py-1.5 font-mono text-[10px]">
        <div className="flex items-center gap-2 text-slate-300">
          <span className="font-bold text-cyan-300">{branch.name}</span>
          <span className="text-slate-500">|</span>
          <span>
            Scrubber: <b className="text-cyan-300">T:{currentTick}</b> / {branch.headTick}
          </span>
          <span className="hidden text-slate-500 sm:inline">
            · Click/drag diagram to time-travel
          </span>
        </div>

        <div className="flex items-center gap-1">
          {zoom > 1.01 && (
            <>
              <button
                type="button"
                onClick={() => panByFraction(-1)}
                className="rounded border border-slate-800 px-1.5 py-0.5 text-slate-300 hover:bg-slate-800"
                aria-label="Pan left"
              >
                ◀
              </button>
              <button
                type="button"
                onClick={() => panByFraction(1)}
                className="rounded border border-slate-800 px-1.5 py-0.5 text-slate-300 hover:bg-slate-800"
                aria-label="Pan right"
              >
                ▶
              </button>
            </>
          )}
          <button
            type="button"
            onClick={() => {
              setZoom(1);
              setPanStartTick(0);
            }}
            className={`rounded px-1.5 py-0.5 transition ${
              zoom <= 1.01
                ? 'bg-cyan-400/20 text-cyan-300'
                : 'text-slate-400 hover:bg-slate-800 hover:text-slate-200'
            }`}
          >
            Fit
          </button>
          <button
            type="button"
            onClick={() => setZoom((z) => clamp(z / 1.4, 1, 24))}
            className="rounded px-1.5 py-0.5 text-slate-300 hover:bg-slate-800"
            aria-label="Zoom out"
          >
            −
          </button>
          <span className="min-w-[34px] text-center text-cyan-300">{zoom.toFixed(1)}x</span>
          <button
            type="button"
            onClick={() => setZoom((z) => clamp(z * 1.4, 1, 24))}
            className="rounded px-1.5 py-0.5 text-slate-300 hover:bg-slate-800"
            aria-label="Zoom in"
          >
            +
          </button>
        </div>
      </div>

      {/* Main High-DPI Canvas Region */}
      <div ref={canvasHostRef} className="relative min-h-0 flex-1 overflow-hidden">
        <canvas
          ref={canvasRef}
          onPointerDown={handlePointerDown}
          onPointerMove={handlePointerMove}
          onPointerUp={handlePointerUp}
          onPointerCancel={handlePointerUp}
          onPointerLeave={() => {
            dragModeRef.current = 'none';
            setHover(null);
          }}
          onWheel={handleWheel}
          onContextMenu={(e) => e.preventDefault()}
          className="block h-full w-full cursor-ew-resize"
        />
        {renderTooltip()}
      </div>
    </div>
  );
}

export default SpaceTimeCanvas;
