'use client';

import React, { useEffect, useRef, useState } from 'react';
import type {
  ClusterSnapshot,
  LinkCondition,
  PacketType,
  RaftNodeState,
  ShardId,
  ShardState,
  VirtualPacket,
} from '../core/types';

export interface ClusterFabricCanvasProps {
  snapshot: ClusterSnapshot;
  selectedNodeId: string | null;
  onSelectNode?: (nodeId: string | null) => void;
  onToggleNodeCrash: (nodeId: string) => void;
  onInjectClockSkew?: (nodeId: string, skewMs: number) => void;
  onToggleLinkPartition: (from: string, to: string) => void;
}

type InteractionMode = 'crash' | 'skew' | 'partition';

interface Point2D {
  x: number;
  y: number;
}

interface LinkHitSegment {
  from: string;
  to: string;
  ax: number;
  ay: number;
  bx: number;
  by: number;
  mx: number;
  my: number;
  partUV: boolean;
  partVU: boolean;
  degraded: boolean;
  latencyTicks: number;
  dropRate: number;
  packetCount: number;
}

interface NodeHitTarget {
  kind: 'raft' | 'shard';
  id: string;
  x: number;
  y: number;
  radius: number;
}

interface PacketAnimEntry {
  packet: VirtualPacket;
  progress: number;
  burstAlpha: number;
  lastTickSeen: number;
}

type HoverTarget =
  | { kind: 'raft'; id: string; x: number; y: number }
  | { kind: 'shard'; id: ShardId; x: number; y: number }
  | {
      kind: 'link';
      from: string;
      to: string;
      x: number;
      y: number;
      partUV: boolean;
      partVU: boolean;
      latencyTicks: number;
      dropRate: number;
      packetCount: number;
    };

const COLORS = {
  obsidian: '#030712',
  abyssal900: '#090f1f',
  abyssal850: '#0f172a',
  cyan: '#22d3ee',
  violet: '#8b5cf6',
  emerald: '#34d399',
  amber: '#fbbf24',
  rose: '#f43f5e',
  slate200: '#e2e8f0',
  slate400: '#94a3b8',
  slate500: '#64748b',
  slate700: '#334155',
} as const;

const MONO_FONT =
  'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace';

const SKEW_PRESETS = [-5000, 500, 2500, 0] as const;

function clamp(val: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, val));
}

function getPacketVisualStyle(packet: VirtualPacket): {
  color: string;
  shortTag: string;
  dashed: boolean;
} {
  if (packet.status === 'dropped') {
    return { color: COLORS.rose, shortTag: 'DROP', dashed: true };
  }
  const type: PacketType = packet.type;
  if (
    type === 'RAFT_REQUEST_VOTE' ||
    type === 'RAFT_REQUEST_VOTE_RESPONSE' ||
    type === 'RAFT_PRE_VOTE' ||
    type === 'RAFT_PRE_VOTE_RESPONSE'
  ) {
    return {
      color: COLORS.amber,
      shortTag: type.includes('PRE_VOTE') ? 'PV' : 'RV',
      dashed: false,
    };
  }
  if (
    type.startsWith('2PC_') ||
    packet.protocol === '2pc'
  ) {
    const tagMap: Partial<Record<PacketType, string>> = {
      '2PC_PREPARE': '2PC:P',
      '2PC_VOTE_YES': '2PC:Y',
      '2PC_VOTE_NO': '2PC:N',
      '2PC_COMMIT': '2PC:C',
      '2PC_ABORT': '2PC:A',
      '2PC_ACK': '2PC:K',
    };
    return {
      color: COLORS.violet,
      shortTag: tagMap[type] ?? '2PC',
      dashed: false,
    };
  }
  if (
    type.startsWith('CRDT_') ||
    packet.protocol === 'crdt' ||
    packet.protocol === 'gossip'
  ) {
    return {
      color: COLORS.emerald,
      shortTag: 'CRDT',
      dashed: false,
    };
  }
  if (type === 'RAFT_APPEND_ENTRIES' || type === 'RAFT_APPEND_ENTRIES_RESPONSE') {
    return { color: COLORS.cyan, shortTag: 'AE', dashed: false };
  }
  if (type === 'RAFT_READ_INDEX' || type === 'RAFT_READ_INDEX_RESPONSE') {
    return { color: COLORS.cyan, shortTag: 'RI', dashed: false };
  }
  return { color: COLORS.cyan, shortTag: 'RPC', dashed: false };
}

function distanceToSegment(
  px: number,
  py: number,
  ax: number,
  ay: number,
  bx: number,
  by: number
): { dist: number; t: number; closestX: number; closestY: number } {
  const dx = bx - ax;
  const dy = by - ay;
  const lenSq = dx * dx + dy * dy;
  if (lenSq <= 0.0001) {
    const dist = Math.hypot(px - ax, py - ay);
    return { dist, t: 0, closestX: ax, closestY: ay };
  }
  const t = clamp(((px - ax) * dx + (py - ay) * dy) / lenSq, 0, 1);
  const closestX = ax + t * dx;
  const closestY = ay + t * dy;
  const dist = Math.hypot(px - closestX, py - closestY);
  return { dist, t, closestX, closestY };
}

function evalQuadBezier(p0: Point2D, p1: Point2D, p2: Point2D, t: number): Point2D {
  const inv = 1 - t;
  return {
    x: inv * inv * p0.x + 2 * inv * t * p1.x + t * t * p2.x,
    y: inv * inv * p0.y + 2 * inv * t * p1.y + t * t * p2.y,
  };
}

function isNodeIsolated(
  snapshot: ClusterSnapshot,
  nodeId: string,
  raftIds: readonly string[]
): boolean {
  if (snapshot.network.crashedNodes[nodeId]) {
    return false;
  }
  const others = raftIds.filter((id) => id !== nodeId && !snapshot.network.crashedNodes[id]);
  if (others.length === 0) {
    return false;
  }
  const isolatedGroup =
    snapshot.network.partitionGroups.length > 1 &&
    snapshot.network.partitionGroups.some((g) => g.length === 1 && g[0] === nodeId);
  if (isolatedGroup) {
    return true;
  }
  let reachable = false;
  for (const other of others) {
    const outLink = snapshot.network.links[`${nodeId}->${other}`];
    const inLink = snapshot.network.links[`${other}->${nodeId}`];
    if (outLink && !outLink.partitioned && inLink && !inLink.partitioned) {
      reachable = true;
      break;
    }
  }
  return !reachable;
}

function computeShardBalance(shard: ShardState): { total: number; escrow: number } {
  let total = 0;
  let escrow = 0;
  for (const acc of Object.values(shard.accounts)) {
    total += acc.balance + (acc.escrowLocked ?? 0);
    escrow += acc.escrowLocked ?? 0;
  }
  return { total, escrow };
}

function drawHexagon(
  ctx: CanvasRenderingContext2D,
  cx: number,
  cy: number,
  radius: number
): void {
  ctx.beginPath();
  for (let i = 0; i < 6; i++) {
    const angle = -Math.PI / 2 + (i * Math.PI) / 3;
    const x = cx + Math.cos(angle) * radius;
    const y = cy + Math.sin(angle) * radius;
    if (i === 0) {
      ctx.moveTo(x, y);
    } else {
      ctx.lineTo(x, y);
    }
  }
  ctx.closePath();
}

function drawCrown(
  ctx: CanvasRenderingContext2D,
  cx: number,
  cy: number,
  width: number,
  height: number
): void {
  const half = width / 2;
  ctx.beginPath();
  ctx.moveTo(cx - half, cy);
  ctx.lineTo(cx - half * 1.05, cy - height * 0.78);
  ctx.lineTo(cx - half * 0.45, cy - height * 0.35);
  ctx.lineTo(cx, cy - height);
  ctx.lineTo(cx + half * 0.45, cy - height * 0.35);
  ctx.lineTo(cx + half * 1.05, cy - height * 0.78);
  ctx.lineTo(cx + half, cy);
  ctx.closePath();
}

function drawPillBadge(
  ctx: CanvasRenderingContext2D,
  cx: number,
  cy: number,
  text: string,
  borderColor: string,
  bgColor: string,
  textColor: string,
  fontSize = 9.5
): void {
  ctx.save();
  ctx.font = `600 ${fontSize}px ${MONO_FONT}`;
  const metrics = ctx.measureText(text);
  const padX = 6;
  const boxW = metrics.width + padX * 2;
  const boxH = fontSize + 6;
  const x = cx - boxW / 2;
  const y = cy - boxH / 2;
  const r = 4;

  ctx.beginPath();
  ctx.roundRect(x, y, boxW, boxH, r);
  ctx.fillStyle = bgColor;
  ctx.fill();
  ctx.lineWidth = 1;
  ctx.strokeStyle = borderColor;
  ctx.stroke();

  ctx.fillStyle = textColor;
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  ctx.fillText(text, cx, cy + 0.5);
  ctx.restore();
}

export function ClusterFabricCanvas({
  snapshot,
  selectedNodeId,
  onSelectNode,
  onToggleNodeCrash,
  onInjectClockSkew,
  onToggleLinkPartition,
}: ClusterFabricCanvasProps): React.ReactElement {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);

  const [mode, setMode] = useState<InteractionMode>('crash');
  const [skewPresetMs, setSkewPresetMs] = useState<number>(-5000);
  const [hoverTarget, setHoverTarget] = useState<HoverTarget | null>(null);

  const snapshotRef = useRef<ClusterSnapshot>(snapshot);
  const selectedNodeRef = useRef<string | null>(selectedNodeId);
  const modeRef = useRef<InteractionMode>(mode);
  const hoverTargetRef = useRef<HoverTarget | null>(hoverTarget);

  snapshotRef.current = snapshot;
  selectedNodeRef.current = selectedNodeId;
  modeRef.current = mode;
  hoverTargetRef.current = hoverTarget;

  const sizeRef = useRef<{ width: number; height: number }>({ width: 720, height: 480 });
  const nodeHitTargetsRef = useRef<NodeHitTarget[]>([]);
  const linkHitSegmentsRef = useRef<LinkHitSegment[]>([]);
  const packetAnimRef = useRef<Map<string, PacketAnimEntry>>(new Map());
  const lastFrameMsRef = useRef<number>(0);

  const selectedRaftNode: RaftNodeState | null =
    selectedNodeId && snapshot.raftNodes[selectedNodeId]
      ? snapshot.raftNodes[selectedNodeId]
      : null;

  useEffect(() => {
    const container = containerRef.current;
    if (!container) {
      return;
    }

    const updateSize = (): void => {
      const rect = container.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        sizeRef.current = { width: rect.width, height: rect.height };
      }
    };
    updateSize();

    const observer = new ResizeObserver(() => {
      updateSize();
    });
    observer.observe(container);
    return () => {
      observer.disconnect();
    };
  }, []);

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

      const dtSec =
        lastFrameMsRef.current > 0
          ? clamp((nowMs - lastFrameMsRef.current) / 1000, 0.001, 0.05)
          : 0.016;
      lastFrameMsRef.current = nowMs;

      const { width, height } = sizeRef.current;
      const dpr = Math.min(window.devicePixelRatio || 1, 2.5);
      const targetW = Math.max(1, Math.floor(width * dpr));
      const targetH = Math.max(1, Math.floor(height * dpr));
      if (canvas.width !== targetW || canvas.height !== targetH) {
        canvas.width = targetW;
        canvas.height = targetH;
      }
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

      const snap = snapshotRef.current;
      const currentSelectedId = selectedNodeRef.current;
      const currentMode = modeRef.current;
      const currentHover = hoverTargetRef.current;
      const tSec = nowMs / 1000;

      // 1. Cyber-abyssal background & radar grid
      ctx.fillStyle = COLORS.obsidian;
      ctx.fillRect(0, 0, width, height);

      const cx = width / 2;
      const cy = height / 2 + 10;
      const usableSpan = Math.min(width - 64, height - 92);
      const outerRadius = clamp(usableSpan * 0.37, 82, 240);
      const innerRadius = clamp(outerRadius * 0.41, 38, 102);
      const nodeRadius = clamp(outerRadius * 0.165, 20, 30);
      const shardRadius = clamp(outerRadius * 0.145, 17, 25);

      const radialGlow = ctx.createRadialGradient(cx, cy, 8, cx, cy, outerRadius * 1.45);
      radialGlow.addColorStop(0, 'rgba(34, 211, 238, 0.07)');
      radialGlow.addColorStop(0.45, 'rgba(139, 92, 246, 0.035)');
      radialGlow.addColorStop(1, 'rgba(3, 7, 18, 0)');
      ctx.fillStyle = radialGlow;
      ctx.fillRect(0, 0, width, height);

      // Subtle orthogonal grid
      ctx.save();
      ctx.strokeStyle = 'rgba(34, 211, 238, 0.035)';
      ctx.lineWidth = 1;
      const gridStep = 36;
      for (let gx = (cx % gridStep) - gridStep; gx < width; gx += gridStep) {
        ctx.beginPath();
        ctx.moveTo(gx, 0);
        ctx.lineTo(gx, height);
        ctx.stroke();
      }
      for (let gy = (cy % gridStep) - gridStep; gy < height; gy += gridStep) {
        ctx.beginPath();
        ctx.moveTo(0, gy);
        ctx.lineTo(width, gy);
        ctx.stroke();
      }
      ctx.restore();

      // Concentric orbital reticles
      ctx.save();
      ctx.setLineDash([4, 6]);
      ctx.strokeStyle = 'rgba(34, 211, 238, 0.13)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.arc(cx, cy, outerRadius, 0, Math.PI * 2);
      ctx.stroke();

      ctx.strokeStyle = 'rgba(139, 92, 246, 0.16)';
      ctx.beginPath();
      ctx.arc(cx, cy, innerRadius, 0, Math.PI * 2);
      ctx.stroke();
      ctx.setLineDash([]);

      // Rotating radar degree markers on outer ring
      const tickCount = 36;
      for (let i = 0; i < tickCount; i++) {
        const ang = (i * Math.PI * 2) / tickCount + tSec * 0.04;
        const r1 = outerRadius + 8;
        const r2 = i % 3 === 0 ? outerRadius + 14 : outerRadius + 11;
        ctx.strokeStyle = i % 3 === 0 ? 'rgba(34, 211, 238, 0.25)' : 'rgba(148, 163, 184, 0.12)';
        ctx.beginPath();
        ctx.moveTo(cx + Math.cos(ang) * r1, cy + Math.sin(ang) * r1);
        ctx.lineTo(cx + Math.cos(ang) * r2, cy + Math.sin(ang) * r2);
        ctx.stroke();
      }
      ctx.restore();

      // 2. Compute deterministic positions for Raft nodes & Storage Shards
      const raftIds =
        snap.network.nodeIds.filter((id) => Boolean(snap.raftNodes[id])).length > 0
          ? snap.network.nodeIds.filter((id) => Boolean(snap.raftNodes[id]))
          : Object.keys(snap.raftNodes).sort();

      const shardOrder: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
      const shardIds: ShardId[] = shardOrder.filter((id) => Boolean(snap.shards[id]));

      const positionMap = new Map<string, Point2D>();
      const hitTargets: NodeHitTarget[] = [];

      raftIds.forEach((id, idx) => {
        const angle = -Math.PI / 2 + (idx * Math.PI * 2) / Math.max(1, raftIds.length);
        const pos: Point2D = {
          x: cx + Math.cos(angle) * outerRadius,
          y: cy + Math.sin(angle) * outerRadius,
        };
        positionMap.set(id, pos);
        hitTargets.push({ kind: 'raft', id, x: pos.x, y: pos.y, radius: nodeRadius });
      });

      shardIds.forEach((id, idx) => {
        const angle = Math.PI / 2 + (idx * Math.PI * 2) / Math.max(1, shardIds.length);
        const pos: Point2D = {
          x: cx + Math.cos(angle) * innerRadius,
          y: cy + Math.sin(angle) * innerRadius,
        };
        positionMap.set(id, pos);
        hitTargets.push({ kind: 'shard', id, x: pos.x, y: pos.y, radius: shardRadius });
      });

      // Fallback anchor for client/system packets
      positionMap.set('client', { x: cx, y: Math.max(26, cy - outerRadius - 56) });
      positionMap.set('system', { x: cx, y: cy });

      nodeHitTargetsRef.current = hitTargets;

      // 3. Draw Shard-to-Raft control bindings (subtle dashed violet filaments)
      ctx.save();
      for (const shardId of shardIds) {
        const shard = snap.shards[shardId];
        const shardPos = positionMap.get(shardId);
        if (!shard || !shardPos) {
          continue;
        }
        const leaderPos = positionMap.get(shard.leaderNodeId);
        if (leaderPos) {
          ctx.beginPath();
          ctx.setLineDash([3, 5]);
          ctx.strokeStyle = 'rgba(139, 92, 246, 0.22)';
          ctx.lineWidth = 1.25;
          ctx.moveTo(leaderPos.x, leaderPos.y);
          ctx.lineTo(shardPos.x, shardPos.y);
          ctx.stroke();
        }
        for (const repId of shard.replicaNodeIds) {
          if (repId === shard.leaderNodeId) {
            continue;
          }
          const repPos = positionMap.get(repId);
          if (!repPos) {
            continue;
          }
          ctx.beginPath();
          ctx.setLineDash([2, 6]);
          ctx.strokeStyle = 'rgba(139, 92, 246, 0.1)';
          ctx.lineWidth = 1;
          ctx.moveTo(repPos.x, repPos.y);
          ctx.lineTo(shardPos.x, shardPos.y);
          ctx.stroke();
        }
      }
      ctx.setLineDash([]);
      ctx.restore();

      // 4. Draw full Raft mesh links & prepare hit segments
      const nextLinkSegments: LinkHitSegment[] = [];
      for (let i = 0; i < raftIds.length; i++) {
        for (let j = i + 1; j < raftIds.length; j++) {
          const u = raftIds[i];
          const v = raftIds[j];
          const posU = positionMap.get(u);
          const posV = positionMap.get(v);
          if (!posU || !posV) {
            continue;
          }

          const linkUV: LinkCondition | undefined = snap.network.links[`${u}->${v}`];
          const linkVU: LinkCondition | undefined = snap.network.links[`${v}->${u}`];
          const partUV = Boolean(linkUV?.partitioned);
          const partVU = Boolean(linkVU?.partitioned);
          const bothPartitioned = partUV && partVU;
          const asymPartition = partUV !== partVU;
          const degraded =
            !bothPartitioned &&
            !asymPartition &&
            ((linkUV?.dropRate ?? 0) > 0 ||
              (linkVU?.dropRate ?? 0) > 0 ||
              (linkUV?.baseLatencyTicks ?? 1) > 3 ||
              (linkVU?.baseLatencyTicks ?? 1) > 3);

          const mx = (posU.x + posV.x) / 2;
          const my = (posU.y + posV.y) / 2;
          const latencyTicks = Math.max(
            linkUV?.baseLatencyTicks ?? 1,
            linkVU?.baseLatencyTicks ?? 1
          );
          const dropRate = Math.max(linkUV?.dropRate ?? 0, linkVU?.dropRate ?? 0);
          const packetCount = (linkUV?.packetCount ?? 0) + (linkVU?.packetCount ?? 0);

          nextLinkSegments.push({
            from: u,
            to: v,
            ax: posU.x,
            ay: posU.y,
            bx: posV.x,
            by: posV.y,
            mx,
            my,
            partUV,
            partVU,
            degraded,
            latencyTicks,
            dropRate,
            packetCount,
          });

          const isHovered =
            currentHover?.kind === 'link' &&
            ((currentHover.from === u && currentHover.to === v) ||
              (currentHover.from === v && currentHover.to === u));

          const endpointCrashed =
            Boolean(snap.network.crashedNodes[u]) || Boolean(snap.network.crashedNodes[v]);

          ctx.save();
          if (bothPartitioned) {
            ctx.setLineDash([6, 6]);
            ctx.strokeStyle = isHovered
              ? COLORS.rose
              : 'rgba(244, 63, 94, 0.62)';
            ctx.lineWidth = isHovered ? 2.6 : 1.75;
            ctx.beginPath();
            ctx.moveTo(posU.x, posU.y);
            ctx.lineTo(posV.x, posV.y);
            ctx.stroke();
            ctx.setLineDash([]);

            // Partition cut badge at midpoint
            ctx.beginPath();
            ctx.arc(mx, my, isHovered ? 9 : 7, 0, Math.PI * 2);
            ctx.fillStyle = COLORS.obsidian;
            ctx.fill();
            ctx.lineWidth = 1.4;
            ctx.strokeStyle = COLORS.rose;
            ctx.stroke();

            ctx.beginPath();
            ctx.moveTo(mx - 3.2, my - 3.2);
            ctx.lineTo(mx + 3.2, my + 3.2);
            ctx.moveTo(mx + 3.2, my - 3.2);
            ctx.lineTo(mx - 3.2, my + 3.2);
            ctx.strokeStyle = COLORS.rose;
            ctx.lineWidth = 1.5;
            ctx.stroke();
          } else if (asymPartition) {
            // Draw directed asymmetric arcs
            const dx = posV.x - posU.x;
            const dy = posV.y - posU.y;
            const len = Math.max(1, Math.hypot(dx, dy));
            const nx = -dy / len;
            const ny = dx / len;

            const drawHalf = (
              pStart: Point2D,
              pEnd: Point2D,
              side: number,
              isPart: boolean
            ): void => {
              const ctrl: Point2D = {
                x: (pStart.x + pEnd.x) / 2 + nx * side * 12,
                y: (pStart.y + pEnd.y) / 2 + ny * side * 12,
              };
              ctx.beginPath();
              if (isPart) {
                ctx.setLineDash([4, 5]);
                ctx.strokeStyle = isHovered ? COLORS.rose : 'rgba(244, 63, 94, 0.72)';
              } else {
                ctx.setLineDash([]);
                ctx.strokeStyle = isHovered ? COLORS.cyan : 'rgba(34, 211, 238, 0.28)';
              }
              ctx.lineWidth = isHovered ? 2.2 : 1.4;
              ctx.moveTo(pStart.x, pStart.y);
              ctx.quadraticCurveTo(ctrl.x, ctrl.y, pEnd.x, pEnd.y);
              ctx.stroke();
              ctx.setLineDash([]);
            };

            drawHalf(posU, posV, 1, partUV);
            drawHalf(posV, posU, 1, partVU);

            ctx.beginPath();
            ctx.arc(mx, my, 6.5, 0, Math.PI * 2);
            ctx.fillStyle = COLORS.obsidian;
            ctx.fill();
            ctx.strokeStyle = COLORS.amber;
            ctx.lineWidth = 1.25;
            ctx.stroke();

            ctx.fillStyle = COLORS.amber;
            ctx.font = `700 8px ${MONO_FONT}`;
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';
            ctx.fillText('1W', mx, my + 0.5);
          } else {
            ctx.beginPath();
            if (degraded) {
              ctx.setLineDash([4, 3]);
              ctx.strokeStyle = isHovered
                ? COLORS.amber
                : 'rgba(251, 191, 36, 0.32)';
            } else if (isHovered || currentMode === 'partition') {
              ctx.strokeStyle = isHovered
                ? COLORS.cyan
                : endpointCrashed
                  ? 'rgba(100, 116, 139, 0.16)'
                  : 'rgba(34, 211, 238, 0.24)';
            } else {
              ctx.strokeStyle = endpointCrashed
                ? 'rgba(100, 116, 139, 0.12)'
                : 'rgba(34, 211, 238, 0.15)';
            }
            ctx.lineWidth = isHovered ? 2.5 : 1.2;
            ctx.moveTo(posU.x, posU.y);
            ctx.lineTo(posV.x, posV.y);
            ctx.stroke();
            ctx.setLineDash([]);

            if (isHovered) {
              drawPillBadge(
                ctx,
                mx,
                my,
                'CUT LINK',
                COLORS.rose,
                'rgba(3, 7, 18, 0.92)',
                COLORS.rose,
                8.5
              );
            }
          }
          ctx.restore();
        }
      }
      linkHitSegmentsRef.current = nextLinkSegments;

      // 5. Sync and animate RPC packets along curved link trajectories
      const activePacketMap = packetAnimRef.current;
      const seenIds = new Set<string>();

      const feedPacket = (pkt: VirtualPacket): void => {
        seenIds.add(pkt.id);
        const stillInFlight =
          pkt.status === 'in_flight' || pkt.status === 'delayed' || pkt.status === 'duplicated';
        const existing = activePacketMap.get(pkt.id);
        if (!existing) {
          const initialProg = stillInFlight
            ? clamp(
                (snap.tick - pkt.sentTick + 0.2) /
                  Math.max(1, pkt.deliverTick - pkt.sentTick),
                0.05,
                0.92
              )
            : 0.25;
          activePacketMap.set(pkt.id, {
            packet: pkt,
            progress: initialProg,
            burstAlpha: 1,
            lastTickSeen: snap.tick,
          });
        } else {
          existing.packet = pkt;
          existing.lastTickSeen = snap.tick;
        }
      };

      for (const pkt of snap.network.packetsInFlight) {
        feedPacket(pkt);
      }
      const recentWindowStart = Math.max(0, snap.tick - 3);
      for (
        let i = snap.network.packetHistory.length - 1;
        i >= 0 && i >= snap.network.packetHistory.length - 80;
        i--
      ) {
        const pkt = snap.network.packetHistory[i];
        const refTick = pkt.deliveredTick ?? pkt.deliverTick;
        if (refTick >= recentWindowStart || pkt.sentTick >= recentWindowStart) {
          feedPacket(pkt);
        }
      }

      for (const [pktId, entry] of activePacketMap.entries()) {
        const pkt = entry.packet;
        const stillInFlight =
          pkt.status === 'in_flight' || pkt.status === 'delayed' || pkt.status === 'duplicated';
        const isInFlight = stillInFlight && seenIds.has(pktId);
        let targetProgress = 1;
        if (isInFlight) {
          const span = Math.max(1, pkt.deliverTick - pkt.sentTick);
          const tickProgress = (snap.tick - pkt.sentTick + 0.35) / span;
          targetProgress = clamp(tickProgress, 0.08, 0.94);
        } else if (pkt.status === 'dropped') {
          targetProgress = 0.5;
        } else {
          targetProgress = 1.0;
        }

        const speed = stillInFlight ? 12 : 15;
        entry.progress += (targetProgress - entry.progress) * Math.min(1, dtSec * speed);

        if (!isInFlight) {
          if (Math.abs(targetProgress - entry.progress) < 0.04) {
            entry.burstAlpha = Math.max(0, entry.burstAlpha - dtSec * 1.45);
          }
          if (!seenIds.has(pktId) || entry.burstAlpha <= 0.02) {
            activePacketMap.delete(pktId);
            continue;
          }
        }

        const fromPos = positionMap.get(pkt.from);
        const toPos = positionMap.get(pkt.to);
        if (!fromPos || !toPos) {
          continue;
        }

        const style = getPacketVisualStyle(pkt);
        const dx = toPos.x - fromPos.x;
        const dy = toPos.y - fromPos.y;
        const dist = Math.max(1, Math.hypot(dx, dy));
        const nx = -dy / dist;
        const ny = dx / dist;
        const laneSign = pkt.from < pkt.to ? 1 : -1;
        const curveOffset = pkt.from === pkt.to ? 26 : laneSign * Math.min(22, dist * 0.12);
        const ctrl: Point2D = {
          x: (fromPos.x + toPos.x) / 2 + nx * curveOffset,
          y: (fromPos.y + toPos.y) / 2 + ny * curveOffset,
        };

        const curPt = evalQuadBezier(fromPos, ctrl, toPos, entry.progress);
        const tailStartT = Math.max(0, entry.progress - 0.18);

        ctx.save();
        ctx.globalAlpha = clamp(entry.burstAlpha, 0, 1);

        // Comet trail along quadratic curve
        ctx.beginPath();
        const steps = 8;
        for (let s = 0; s <= steps; s++) {
          const st = tailStartT + ((entry.progress - tailStartT) * s) / steps;
          const pt = evalQuadBezier(fromPos, ctrl, toPos, st);
          if (s === 0) {
            ctx.moveTo(pt.x, pt.y);
          } else {
            ctx.lineTo(pt.x, pt.y);
          }
        }
        if (style.dashed) {
          ctx.setLineDash([4, 4]);
        }
        ctx.strokeStyle = style.color;
        ctx.lineWidth = pkt.status === 'dropped' ? 1.8 : 2.3;
        ctx.stroke();
        ctx.setLineDash([]);

        if (pkt.status === 'dropped') {
          // Dropped X burst at midpoint
          const crossR = 5.5 + (1 - entry.burstAlpha) * 3;
          ctx.beginPath();
          ctx.arc(curPt.x, curPt.y, crossR + 3, 0, Math.PI * 2);
          ctx.strokeStyle = `rgba(244, 63, 94, ${0.45 * entry.burstAlpha})`;
          ctx.lineWidth = 1.4;
          ctx.stroke();

          ctx.beginPath();
          ctx.moveTo(curPt.x - 4.5, curPt.y - 4.5);
          ctx.lineTo(curPt.x + 4.5, curPt.y + 4.5);
          ctx.moveTo(curPt.x + 4.5, curPt.y - 4.5);
          ctx.lineTo(curPt.x - 4.5, curPt.y + 4.5);
          ctx.strokeStyle = COLORS.rose;
          ctx.lineWidth = 2;
          ctx.stroke();
        } else {
          // Glowing packet orb
          ctx.shadowColor = style.color;
          ctx.shadowBlur = 10;
          ctx.beginPath();
          ctx.arc(curPt.x, curPt.y, 4.2, 0, Math.PI * 2);
          ctx.fillStyle = style.color;
          ctx.fill();

          ctx.shadowBlur = 0;
          ctx.beginPath();
          ctx.arc(curPt.x, curPt.y, 1.9, 0, Math.PI * 2);
          ctx.fillStyle = '#ffffff';
          ctx.fill();

          // Micro protocol tag
          ctx.font = `700 8.5px ${MONO_FONT}`;
          ctx.fillStyle = style.color;
          ctx.textAlign = 'center';
          ctx.textBaseline = 'bottom';
          ctx.fillText(style.shortTag, curPt.x, curPt.y - 6);
        }

        // Destination arrival pulse for delivered packets
        if (!stillInFlight && pkt.status !== 'dropped' && entry.progress > 0.85) {
          const rippleR = 6 + (1 - entry.burstAlpha) * 18;
          ctx.beginPath();
          ctx.arc(toPos.x, toPos.y, rippleR, 0, Math.PI * 2);
          ctx.strokeStyle = style.color;
          ctx.globalAlpha = entry.burstAlpha * 0.45;
          ctx.lineWidth = 1.5;
          ctx.stroke();
        }

        ctx.restore();
      }

      // 6. Center orbital telemetry core
      let liveSupply = 0;
      for (const shard of Object.values(snap.shards)) {
        liveSupply += computeShardBalance(shard).total;
      }
      const liveSupplyConserved = liveSupply === snap.initialTotalBalance;

      ctx.save();
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.font = `700 10px ${MONO_FONT}`;
      ctx.fillStyle = COLORS.slate400;
      ctx.fillText(`TICK ${snap.tick}`, cx, cy - 8);
      ctx.font = `600 9.5px ${MONO_FONT}`;
      ctx.fillStyle = liveSupplyConserved ? COLORS.emerald : COLORS.rose;
      ctx.fillText(`$${liveSupply.toLocaleString()}`, cx, cy + 6);
      ctx.restore();

      // 7. Render Inner Core Storage Shards
      for (const shardId of shardIds) {
        const shard = snap.shards[shardId];
        const pos = positionMap.get(shardId);
        if (!shard || !pos) {
          continue;
        }
        const { total } = computeShardBalance(shard);
        const lockCount = Object.keys(shard.activeLocks).length;
        const hasWaitEdge = snap.waitForGraph.some((w) => w.shardId === shardId);
        const isHovered = currentHover?.kind === 'shard' && currentHover.id === shardId;
        const isSelected = currentSelectedId === shardId;

        ctx.save();
        if (hasWaitEdge) {
          const pulse = 0.5 + 0.5 * Math.sin(tSec * 6);
          drawHexagon(ctx, pos.x, pos.y, shardRadius + 6 + pulse * 3);
          ctx.strokeStyle = `rgba(244, 63, 94, ${0.4 + pulse * 0.4})`;
          ctx.lineWidth = 1.6;
          ctx.stroke();
        }

        drawHexagon(ctx, pos.x, pos.y, shardRadius);
        ctx.fillStyle = COLORS.abyssal900;
        ctx.fill();
        ctx.lineWidth = isSelected || isHovered ? 2.4 : 1.7;
        ctx.strokeStyle = hasWaitEdge
          ? COLORS.rose
          : lockCount > 0
            ? COLORS.amber
            : COLORS.violet;
        if (isHovered || isSelected || lockCount > 0) {
          ctx.shadowColor = hasWaitEdge
            ? COLORS.rose
            : lockCount > 0
              ? COLORS.amber
              : COLORS.violet;
          ctx.shadowBlur = 12;
        }
        ctx.stroke();
        ctx.shadowBlur = 0;

        // Shard short name & balance
        const shortShard = shardId.replace('Shard-', '').toUpperCase();
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.font = `700 8.5px ${MONO_FONT}`;
        ctx.fillStyle = COLORS.slate200;
        ctx.fillText(shortShard, pos.x, pos.y - 6);

        ctx.font = `600 8.5px ${MONO_FONT}`;
        ctx.fillStyle = COLORS.emerald;
        ctx.fillText(`$${Math.round(total).toLocaleString()}`, pos.x, pos.y + 5);

        // Active locks & FT badge below shard
        const badgeText =
          lockCount > 0
            ? `LCK:${lockCount} FT:${shard.highestFencingTokenSeen}`
            : `FT:${shard.highestFencingTokenSeen}`;
        drawPillBadge(
          ctx,
          pos.x,
          pos.y + shardRadius + 10,
          badgeText,
          lockCount > 0 ? COLORS.amber : 'rgba(139, 92, 246, 0.5)',
          'rgba(3, 7, 18, 0.92)',
          lockCount > 0 ? COLORS.amber : COLORS.slate400,
          8.5
        );
        ctx.restore();
      }

      // 8. Render Outer Orbital Raft Nodes
      for (const nodeId of raftIds) {
        const node = snap.raftNodes[nodeId];
        const pos = positionMap.get(nodeId);
        if (!node || !pos) {
          continue;
        }

        const crashed =
          Boolean(snap.network.crashedNodes[nodeId]) || node.role === 'crashed';
        const paused =
          Boolean(snap.network.pausedNodes[nodeId]) || node.role === 'paused';
        const isolated = isNodeIsolated(snap, nodeId, raftIds);
        const clock = snap.clocks[nodeId];
        const isLeader = node.role === 'leader' && !crashed && !paused;
        const isCandidate = node.role === 'candidate' && !crashed && !paused;
        const isSelected = currentSelectedId === nodeId;
        const isHovered = currentHover?.kind === 'raft' && currentHover.id === nodeId;

        ctx.save();

        // Selection orbital reticle
        if (isSelected) {
          ctx.save();
          ctx.translate(pos.x, pos.y);
          ctx.rotate(tSec * 0.9);
          ctx.setLineDash([6, 5]);
          ctx.beginPath();
          ctx.arc(0, 0, nodeRadius + 11, 0, Math.PI * 2);
          ctx.strokeStyle = COLORS.cyan;
          ctx.lineWidth = 1.8;
          ctx.stroke();
          ctx.restore();
        }

        // Leader golden/amber halo & crown
        if (isLeader) {
          const haloPulse = 0.7 + 0.3 * Math.sin(tSec * 3.5);
          const haloGrad = ctx.createRadialGradient(
            pos.x,
            pos.y,
            nodeRadius * 0.7,
            pos.x,
            pos.y,
            nodeRadius + 18
          );
          haloGrad.addColorStop(0, `rgba(251, 191, 36, ${0.32 * haloPulse})`);
          haloGrad.addColorStop(1, 'rgba(251, 191, 36, 0)');
          ctx.fillStyle = haloGrad;
          ctx.beginPath();
          ctx.arc(pos.x, pos.y, nodeRadius + 18, 0, Math.PI * 2);
          ctx.fill();

          // Crown icon above node
          ctx.save();
          ctx.shadowColor = COLORS.amber;
          ctx.shadowBlur = 10;
          drawCrown(ctx, pos.x, pos.y - nodeRadius - 5, 18, 11);
          ctx.fillStyle = COLORS.amber;
          ctx.fill();
          ctx.restore();
        }

        // Candidate pulsing aura
        if (isCandidate) {
          const pulse = 0.5 + 0.5 * Math.sin(tSec * 7);
          ctx.beginPath();
          ctx.arc(pos.x, pos.y, nodeRadius + 7 + pulse * 4, 0, Math.PI * 2);
          ctx.strokeStyle = `rgba(251, 191, 36, ${0.4 + pulse * 0.4})`;
          ctx.lineWidth = 1.6;
          ctx.stroke();
        }

        // Follower election timeout progress arc
        if (node.role === 'follower' && !crashed && !paused) {
          const timeoutSpan = Math.max(1, node.electionTimeoutTicks);
          const remaining = Math.max(0, node.electionDeadlineTick - snap.tick);
          const elapsedRatio = clamp(1 - remaining / timeoutSpan, 0, 1);

          ctx.beginPath();
          ctx.arc(pos.x, pos.y, nodeRadius + 5, 0, Math.PI * 2);
          ctx.strokeStyle = 'rgba(148, 163, 184, 0.16)';
          ctx.lineWidth = 2.6;
          ctx.stroke();

          if (elapsedRatio > 0.01) {
            const arcColor =
              elapsedRatio > 0.84
                ? COLORS.rose
                : elapsedRatio > 0.62
                  ? COLORS.amber
                  : COLORS.cyan;
            ctx.beginPath();
            ctx.arc(
              pos.x,
              pos.y,
              nodeRadius + 5,
              -Math.PI / 2,
              -Math.PI / 2 + elapsedRatio * Math.PI * 2
            );
            ctx.strokeStyle = arcColor;
            ctx.lineWidth = 2.6;
            ctx.stroke();
          }
        }

        // Isolated dashed outer ring
        if (isolated) {
          ctx.save();
          ctx.setLineDash([4, 4]);
          ctx.beginPath();
          ctx.arc(pos.x, pos.y, nodeRadius + 8.5, 0, Math.PI * 2);
          ctx.strokeStyle = COLORS.rose;
          ctx.lineWidth = 1.5;
          ctx.stroke();
          ctx.restore();
        }

        // Main Raft node body
        ctx.beginPath();
        ctx.arc(pos.x, pos.y, nodeRadius, 0, Math.PI * 2);
        ctx.fillStyle = crashed ? '#120810' : COLORS.abyssal900;
        ctx.fill();

        const strokeColor = crashed
          ? COLORS.rose
          : paused
            ? COLORS.amber
            : isLeader
              ? COLORS.amber
              : isCandidate
                ? COLORS.violet
                : isHovered || isSelected
                  ? COLORS.cyan
                  : 'rgba(34, 211, 238, 0.65)';
        ctx.lineWidth = isHovered || isSelected || isLeader ? 2.6 : 1.8;
        ctx.strokeStyle = strokeColor;
        if (isHovered || isLeader || isSelected) {
          ctx.shadowColor = strokeColor;
          ctx.shadowBlur = 14;
        }
        ctx.stroke();
        ctx.shadowBlur = 0;

        // Node internal text: ID, Term & Fencing Token
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.font = `700 10.5px ${MONO_FONT}`;
        ctx.fillStyle = crashed ? COLORS.rose : COLORS.slate200;
        ctx.fillText(nodeId, pos.x, pos.y - 7);

        ctx.font = `600 9px ${MONO_FONT}`;
        ctx.fillStyle = isLeader ? COLORS.amber : crashed ? COLORS.slate500 : COLORS.cyan;
        ctx.fillText(`T:${node.currentTerm} F:${node.fencingToken}`, pos.x, pos.y + 6);

        // Crashed X overlay / Paused bars overlay
        if (crashed) {
          const xr = nodeRadius * 0.56;
          ctx.beginPath();
          ctx.moveTo(pos.x - xr, pos.y - xr);
          ctx.lineTo(pos.x + xr, pos.y + xr);
          ctx.moveTo(pos.x + xr, pos.y - xr);
          ctx.lineTo(pos.x - xr, pos.y + xr);
          ctx.strokeStyle = 'rgba(244, 63, 94, 0.78)';
          ctx.lineWidth = 2.8;
          ctx.stroke();
        } else if (paused) {
          ctx.fillStyle = 'rgba(251, 191, 36, 0.7)';
          ctx.fillRect(pos.x - 6, pos.y - 14, 4, 10);
          ctx.fillRect(pos.x + 2, pos.y - 14, 4, 10);
        }

        // Status / Role / Isolated / Skew badges below node
        let badgeY = pos.y + nodeRadius + 13;
        if (crashed) {
          drawPillBadge(
            ctx,
            pos.x,
            badgeY,
            'CRASHED',
            COLORS.rose,
            'rgba(60, 10, 22, 0.92)',
            COLORS.rose,
            8.5
          );
          badgeY += 16;
        } else if (paused) {
          drawPillBadge(
            ctx,
            pos.x,
            badgeY,
            'PAUSED',
            COLORS.amber,
            'rgba(45, 30, 6, 0.92)',
            COLORS.amber,
            8.5
          );
          badgeY += 16;
        } else if (isolated) {
          drawPillBadge(
            ctx,
            pos.x,
            badgeY,
            'ISOLATED',
            COLORS.rose,
            'rgba(50, 10, 22, 0.92)',
            COLORS.rose,
            8.5
          );
          badgeY += 16;
        } else if (isLeader) {
          drawPillBadge(
            ctx,
            pos.x,
            badgeY,
            'LEADER',
            COLORS.amber,
            'rgba(40, 28, 6, 0.9)',
            COLORS.amber,
            8.5
          );
          badgeY += 16;
        } else if (isCandidate) {
          const voteLabel = node.isPreVotePhase
            ? `PRE-VOTE ${node.preVotesReceived?.length ?? 0}`
            : `CANDIDATE ${node.votesReceived.length}`;
          drawPillBadge(
            ctx,
            pos.x,
            badgeY,
            voteLabel,
            COLORS.violet,
            'rgba(28, 16, 52, 0.92)',
            COLORS.violet,
            8.5
          );
          badgeY += 16;
        }

        if (clock && (clock.skewOffsetMs !== 0 || Math.abs(clock.driftRate - 1) > 0.001)) {
          const skewText = `${clock.skewOffsetMs >= 0 ? '+' : ''}${clock.skewOffsetMs}ms`;
          drawPillBadge(
            ctx,
            pos.x,
            badgeY,
            `CLK ${skewText}`,
            clock.skewOffsetMs < 0 ? COLORS.rose : COLORS.amber,
            'rgba(3, 7, 18, 0.92)',
            clock.skewOffsetMs < 0 ? COLORS.rose : COLORS.amber,
            8
          );
        }

        ctx.restore();
      }

      rafId = window.requestAnimationFrame(renderFrame);
    };

    rafId = window.requestAnimationFrame(renderFrame);
    return () => {
      window.cancelAnimationFrame(rafId);
    };
  }, []);

  const hitTestPoint = (clientX: number, clientY: number): HoverTarget | null => {
    const canvas = canvasRef.current;
    if (!canvas) {
      return null;
    }
    const rect = canvas.getBoundingClientRect();
    const x = clientX - rect.left;
    const y = clientY - rect.top;

    // 1. Check nodes & shards first (unless strictly inside node circle)
    for (const target of nodeHitTargetsRef.current) {
      const dist = Math.hypot(x - target.x, y - target.y);
      if (dist <= target.radius + 6) {
        if (target.kind === 'raft') {
          return { kind: 'raft', id: target.id, x: target.x, y: target.y };
        }
        return {
          kind: 'shard',
          id: target.id as ShardId,
          x: target.x,
          y: target.y,
        };
      }
    }

    // 2. Check mesh links (away from endpoint circles)
    const tolerance = modeRef.current === 'partition' ? 14 : 9;
    let bestLink: LinkHitSegment | null = null;
    let bestDist = tolerance;
    let bestPoint: Point2D = { x, y };

    for (const seg of linkHitSegmentsRef.current) {
      const distA = Math.hypot(x - seg.ax, y - seg.ay);
      const distB = Math.hypot(x - seg.bx, y - seg.by);
      if (distA < 28 || distB < 28) {
        continue;
      }
      const res = distanceToSegment(x, y, seg.ax, seg.ay, seg.bx, seg.by);
      if (res.dist < bestDist) {
        bestDist = res.dist;
        bestLink = seg;
        bestPoint = { x: res.closestX, y: res.closestY };
      }
    }

    if (bestLink) {
      return {
        kind: 'link',
        from: bestLink.from,
        to: bestLink.to,
        x: bestPoint.x,
        y: bestPoint.y,
        partUV: bestLink.partUV,
        partVU: bestLink.partVU,
        latencyTicks: bestLink.latencyTicks,
        dropRate: bestLink.dropRate,
        packetCount: bestLink.packetCount,
      };
    }

    return null;
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLCanvasElement>): void => {
    const hit = hitTestPoint(e.clientX, e.clientY);
    setHoverTarget((prev) => {
      if (!prev && !hit) {
        return prev;
      }
      if (prev && hit && prev.kind === hit.kind) {
        if (
          prev.kind === 'raft' &&
          hit.kind === 'raft' &&
          prev.id === hit.id
        ) {
          return prev;
        }
        if (
          prev.kind === 'shard' &&
          hit.kind === 'shard' &&
          prev.id === hit.id
        ) {
          return prev;
        }
        if (
          prev.kind === 'link' &&
          hit.kind === 'link' &&
          prev.from === hit.from &&
          prev.to === hit.to
        ) {
          return prev;
        }
      }
      return hit;
    });
  };

  const handleCanvasClick = (e: React.MouseEvent<HTMLCanvasElement>): void => {
    const hit = hitTestPoint(e.clientX, e.clientY);
    if (!hit) {
      onSelectNode?.(null);
      return;
    }

    if (hit.kind === 'raft') {
      onSelectNode?.(hit.id);
      if (e.shiftKey && onInjectClockSkew) {
        const curSkew = snapshot.clocks[hit.id]?.skewOffsetMs ?? 0;
        const nextSkew = curSkew >= 0 ? -5000 : 500;
        onInjectClockSkew(hit.id, nextSkew);
        return;
      }
      if (mode === 'crash') {
        onToggleNodeCrash(hit.id);
      } else if (mode === 'skew') {
        onInjectClockSkew?.(hit.id, skewPresetMs);
      }
      return;
    }

    if (hit.kind === 'shard') {
      onSelectNode?.(hit.id);
      return;
    }

    if (hit.kind === 'link') {
      // If asymmetrically partitioned where only B->A is cut, target B->A so clicking heals it cleanly
      if (!hit.partUV && hit.partVU) {
        onToggleLinkPartition(hit.to, hit.from);
      } else {
        onToggleLinkPartition(hit.from, hit.to);
      }
    }
  };

  const renderHoverTooltip = (): React.ReactNode => {
    if (!hoverTarget) {
      return null;
    }

    const leftPx = clamp(hoverTarget.x + 16, 12, Math.max(12, sizeRef.current.width - 235));
    const topPx = clamp(hoverTarget.y - 12, 50, Math.max(50, sizeRef.current.height - 135));

    if (hoverTarget.kind === 'raft') {
      const node = snapshot.raftNodes[hoverTarget.id];
      const clock = snapshot.clocks[hoverTarget.id];
      if (!node) {
        return null;
      }
      const crashed = Boolean(snapshot.network.crashedNodes[hoverTarget.id]);
      return (
        <div
          className="pointer-events-none absolute z-20 w-56 rounded-lg border border-cyan-400/35 bg-[#030712]/95 p-2.5 font-mono text-[11px] text-slate-200 shadow-glow-cyan backdrop-blur-md"
          style={{ left: leftPx, top: topPx }}
        >
          <div className="flex items-center justify-between border-b border-slate-800 pb-1">
            <span className="font-bold text-cyan-300">{node.nodeId}</span>
            <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] uppercase text-amber-300">
              {crashed ? 'crashed' : node.role}
            </span>
          </div>
          <div className="mt-1.5 grid grid-cols-2 gap-x-2 gap-y-0.5 text-[10px] text-slate-400">
            <span>Term: <b className="text-slate-200">{node.currentTerm}</b></span>
            <span>Fence: <b className="text-amber-300">{node.fencingToken}</b></span>
            <span>Log Len: <b className="text-slate-200">{node.log.length}</b></span>
            <span>Commit: <b className="text-emerald-300">{node.commitIndex}</b></span>
            <span>HLC ms: <b className="text-cyan-300">{clock?.hlc.physicalMs ?? 0}</b></span>
            <span>Skew: <b className="text-rose-300">{clock?.skewOffsetMs ?? 0}ms</b></span>
          </div>
          <div className="mt-1.5 border-t border-slate-800/80 pt-1 text-[9.5px] text-cyan-400/90">
            {mode === 'crash'
              ? 'Click: Crash/Recover · Shift+Click: Skew'
              : mode === 'skew'
                ? `Click: Inject ${skewPresetMs}ms skew`
                : 'Click: Select node · Click edges to cut/heal'}
          </div>
        </div>
      );
    }

    if (hoverTarget.kind === 'shard') {
      const shard = snapshot.shards[hoverTarget.id];
      if (!shard) {
        return null;
      }
      const { total, escrow } = computeShardBalance(shard);
      const lockCount = Object.keys(shard.activeLocks).length;
      return (
        <div
          className="pointer-events-none absolute z-20 w-56 rounded-lg border border-violet-500/40 bg-[#030712]/95 p-2.5 font-mono text-[11px] text-slate-200 shadow-glow-violet backdrop-blur-md"
          style={{ left: leftPx, top: topPx }}
        >
          <div className="flex items-center justify-between border-b border-slate-800 pb-1">
            <span className="font-bold text-violet-300">{shard.shardId}</span>
            <span className="text-[10px] text-emerald-300">${total.toLocaleString()}</span>
          </div>
          <div className="mt-1.5 space-y-0.5 text-[10px] text-slate-400">
            <div>Leader: <b className="text-slate-200">{shard.leaderNodeId}</b></div>
            <div>Active Locks: <b className="text-amber-300">{lockCount}</b> · Escrow: <b className="text-slate-200">${escrow}</b></div>
            <div>WAL Records: <b className="text-slate-200">{shard.wal.length}</b> · Max Fence: <b className="text-cyan-300">{shard.highestFencingTokenSeen}</b></div>
          </div>
        </div>
      );
    }

    const statusLabel =
      hoverTarget.partUV && hoverTarget.partVU
        ? 'PARTITIONED'
        : hoverTarget.partUV !== hoverTarget.partVU
          ? 'ASYMMETRIC SPLIT'
          : 'CONNECTED';

    return (
      <div
        className="pointer-events-none absolute z-20 w-56 rounded-lg border border-slate-700 bg-[#030712]/95 p-2.5 font-mono text-[11px] text-slate-200 shadow-lg backdrop-blur-md"
        style={{ left: leftPx, top: topPx }}
      >
        <div className="flex items-center justify-between border-b border-slate-800 pb-1">
          <span className="font-bold text-slate-100">
            {hoverTarget.from} ↔ {hoverTarget.to}
          </span>
          <span
            className={`text-[9.5px] font-bold ${
              statusLabel === 'CONNECTED' ? 'text-emerald-400' : 'text-rose-400'
            }`}
          >
            {statusLabel}
          </span>
        </div>
        <div className="mt-1.5 grid grid-cols-2 gap-1 text-[10px] text-slate-400">
          <span>Latency: <b className="text-slate-200">{hoverTarget.latencyTicks}t</b></span>
          <span>Drop: <b className="text-slate-200">{Math.round(hoverTarget.dropRate * 100)}%</b></span>
          <span>Packets: <b className="text-cyan-300">{hoverTarget.packetCount}</b></span>
        </div>
        <div className="mt-1.5 border-t border-slate-800/80 pt-1 text-[9.5px] text-rose-300">
          Click link edge to {statusLabel === 'CONNECTED' ? 'cut partition' : 'heal link'}
        </div>
      </div>
    );
  };

  return (
    <div
      ref={containerRef}
      className="relative h-full min-h-[320px] w-full select-none overflow-hidden rounded-xl border border-slate-800/90 bg-[#030712]"
    >
      <canvas
        ref={canvasRef}
        onPointerMove={handlePointerMove}
        onPointerLeave={() => setHoverTarget(null)}
        onClick={handleCanvasClick}
        className={`block h-full w-full ${
          hoverTarget ? 'cursor-pointer' : mode === 'partition' ? 'cursor-crosshair' : 'cursor-default'
        }`}
      />

      {/* Top-Left Interaction Mode Pill */}
      <div className="absolute left-3 top-3 z-10 flex flex-wrap items-center gap-1.5 rounded-lg border border-slate-800/90 bg-[#090f1f]/90 px-2 py-1.5 font-mono text-[10px] backdrop-blur-md">
        <span className="px-1 font-semibold uppercase tracking-wider text-slate-400">
          Mode
        </span>
        <button
          type="button"
          onClick={() => setMode('crash')}
          className={`rounded px-2 py-0.5 transition ${
            mode === 'crash'
              ? 'border border-rose-500/60 bg-rose-500/20 text-rose-300'
              : 'border border-transparent text-slate-400 hover:bg-slate-800/80 hover:text-slate-200'
          }`}
        >
          Crash/Recover Node
        </button>
        <button
          type="button"
          onClick={() => setMode('skew')}
          className={`rounded px-2 py-0.5 transition ${
            mode === 'skew'
              ? 'border border-amber-400/60 bg-amber-400/20 text-amber-300'
              : 'border border-transparent text-slate-400 hover:bg-slate-800/80 hover:text-slate-200'
          }`}
        >
          Inject Clock Skew
        </button>
        <button
          type="button"
          onClick={() => setMode('partition')}
          className={`rounded px-2 py-0.5 transition ${
            mode === 'partition'
              ? 'border border-cyan-400/60 bg-cyan-400/20 text-cyan-300'
              : 'border border-transparent text-slate-400 hover:bg-slate-800/80 hover:text-slate-200'
          }`}
        >
          Cut/Heal Link
        </button>

        {mode === 'skew' && (
          <div className="ml-1 flex items-center gap-1 border-l border-slate-700/80 pl-2">
            {SKEW_PRESETS.map((ms) => (
              <button
                key={ms}
                type="button"
                onClick={() => setSkewPresetMs(ms)}
                className={`rounded px-1.5 py-0.5 text-[9.5px] transition ${
                  skewPresetMs === ms
                    ? 'bg-amber-400/25 text-amber-200 ring-1 ring-amber-400/60'
                    : 'text-slate-400 hover:bg-slate-800'
                }`}
              >
                {ms === 0 ? 'Reset' : `${ms > 0 ? '+' : ''}${ms}ms`}
              </button>
            ))}
          </div>
        )}
      </div>

      {/* Top-Right Protocol Legend & Live Telemetry */}
      <div className="pointer-events-none absolute right-3 top-3 z-10 hidden items-center gap-3 rounded-lg border border-slate-800/90 bg-[#090f1f]/85 px-2.5 py-1.5 font-mono text-[10px] text-slate-300 backdrop-blur-md lg:flex">
        <span className="flex items-center gap-1">
          <span className="h-2 w-2 rounded-full bg-cyan-400" />
          AE
        </span>
        <span className="flex items-center gap-1">
          <span className="h-2 w-2 rounded-full bg-amber-400" />
          RV/PV
        </span>
        <span className="flex items-center gap-1">
          <span className="h-2 w-2 rounded-full bg-violet-500" />
          2PC
        </span>
        <span className="flex items-center gap-1">
          <span className="h-2 w-2 rounded-full bg-emerald-400" />
          CRDT
        </span>
        <span className="flex items-center gap-1">
          <span className="h-2 w-2 rounded-full bg-rose-500" />
          DROP
        </span>
        <span className="border-l border-slate-700 pl-2 text-slate-400">
          TX:{snapshot.network.totalPacketsSent} · DROP:{snapshot.network.totalPacketsDropped}
        </span>
      </div>

      {/* Bottom Selected Node Quick-Action Bar */}
      {selectedRaftNode ? (
        <div className="absolute bottom-3 left-3 z-10 flex flex-wrap items-center gap-1.5 rounded-lg border border-cyan-400/35 bg-[#090f1f]/92 px-2.5 py-1.5 font-mono text-[10px] text-slate-200 shadow-glow-cyan backdrop-blur-md">
          <span className="font-bold text-cyan-300">{selectedRaftNode.nodeId}</span>
          <span className="text-slate-400">
            T:{selectedRaftNode.currentTerm} F:{selectedRaftNode.fencingToken}
          </span>
          <button
            type="button"
            onClick={() => onToggleNodeCrash(selectedRaftNode.nodeId)}
            className="ml-1 rounded border border-rose-500/50 bg-rose-500/15 px-2 py-0.5 text-rose-300 transition hover:bg-rose-500/25"
          >
            {snapshot.network.crashedNodes[selectedRaftNode.nodeId] ? 'Recover' : 'Crash'}
          </button>
          {onInjectClockSkew && (
            <>
              <button
                type="button"
                onClick={() => onInjectClockSkew(selectedRaftNode.nodeId, -5000)}
                className="rounded border border-amber-400/40 bg-amber-400/10 px-1.5 py-0.5 text-amber-300 transition hover:bg-amber-400/20"
              >
                -5000ms
              </button>
              <button
                type="button"
                onClick={() => onInjectClockSkew(selectedRaftNode.nodeId, 500)}
                className="rounded border border-amber-400/40 bg-amber-400/10 px-1.5 py-0.5 text-amber-300 transition hover:bg-amber-400/20"
              >
                +500ms
              </button>
              {(snapshot.clocks[selectedRaftNode.nodeId]?.skewOffsetMs ?? 0) !== 0 && (
                <button
                  type="button"
                  onClick={() => onInjectClockSkew(selectedRaftNode.nodeId, 0)}
                  className="rounded border border-slate-700 bg-slate-800 px-1.5 py-0.5 text-slate-300 transition hover:bg-slate-700"
                >
                  Reset Clk
                </button>
              )}
            </>
          )}
          {onSelectNode && (
            <button
              type="button"
              onClick={() => onSelectNode(null)}
              className="ml-1 rounded px-1.5 py-0.5 text-slate-400 hover:bg-slate-800 hover:text-slate-200"
              aria-label="Clear selection"
            >
              ×
            </button>
          )}
        </div>
      ) : (
        <div className="pointer-events-none absolute bottom-3 left-3 z-10 rounded-md border border-slate-800/70 bg-[#090f1f]/75 px-2 py-1 font-mono text-[10px] text-slate-400">
          Click nodes for actions · Shift+Click node for clock skew · Click any mesh link to cut/heal
        </div>
      )}

      {renderHoverTooltip()}
    </div>
  );
}

export default ClusterFabricCanvas;
