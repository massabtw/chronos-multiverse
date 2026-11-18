'use client';

import React, { useEffect, useMemo, useRef, useState } from 'react';
import type { UniverseBranch } from '../core/types';

export interface MultiverseDagCanvasProps {
  branches: UniverseBranch[];
  activeBranchId: string;
  currentTick: number;
  onSelectBranch: (branchId: string) => void;
}

interface PositionedBranch {
  branch: UniverseBranch;
  laneIndex: number;
  depth: number;
  violationCount: number;
  violationTicks: number[];
}

interface BranchHitRegion {
  branchId: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  terminalX: number;
  terminalY: number;
}

const COLORS = {
  obsidian: '#030712',
  abyssal900: '#090f1f',
  cyan: '#22d3ee',
  violet: '#8b5cf6',
  emerald: '#34d399',
  amber: '#fbbf24',
  rose: '#f43f5e',
  slate100: '#f1f5f9',
  slate300: '#cbd5e1',
  slate400: '#94a3b8',
  slate500: '#64748b',
} as const;

const MONO_FONT =
  'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace';

function clamp(val: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, val));
}

function truncateLabel(text: string, maxLen: number): string {
  if (text.length <= maxLen) {
    return text;
  }
  return `${text.slice(0, maxLen - 1)}…`;
}

function buildDagLayout(branches: readonly UniverseBranch[]): PositionedBranch[] {
  const byId = new Map<string, UniverseBranch>();
  for (const b of branches) {
    byId.set(b.id, b);
  }

  const childrenMap = new Map<string, UniverseBranch[]>();
  const roots: UniverseBranch[] = [];

  for (const b of branches) {
    if (!b.parentBranchId || !byId.has(b.parentBranchId)) {
      roots.push(b);
    } else {
      const list = childrenMap.get(b.parentBranchId) ?? [];
      list.push(b);
      childrenMap.set(b.parentBranchId, list);
    }
  }

  const sortBranches = (list: UniverseBranch[]): void => {
    list.sort(
      (a, b) =>
        a.forkTick - b.forkTick ||
        a.createdAtTick - b.createdAtTick ||
        a.id.localeCompare(b.id)
    );
  };

  sortBranches(roots);
  for (const list of childrenMap.values()) {
    sortBranches(list);
  }

  const result: PositionedBranch[] = [];
  const visited = new Set<string>();

  const dfs = (b: UniverseBranch, depth: number): void => {
    if (visited.has(b.id)) {
      return;
    }
    visited.add(b.id);

    const headSnap =
      b.snapshotsByTick[b.headTick] ??
      (b.recordedTicks.length > 0
        ? b.snapshotsByTick[b.recordedTicks[b.recordedTicks.length - 1]]
        : undefined);

    const violationTicksSet = new Set<number>();
    if (headSnap) {
      for (const v of headSnap.violations) {
        violationTicksSet.add(v.tick);
      }
    }

    result.push({
      branch: b,
      laneIndex: result.length,
      depth,
      violationCount: headSnap?.violations.length ?? (b.hasViolations ? 1 : 0),
      violationTicks: Array.from(violationTicksSet).sort((a, c) => a - c),
    });

    const kids = childrenMap.get(b.id) ?? [];
    for (const child of kids) {
      dfs(child, depth + 1);
    }
  };

  for (const root of roots) {
    dfs(root, 0);
  }
  // Safety pass in case of cyclic parent pointers
  for (const b of branches) {
    if (!visited.has(b.id)) {
      dfs(b, 0);
    }
  }

  return result;
}

export function MultiverseDagCanvas({
  branches,
  activeBranchId,
  currentTick,
  onSelectBranch,
}: MultiverseDagCanvasProps): React.ReactElement {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);

  const [hoveredBranchId, setHoveredBranchId] = useState<string | null>(null);
  const [scrollY, setScrollY] = useState<number>(0);

  const positioned = useMemo(() => buildDagLayout(branches), [branches]);

  const positionedRef = useRef<PositionedBranch[]>(positioned);
  const activeBranchIdRef = useRef<string>(activeBranchId);
  const currentTickRef = useRef<number>(currentTick);
  const hoveredBranchIdRef = useRef<string | null>(hoveredBranchId);
  const scrollYRef = useRef<number>(scrollY);

  positionedRef.current = positioned;
  activeBranchIdRef.current = activeBranchId;
  currentTickRef.current = currentTick;
  hoveredBranchIdRef.current = hoveredBranchId;
  scrollYRef.current = scrollY;

  const sizeRef = useRef<{ width: number; height: number }>({ width: 520, height: 260 });
  const maxScrollRef = useRef<number>(0);
  const hitRegionsRef = useRef<BranchHitRegion[]>([]);

  const hoveredPositioned = useMemo(
    () => positioned.find((p) => p.branch.id === hoveredBranchId) ?? null,
    [positioned, hoveredBranchId]
  );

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
    const observer = new ResizeObserver(updateSize);
    observer.observe(container);
    return () => observer.disconnect();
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
      const nodes = positionedRef.current;
      const activeId = activeBranchIdRef.current;
      const curTick = currentTickRef.current;
      const hoverId = hoveredBranchIdRef.current;

      // Background cosmic obsidian gradient
      ctx.fillStyle = COLORS.obsidian;
      ctx.fillRect(0, 0, width, height);

      const bgGlow = ctx.createRadialGradient(
        width * 0.35,
        height * 0.45,
        10,
        width * 0.35,
        height * 0.45,
        Math.max(width, height) * 0.7
      );
      bgGlow.addColorStop(0, 'rgba(34, 211, 238, 0.05)');
      bgGlow.addColorStop(0.55, 'rgba(52, 211, 153, 0.025)');
      bgGlow.addColorStop(1, 'rgba(3, 7, 18, 0)');
      ctx.fillStyle = bgGlow;
      ctx.fillRect(0, 0, width, height);

      if (nodes.length === 0) {
        ctx.font = `600 11px ${MONO_FONT}`;
        ctx.fillStyle = COLORS.slate500;
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText('No multiverse branches initialized', width / 2, height / 2);
        rafId = window.requestAnimationFrame(renderFrame);
        return;
      }

      const leftPad = 28;
      const rightLabelReserve = clamp(width * 0.36, 150, 215);
      const timelineWidth = Math.max(90, width - leftPad - rightLabelReserve);
      const topPad = 40;
      const bottomPad = 18;
      const laneSpacing =
        nodes.length <= 3
          ? Math.min(72, Math.max(46, (height - topPad - bottomPad) / nodes.length))
          : Math.max(44, Math.min(62, (height - topPad - bottomPad) / nodes.length));

      const totalContentH = topPad + nodes.length * laneSpacing + bottomPad;
      const maxScroll = Math.max(0, totalContentH - height);
      maxScrollRef.current = maxScroll;
      const effectiveScrollY = clamp(scrollYRef.current, 0, maxScroll);

      const maxHeadTick = Math.max(
        10,
        curTick,
        ...nodes.map((n) => Math.max(n.branch.headTick, n.branch.forkTick))
      );

      const tickToX = (tick: number): number =>
        leftPad + (clamp(tick, 0, maxHeadTick) / maxHeadTick) * timelineWidth;

      const laneCenterY = (laneIdx: number): number =>
        topPad + (laneIdx + 0.5) * laneSpacing - effectiveScrollY;

      // Subtle vertical time guides
      ctx.save();
      const gridIntervals = 4;
      ctx.font = `600 9px ${MONO_FONT}`;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      for (let g = 0; g <= gridIntervals; g++) {
        const gt = Math.round((maxHeadTick * g) / gridIntervals);
        const gx = tickToX(gt);
        ctx.strokeStyle = 'rgba(34, 211, 238, 0.06)';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(gx, 20);
        ctx.lineTo(gx, height - 8);
        ctx.stroke();

        ctx.fillStyle = COLORS.slate500;
        ctx.fillText(`T${gt}`, gx, 11);
      }
      ctx.restore();

      const laneById = new Map<string, PositionedBranch>();
      for (const item of nodes) {
        laneById.set(item.branch.id, item);
      }

      // 1. Draw parent -> child fork Bezier curves
      ctx.save();
      for (const item of nodes) {
        const b = item.branch;
        if (!b.parentBranchId) {
          continue;
        }
        const parentItem = laneById.get(b.parentBranchId);
        if (!parentItem) {
          continue;
        }

        const px = tickToX(b.forkTick);
        const py = laneCenterY(parentItem.laneIndex);
        const cy = laneCenterY(item.laneIndex);
        const headX = tickToX(b.headTick);
        const landingX = Math.min(headX, px + Math.min(24, timelineWidth * 0.08));

        const forkColor = b.hasViolations ? COLORS.rose : COLORS.cyan;
        const isActiveOrHover =
          b.id === activeId || b.id === hoverId || parentItem.branch.id === activeId;

        // Soft outer glow
        ctx.beginPath();
        ctx.moveTo(px, py);
        ctx.bezierCurveTo(
          px,
          (py + cy) / 2,
          landingX - 10,
          cy,
          landingX,
          cy
        );
        ctx.strokeStyle = b.hasViolations
          ? 'rgba(244, 63, 94, 0.25)'
          : 'rgba(34, 211, 238, 0.22)';
        ctx.lineWidth = isActiveOrHover ? 5.5 : 3.5;
        ctx.stroke();

        // Crisp inner curve
        ctx.beginPath();
        ctx.moveTo(px, py);
        ctx.bezierCurveTo(
          px,
          (py + cy) / 2,
          landingX - 10,
          cy,
          landingX,
          cy
        );
        ctx.strokeStyle = forkColor;
        ctx.lineWidth = isActiveOrHover ? 2 : 1.4;
        ctx.stroke();

        // Fork prism diamond on parent lane
        const r = 4.2;
        ctx.beginPath();
        ctx.moveTo(px, py - r);
        ctx.lineTo(px + r, py);
        ctx.lineTo(px, py + r);
        ctx.lineTo(px - r, py);
        ctx.closePath();
        ctx.fillStyle = COLORS.obsidian;
        ctx.fill();
        ctx.strokeStyle = forkColor;
        ctx.lineWidth = 1.5;
        ctx.stroke();
      }
      ctx.restore();

      // 2. Draw timeline lanes, terminal nodes, orbital rings, and telemetry labels
      const nextHits: BranchHitRegion[] = [];

      for (const item of nodes) {
        const b = item.branch;
        const y = laneCenterY(item.laneIndex);
        if (y < -30 || y > height + 30) {
          continue;
        }

        const isActive = b.id === activeId;
        const isHovered = b.id === hoverId;
        const violated = b.hasViolations;

        const startX = tickToX(b.forkTick);
        const headX = tickToX(b.headTick);
        const landingX =
          b.parentBranchId && laneById.has(b.parentBranchId)
            ? Math.min(headX, startX + Math.min(24, timelineWidth * 0.08))
            : startX;

        const primaryColor = violated
          ? COLORS.rose
          : isActive
            ? COLORS.cyan
            : COLORS.emerald;
        const secondaryGlow = violated
          ? 'rgba(244, 63, 94, 0.28)'
          : isActive
            ? 'rgba(34, 211, 238, 0.28)'
            : 'rgba(52, 211, 153, 0.2)';

        ctx.save();

        // Subtle interactive lane highlight backdrop
        if (isActive || isHovered) {
          ctx.fillStyle = isActive
            ? violated
              ? 'rgba(244, 63, 94, 0.07)'
              : 'rgba(34, 211, 238, 0.065)'
            : 'rgba(148, 163, 184, 0.045)';
          ctx.beginPath();
          ctx.roundRect(
            Math.max(8, startX - 12),
            y - laneSpacing * 0.42,
            width - Math.max(8, startX - 12) - 8,
            laneSpacing * 0.84,
            8
          );
          ctx.fill();
        }

        // Timeline beam glow + core
        const beamStart = landingX;
        const beamEnd = Math.max(beamStart + 2, headX);

        ctx.beginPath();
        ctx.moveTo(beamStart, y);
        ctx.lineTo(beamEnd, y);
        ctx.strokeStyle = secondaryGlow;
        ctx.lineWidth = isActive ? 7 : 4.5;
        ctx.lineCap = 'round';
        ctx.stroke();

        ctx.beginPath();
        ctx.moveTo(beamStart, y);
        ctx.lineTo(beamEnd, y);
        ctx.strokeStyle = primaryColor;
        ctx.lineWidth = isActive ? 2.6 : 1.8;
        ctx.stroke();

        // Origin node at tick 0 for root branch
        if (!b.parentBranchId) {
          ctx.beginPath();
          ctx.arc(startX, y, 4.5, 0, Math.PI * 2);
          ctx.fillStyle = COLORS.abyssal900;
          ctx.fill();
          ctx.strokeStyle = COLORS.cyan;
          ctx.lineWidth = 1.6;
          ctx.stroke();
        }

        // Violation pips along the branch beam
        for (const vTick of item.violationTicks) {
          const vx = tickToX(vTick);
          const pipPulse = 0.55 + 0.45 * Math.sin(tSec * 6 + vTick);
          ctx.beginPath();
          ctx.arc(vx, y, 4 + pipPulse * 2, 0, Math.PI * 2);
          ctx.fillStyle = `rgba(244, 63, 94, ${0.35 + 0.4 * pipPulse})`;
          ctx.fill();

          ctx.beginPath();
          ctx.arc(vx, y, 2.5, 0, Math.PI * 2);
          ctx.fillStyle = COLORS.rose;
          ctx.fill();
        }

        // Active currentTick cursor on the active branch
        if (isActive) {
          const curX = tickToX(clamp(curTick, b.forkTick, Math.max(b.forkTick, b.headTick)));
          ctx.beginPath();
          ctx.moveTo(curX, y - 9);
          ctx.lineTo(curX, y + 9);
          ctx.strokeStyle = '#ffffff';
          ctx.shadowColor = COLORS.cyan;
          ctx.shadowBlur = 8;
          ctx.lineWidth = 2;
          ctx.stroke();
          ctx.shadowBlur = 0;
        }

        // Terminal node animations (pulsing rose for violations, orbital ring for active)
        if (violated) {
          const pulse = (tSec * 1.6) % 1;
          ctx.beginPath();
          ctx.arc(headX, y, 9 + pulse * 11, 0, Math.PI * 2);
          ctx.strokeStyle = `rgba(244, 63, 94, ${(1 - pulse) * 0.72})`;
          ctx.lineWidth = 1.6;
          ctx.stroke();
        }

        if (isActive) {
          ctx.save();
          ctx.translate(headX, y);
          ctx.rotate(tSec * 1.15);
          ctx.setLineDash([5, 4]);
          ctx.beginPath();
          ctx.arc(0, 0, 12.5, 0, Math.PI * 2);
          ctx.strokeStyle = violated ? COLORS.rose : COLORS.cyan;
          ctx.lineWidth = 1.8;
          ctx.stroke();

          ctx.rotate(-tSec * 2.1);
          ctx.setLineDash([2, 6]);
          ctx.beginPath();
          ctx.arc(0, 0, 16, 0, Math.PI * 2);
          ctx.strokeStyle = violated
            ? 'rgba(244, 63, 94, 0.5)'
            : 'rgba(52, 211, 153, 0.55)';
          ctx.lineWidth = 1.2;
          ctx.stroke();
          ctx.restore();
        }

        // Terminal head orb
        const orbR = isActive || isHovered ? 7.5 : 6;
        ctx.beginPath();
        ctx.arc(headX, y, orbR, 0, Math.PI * 2);
        ctx.fillStyle = COLORS.abyssal900;
        ctx.fill();
        ctx.lineWidth = 2.2;
        ctx.strokeStyle = primaryColor;
        ctx.shadowColor = primaryColor;
        ctx.shadowBlur = isActive || violated ? 12 : 6;
        ctx.stroke();
        ctx.shadowBlur = 0;

        ctx.beginPath();
        ctx.arc(headX, y, 2.7, 0, Math.PI * 2);
        ctx.fillStyle = violated ? COLORS.rose : COLORS.emerald;
        ctx.fill();

        // Terminal labels (Branch Name + forkTick / headTick / 8-char Merkle hash)
        const labelX = headX + (isActive ? 21 : 14);
        const maxChars = Math.max(12, Math.floor((width - labelX - 16) / 6.2));
        const displayName = truncateLabel(b.name, maxChars);

        ctx.textAlign = 'left';
        ctx.textBaseline = 'middle';
        ctx.font = `700 10.5px ${MONO_FONT}`;
        ctx.fillStyle = isActive ? COLORS.slate100 : COLORS.slate300;
        ctx.fillText(displayName, labelX, y - 6.5);

        const nameW = ctx.measureText(displayName).width;
        if (violated) {
          const badgeText = `! ${item.violationCount} ERR`;
          ctx.font = `700 8px ${MONO_FONT}`;
          const badgeW = ctx.measureText(badgeText).width + 10;
          const badgeX = labelX + nameW + 6;
          if (badgeX + badgeW < width - 4) {
            ctx.beginPath();
            ctx.roundRect(badgeX, y - 12.5, badgeW, 12, 3);
            ctx.fillStyle = 'rgba(244, 63, 94, 0.22)';
            ctx.fill();
            ctx.strokeStyle = 'rgba(244, 63, 94, 0.7)';
            ctx.lineWidth = 1;
            ctx.stroke();
            ctx.fillStyle = COLORS.rose;
            ctx.fillText(badgeText, badgeX + 5, y - 6.2);
          }
        } else if (isActive) {
          const badgeText = 'ACTIVE';
          ctx.font = `700 8px ${MONO_FONT}`;
          const badgeW = ctx.measureText(badgeText).width + 10;
          const badgeX = labelX + nameW + 6;
          if (badgeX + badgeW < width - 4) {
            ctx.beginPath();
            ctx.roundRect(badgeX, y - 12.5, badgeW, 12, 3);
            ctx.fillStyle = 'rgba(34, 211, 238, 0.16)';
            ctx.fill();
            ctx.strokeStyle = 'rgba(34, 211, 238, 0.55)';
            ctx.lineWidth = 1;
            ctx.stroke();
            ctx.fillStyle = COLORS.cyan;
            ctx.fillText(badgeText, badgeX + 5, y - 6.2);
          }
        }

        const shortHash = b.headMerkleRoot ? b.headMerkleRoot.slice(0, 8) : '00000000';
        const metaText = `F:${b.forkTick} H:${b.headTick} · #${shortHash}`;
        ctx.font = `600 9px ${MONO_FONT}`;
        ctx.fillStyle = violated ? 'rgba(244, 63, 94, 0.9)' : COLORS.slate400;
        ctx.fillText(metaText, labelX, y + 7.5);

        ctx.restore();

        nextHits.push({
          branchId: b.id,
          x1: Math.max(4, startX - 14),
          y1: y - laneSpacing * 0.44,
          x2: width - 6,
          y2: y + laneSpacing * 0.44,
          terminalX: headX,
          terminalY: y,
        });
      }

      hitRegionsRef.current = nextHits;
      rafId = window.requestAnimationFrame(renderFrame);
    };

    rafId = window.requestAnimationFrame(renderFrame);
    return () => window.cancelAnimationFrame(rafId);
  }, []);

  const hitTestBranch = (clientX: number, clientY: number): string | null => {
    const canvas = canvasRef.current;
    if (!canvas) {
      return null;
    }
    const rect = canvas.getBoundingClientRect();
    const x = clientX - rect.left;
    const y = clientY - rect.top;

    for (const region of hitRegionsRef.current) {
      if (x >= region.x1 && x <= region.x2 && y >= region.y1 && y <= region.y2) {
        return region.branchId;
      }
    }
    return null;
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLCanvasElement>): void => {
    const hitId = hitTestBranch(e.clientX, e.clientY);
    setHoveredBranchId((prev) => (prev === hitId ? prev : hitId));
  };

  const handleClick = (e: React.MouseEvent<HTMLCanvasElement>): void => {
    const hitId = hitTestBranch(e.clientX, e.clientY);
    if (hitId) {
      onSelectBranch(hitId);
    }
  };

  const handleWheel = (e: React.WheelEvent<HTMLCanvasElement>): void => {
    const maxScroll = maxScrollRef.current;
    if (maxScroll > 0) {
      setScrollY((prev) => clamp(prev + e.deltaY * 0.5, 0, maxScroll));
    }
  };

  return (
    <div
      ref={containerRef}
      className="relative h-full min-h-[220px] w-full select-none overflow-hidden rounded-xl border border-slate-800/90 bg-[#030712]"
    >
      <canvas
        ref={canvasRef}
        onPointerMove={handlePointerMove}
        onPointerLeave={() => setHoveredBranchId(null)}
        onClick={handleClick}
        onWheel={handleWheel}
        className={`block h-full w-full ${
          hoveredBranchId ? 'cursor-pointer' : 'cursor-default'
        }`}
      />

      {/* Top-Right Multiverse Summary Pill */}
      <div className="pointer-events-none absolute right-2.5 top-2 z-10 flex items-center gap-2 rounded-md border border-slate-800/90 bg-[#090f1f]/90 px-2 py-1 font-mono text-[10px] text-slate-300 backdrop-blur-md">
        <span className="text-emerald-400">{branches.length} Realities</span>
        <span className="text-slate-600">|</span>
        <span className="text-cyan-300">Click branch to switch timeline</span>
      </div>

      {/* Hover Detail Card */}
      {hoveredPositioned && (
        <div className="pointer-events-none absolute bottom-2.5 right-2.5 z-20 w-64 rounded-lg border border-cyan-400/35 bg-[#030712]/95 p-2.5 font-mono text-[10px] text-slate-200 shadow-glow-cyan backdrop-blur-md">
          <div className="flex items-center justify-between border-b border-slate-800 pb-1">
            <span className="truncate font-bold text-cyan-300">
              {hoveredPositioned.branch.name}
            </span>
            <span
              className={`rounded px-1.5 py-0.5 text-[9px] font-bold ${
                hoveredPositioned.branch.hasViolations
                  ? 'bg-rose-500/20 text-rose-400'
                  : 'bg-emerald-500/20 text-emerald-400'
              }`}
            >
              {hoveredPositioned.branch.hasViolations ? 'VIOLATED' : 'HEALTHY'}
            </span>
          </div>
          {hoveredPositioned.branch.description && (
            <p className="mt-1 line-clamp-2 text-[9.5px] text-slate-400">
              {hoveredPositioned.branch.description}
            </p>
          )}
          <div className="mt-1.5 grid grid-cols-2 gap-1 text-[9.5px] text-slate-400">
            <span>Fork: <b className="text-slate-200">T:{hoveredPositioned.branch.forkTick}</b></span>
            <span>Head: <b className="text-slate-200">T:{hoveredPositioned.branch.headTick}</b></span>
            <span>Snapshots: <b className="text-cyan-300">{hoveredPositioned.branch.recordedTicks.length}</b></span>
            <span>Root: <b className="text-emerald-300">#{hoveredPositioned.branch.headMerkleRoot.slice(0, 8)}</b></span>
          </div>
        </div>
      )}
    </div>
  );
}

export default MultiverseDagCanvas;
