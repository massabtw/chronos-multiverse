import type { HLCState, VectorClockMap } from './types';

/**
 * Hybrid Logical Clock (Kulkarni et al., 2014).
 * Preserves strict monotonicity and causal happens-before ordering even under
 * large negative physical clock jumps (e.g. -5000ms skew) or drift.
 */
export class HybridLogicalClock {
  static create(nodeId: string, initialPhysicalMs: number = 0): HLCState {
    const physicalMs = Number.isFinite(initialPhysicalMs) ? initialPhysicalMs : 0;
    return {
      physicalMs,
      logical: 0,
      nodeId,
    };
  }

  static clone(hlc: HLCState): HLCState {
    return {
      physicalMs: hlc.physicalMs,
      logical: hlc.logical,
      nodeId: hlc.nodeId,
    };
  }

  /**
   * Advances local HLC for a local or send event.
   * Strictly monotonic: output is always strictly greater than `current` even if
   * `nodeLocalPhysicalMs` jumps backwards by -5000ms or more.
   */
  static tickLocal(current: HLCState, nodeLocalPhysicalMs: number): HLCState {
    const pt = Number.isFinite(nodeLocalPhysicalMs) ? nodeLocalPhysicalMs : current.physicalMs;
    const lPrev = current.physicalMs;
    const lNext = Math.max(lPrev, pt);
    const cNext = lNext === lPrev ? current.logical + 1 : 0;

    return {
      physicalMs: lNext,
      logical: cNext,
      nodeId: current.nodeId,
    };
  }

  /**
   * Advances local HLC upon receiving a message carrying `remote` HLC
   * using the standard Kulkarni et al. update rule.
   */
  static receive(current: HLCState, remote: HLCState, nodeLocalPhysicalMs: number): HLCState {
    const pt = Number.isFinite(nodeLocalPhysicalMs) ? nodeLocalPhysicalMs : current.physicalMs;
    const lPrev = current.physicalMs;
    const lRemote = remote.physicalMs;
    const lNext = Math.max(lPrev, lRemote, pt);

    let cNext: number;
    if (lNext === lPrev && lNext === lRemote) {
      cNext = Math.max(current.logical, remote.logical) + 1;
    } else if (lNext === lPrev) {
      cNext = current.logical + 1;
    } else if (lNext === lRemote) {
      cNext = remote.logical + 1;
    } else {
      cNext = 0;
    }

    return {
      physicalMs: lNext,
      logical: cNext,
      nodeId: current.nodeId,
    };
  }

  /**
   * Total deterministic order over HLC timestamps: (physicalMs, logical, nodeId).
   */
  static compare(a: HLCState, b: HLCState): -1 | 0 | 1 {
    if (a.physicalMs < b.physicalMs) return -1;
    if (a.physicalMs > b.physicalMs) return 1;
    if (a.logical < b.logical) return -1;
    if (a.logical > b.logical) return 1;
    if (a.nodeId < b.nodeId) return -1;
    if (a.nodeId > b.nodeId) return 1;
    return 0;
  }

  static format(hlc: HLCState): string {
    return `${hlc.physicalMs}:${hlc.logical}@${hlc.nodeId}`;
  }
}

/**
 * Pure functional Vector Clock utilities for causal partial-order tracking.
 */
export class VectorClock {
  static create(nodeIds: readonly string[] = []): VectorClockMap {
    const vc: VectorClockMap = {};
    for (const nodeId of nodeIds) {
      vc[nodeId] = 0;
    }
    return vc;
  }

  static clone(vc: VectorClockMap): VectorClockMap {
    return { ...vc };
  }

  static increment(vc: VectorClockMap, nodeId: string): VectorClockMap {
    return {
      ...vc,
      [nodeId]: (vc[nodeId] ?? 0) + 1,
    };
  }

  static merge(a: VectorClockMap, b: VectorClockMap): VectorClockMap {
    const merged: VectorClockMap = {};
    const keys = new Set<string>([...Object.keys(a), ...Object.keys(b)]);
    for (const key of keys) {
      merged[key] = Math.max(a[key] ?? 0, b[key] ?? 0);
    }
    return merged;
  }

  static receiveAndIncrement(
    local: VectorClockMap,
    remote: VectorClockMap,
    localNodeId: string
  ): VectorClockMap {
    const merged = VectorClock.merge(local, remote);
    merged[localNodeId] = (merged[localNodeId] ?? 0) + 1;
    return merged;
  }

  /**
   * Returns true iff `a` strictly causally precedes `b` (a -> b):
   * for all k: a[k] <= b[k], and exists k: a[k] < b[k].
   */
  static happensBefore(a: VectorClockMap, b: VectorClockMap): boolean {
    let strictlyLessInAtLeastOne = false;
    const keys = new Set<string>([...Object.keys(a), ...Object.keys(b)]);
    for (const key of keys) {
      const av = a[key] ?? 0;
      const bv = b[key] ?? 0;
      if (av > bv) {
        return false;
      }
      if (av < bv) {
        strictlyLessInAtLeastOne = true;
      }
    }
    return strictlyLessInAtLeastOne;
  }

  static equals(a: VectorClockMap, b: VectorClockMap): boolean {
    const keys = new Set<string>([...Object.keys(a), ...Object.keys(b)]);
    for (const key of keys) {
      if ((a[key] ?? 0) !== (b[key] ?? 0)) {
        return false;
      }
    }
    return true;
  }

  static areConcurrent(a: VectorClockMap, b: VectorClockMap): boolean {
    return (
      !VectorClock.equals(a, b) &&
      !VectorClock.happensBefore(a, b) &&
      !VectorClock.happensBefore(b, a)
    );
  }

  static serialize(vc: VectorClockMap): string {
    const sorted: VectorClockMap = {};
    const keys = Object.keys(vc).sort((x, y) => (x < y ? -1 : x > y ? 1 : 0));
    for (const key of keys) {
      sorted[key] = vc[key] ?? 0;
    }
    return JSON.stringify(sorted);
  }
}
