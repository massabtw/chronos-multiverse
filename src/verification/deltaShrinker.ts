/**
 * Chronos Multiverse — Zeller's `ddmin` Counterexample Delta Shrinker
 *
 * Minimizes adversarial fault schedules into 1-minimal causal counterexamples
 * by running clean headless `MultiverseEngine` evaluations (`snapshotInterval: 50`),
 * trimming simulation horizon to `firstViolationTick + 1`, and mathematically
 * verifying which `ProtocolFlags` defense eliminates the reproduced invariant failure.
 */

import type {
  CounterexampleShrinkResult,
  FaultScheduleItem,
  InvariantId,
  InvariantViolation,
  ProtocolFlags,
} from '../core/types';
import { MultiverseEngine, deepClone } from '../multiverse/multiverseManager';

export interface ShrinkCounterexampleOptions {
  seed: string;
  maxTicks: number;
  protocolFlags: ProtocolFlags;
  faultSchedule: FaultScheduleItem[];
  targetInvariantId?: InvariantId;
}

interface HeadlessEvalResult {
  violated: boolean;
  violation: InvariantViolation | null;
}

function nowMs(): number {
  if (typeof performance !== 'undefined' && typeof performance.now === 'function') {
    return performance.now();
  }
  return Date.now();
}

function cloneScheduleClean(schedule: readonly FaultScheduleItem[]): FaultScheduleItem[] {
  return schedule.map((item) => ({
    id: item.id,
    triggerTick: item.triggerTick,
    applied: false,
    description: item.description,
    action: deepClone(item.action),
  }));
}

function sortScheduleByTick(schedule: readonly FaultScheduleItem[]): FaultScheduleItem[] {
  return schedule
    .map((item, idx) => ({ item, idx }))
    .sort((a, b) => a.item.triggerTick - b.item.triggerTick || a.idx - b.idx)
    .map((entry) => entry.item);
}

function evaluateScheduleHeadless(
  seed: string,
  maxTicks: number,
  protocolFlags: ProtocolFlags,
  schedule: readonly FaultScheduleItem[],
  targetInvariantId?: InvariantId
): HeadlessEvalResult {
  const engine = new MultiverseEngine({
    seed,
    protocolFlags,
    faultSchedule: cloneScheduleClean(schedule),
    snapshotInterval: 50,
    skipIntermediateMerkle: true,
  });

  const findMatchingViolation = (violations: readonly InvariantViolation[]): InvariantViolation | null => {
    if (violations.length === 0) return null;
    if (targetInvariantId === undefined) {
      return violations[0] ?? null;
    }
    return violations.find((v) => v.invariantId === targetInvariantId) ?? null;
  };

  const initialMatch = findMatchingViolation(engine.getCurrentSnapshot().violations);
  if (initialMatch !== null) {
    return { violated: true, violation: initialMatch };
  }

  const limit = Math.max(0, Math.floor(maxTicks));
  for (let t = 0; t < limit; t++) {
    const snap = engine.stepTick(1);
    const match = findMatchingViolation(snap.violations);
    if (match !== null) {
      return { violated: true, violation: match };
    }
  }

  return { violated: false, violation: null };
}

function partitionSchedule(
  items: readonly FaultScheduleItem[],
  n: number
): FaultScheduleItem[][] {
  const len = items.length;
  const numChunks = Math.max(1, Math.min(n, len));
  const baseSize = Math.floor(len / numChunks);
  const remainder = len % numChunks;

  const chunks: FaultScheduleItem[][] = [];
  let cursor = 0;
  for (let i = 0; i < numChunks; i++) {
    const chunkSize = baseSize + (i < remainder ? 1 : 0);
    chunks.push(items.slice(cursor, cursor + chunkSize));
    cursor += chunkSize;
  }
  return chunks;
}

function candidateFlagFixesForInvariant(
  invariantId: InvariantId
): Array<{ flag: keyof ProtocolFlags; safeValue: boolean }> {
  switch (invariantId) {
    case 'INV_FENCING_ISOLATION':
      return [{ flag: 'disableFencingTokens', safeValue: false }];
    case 'INV_LINEARIZABILITY':
      return [
        { flag: 'allowStaleRead', safeValue: false },
        { flag: 'allowOutOfOrderApply', safeValue: false },
      ];
    case 'INV_ELECTION_SAFETY':
      return [{ flag: 'allowSplitBrainVoting', safeValue: false }];
    case 'INV_LOG_MATCHING':
      return [
        { flag: 'allowOutOfOrderApply', safeValue: false },
        { flag: 'allowSplitBrainVoting', safeValue: false },
      ];
    case 'INV_DEADLOCK_FREEDOM':
      return [{ flag: 'enableDeadlockDetector', safeValue: true }];
    case 'INV_MONETARY_CONSERVATION':
      return [
        { flag: 'disableFencingTokens', safeValue: false },
        { flag: 'allowNonAtomicTransfer', safeValue: false },
        { flag: 'disableWalRecovery', safeValue: false },
        { flag: 'enableIdempotencyKeys', safeValue: true },
        { flag: 'disable2PCDurableLog', safeValue: false },
      ];
  }
}

function determineRecommendedFixFlag(
  seed: string,
  maxTicks: number,
  protocolFlags: ProtocolFlags,
  minimalSchedule: readonly FaultScheduleItem[],
  targetInvariantId: InvariantId
): { flag: keyof ProtocolFlags | null; verifiedByReplay: boolean } {
  const candidates = candidateFlagFixesForInvariant(targetInvariantId);

  for (const cand of candidates) {
    if (protocolFlags[cand.flag] === cand.safeValue) {
      continue;
    }
    const patchedFlags: ProtocolFlags = {
      ...protocolFlags,
      [cand.flag]: cand.safeValue,
    };
    const recheck = evaluateScheduleHeadless(
      seed,
      maxTicks,
      patchedFlags,
      minimalSchedule,
      targetInvariantId
    );
    if (!recheck.violated) {
      return { flag: cand.flag, verifiedByReplay: true };
    }
  }

  for (const cand of candidates) {
    if (protocolFlags[cand.flag] !== cand.safeValue) {
      return { flag: cand.flag, verifiedByReplay: false };
    }
  }

  return { flag: candidates[0]?.flag ?? null, verifiedByReplay: false };
}

function buildRootCauseExplanation(params: {
  targetInvariantId: InvariantId;
  violation: InvariantViolation;
  originalCount: number;
  minimalSchedule: readonly FaultScheduleItem[];
  recommendedFixFlag: keyof ProtocolFlags | null;
  verifiedByReplay: boolean;
}): string {
  const {
    targetInvariantId,
    violation,
    originalCount,
    minimalSchedule,
    recommendedFixFlag,
    verifiedByReplay,
  } = params;

  const stepSummary =
    minimalSchedule.length === 0
      ? '0 faults (triggered solely by unsafe protocol flags)'
      : minimalSchedule
          .map((f) => `T:${f.triggerTick} ${f.action.type}`)
          .join(' -> ');

  const safeValue = recommendedFixFlag !== null ? recommendedFixFlag.startsWith('enable') : false;
  const fixClause =
    recommendedFixFlag !== null
      ? verifiedByReplay
        ? ` Verified fix: set ${recommendedFixFlag}=${String(safeValue)} to eliminate ${targetInvariantId}.`
        : ` Recommended defense: toggle ${recommendedFixFlag}=${String(safeValue)}.`
      : '';

  return (
    `Zeller's ddmin isolated a ${minimalSchedule.length}-step minimal causal trace ` +
    `(from ${originalCount} faults) triggering ${targetInvariantId} at tick ${violation.tick}: ` +
    `${violation.summary} Causal sequence: [${stepSummary}].${fixClause}`
  );
}

/**
 * Applies Zeller's `ddmin` Delta Debugging algorithm to minimize a failing fault schedule
 * into a 1-minimal causal counterexample.
 */
export function shrinkCounterexample(
  options: ShrinkCounterexampleOptions
): CounterexampleShrinkResult {
  const startMs = nowMs();
  const originalSchedule = sortScheduleByTick(cloneScheduleClean(options.faultSchedule));
  const originalFaultCount = originalSchedule.length;
  const originalTicks = Math.max(0, Math.floor(options.maxTicks));

  let iterations = 1;
  const fullRun = evaluateScheduleHeadless(
    options.seed,
    originalTicks,
    options.protocolFlags,
    originalSchedule,
    options.targetInvariantId
  );

  if (!fullRun.violated || !fullRun.violation) {
    const fallbackInvariant: InvariantId = options.targetInvariantId ?? 'INV_FENCING_ISOLATION';
    return {
      originalSeed: options.seed,
      targetInvariantId: fallbackInvariant,
      originalFaultCount,
      shrunkFaultCount: originalFaultCount,
      originalTicks,
      shrunkTicks: originalTicks,
      reductionPercent: 0,
      rootCauseExplanation: `No violation of ${fallbackInvariant} reproduced over ${originalTicks} ticks with the supplied schedule.`,
      recommendedFixFlag: null,
      originalSchedule,
      minimalSchedule: originalSchedule,
      removedFaultIds: [],
      iterations,
      durationMs: Math.max(0, nowMs() - startMs),
      reproduced: false,
      violation: null,
    };
  }

  const targetInvariantId = options.targetInvariantId ?? fullRun.violation.invariantId;
  let bestViolation: InvariantViolation = fullRun.violation;
  let current: FaultScheduleItem[] = [...originalSchedule];

  const memo = new Map<string, HeadlessEvalResult>();
  memo.set(
    current.map((f) => f.id).join('\u0000'),
    fullRun
  );

  const testSubset = (subset: readonly FaultScheduleItem[]): boolean => {
    const key = subset.map((f) => f.id).join('\u0000');
    const cached = memo.get(key);
    if (cached !== undefined) {
      if (cached.violated && cached.violation) {
        bestViolation = cached.violation;
        return true;
      }
      return false;
    }

    iterations += 1;
    const res = evaluateScheduleHeadless(
      options.seed,
      originalTicks,
      options.protocolFlags,
      subset,
      targetInvariantId
    );
    memo.set(key, res);
    if (res.violated && res.violation) {
      bestViolation = res.violation;
      return true;
    }
    return false;
  };

  // First check whether the empty fault schedule already reproduces the bug.
  if (current.length > 0 && testSubset([])) {
    current = [];
  } else if (current.length >= 2) {
    let n = 2;
    while (current.length >= 2) {
      const subsets = partitionSchedule(current, n);
      let reduced = false;

      // 1. Test each subset of size ~|current|/n ("increase to subset").
      for (let i = 0; i < subsets.length; i++) {
        const subset = subsets[i]!;
        if (subset.length > 0 && subset.length < current.length && testSubset(subset)) {
          current = subset;
          n = 2;
          reduced = true;
          break;
        }
      }

      if (reduced) {
        continue;
      }

      // 2. Test each complement ("increase to complement") when n > 2 (for n === 2 complements equal subsets).
      if (n > 2) {
        for (let i = 0; i < subsets.length; i++) {
          const dropSet = new Set<string>(subsets[i]!.map((f) => f.id));
          const complement = current.filter((f) => !dropSet.has(f.id));
          if (complement.length > 0 && complement.length < current.length && testSubset(complement)) {
            current = complement;
            n = Math.max(2, n - 1);
            reduced = true;
            break;
          }
        }
      }

      if (reduced) {
        continue;
      }

      if (n >= current.length) {
        break;
      }
      n = Math.min(current.length, n * 2);
    }
  }

  const minimalSchedule = sortScheduleByTick(cloneScheduleClean(current));
  const minimalIds = new Set<string>(minimalSchedule.map((f) => f.id));
  const removedFaultIds = originalSchedule
    .filter((f) => !minimalIds.has(f.id))
    .map((f) => f.id);

  const shrunkFaultCount = minimalSchedule.length;
  const shrunkTicks = Math.min(originalTicks, bestViolation.tick + 1);
  const reductionPercent =
    originalFaultCount > 0
      ? Number((((originalFaultCount - shrunkFaultCount) / originalFaultCount) * 100).toFixed(1))
      : 0;

  const { flag: recommendedFixFlag, verifiedByReplay } = determineRecommendedFixFlag(
    options.seed,
    originalTicks,
    options.protocolFlags,
    minimalSchedule,
    targetInvariantId
  );

  const rootCauseExplanation = buildRootCauseExplanation({
    targetInvariantId,
    violation: bestViolation,
    originalCount: originalFaultCount,
    minimalSchedule,
    recommendedFixFlag,
    verifiedByReplay,
  });

  return {
    originalSeed: options.seed,
    targetInvariantId,
    originalFaultCount,
    shrunkFaultCount,
    originalTicks,
    shrunkTicks,
    reductionPercent,
    rootCauseExplanation,
    recommendedFixFlag,
    originalSchedule,
    minimalSchedule,
    removedFaultIds,
    iterations,
    durationMs: Math.max(0, nowMs() - startMs),
    reproduced: true,
    violation: bestViolation,
  };
}
