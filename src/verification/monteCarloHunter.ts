/**
 * Chronos Multiverse — Adversarial Monte Carlo Chaos Bug Hunter
 *
 * Uses `DeterministicPRNG` to synthesize adversarial distributed-systems chaos schedules
 * (partitions, asymmetric splits, link drop/dup/reorder, crashes/recoveries, GC pauses,
 * NTP clock skews, opposing 2PC transfers, Raft reads/writes, and CRDT mutations) and
 * sweeps seed batches headlessly via `MultiverseEngine` (`snapshotInterval: 10`).
 */

import { DEFAULT_NODE_IDS } from '../core/desKernel';
import { DeterministicPRNG } from '../core/prng';
import type {
  CounterexampleShrinkResult,
  FaultAction,
  FaultScheduleItem,
  IMonteCarloHunter,
  InvariantId,
  MonteCarloHuntReport,
  MonteCarloSeedResult,
  ProtocolFlags,
} from '../core/types';
import { MultiverseEngine } from '../multiverse/multiverseManager';
import { shrinkCounterexample } from './deltaShrinker';
import { ALL_INVARIANT_IDS } from './tlaVerifier';

export const DEFAULT_CHAOS_FAULT_DENSITY = 0.55;

const ACCOUNTS: readonly string[] = [
  'acct-alpha-1',
  'acct-alpha-2',
  'acct-beta-1',
  'acct-beta-2',
  'acct-gamma-1',
  'acct-gamma-2',
];

const CRDT_VALUES: readonly string[] = [
  'aml-watch',
  'sanction-screen',
  'velocity-alert',
  'high-risk-corridor',
  'manual-review',
];

const RAFT_KEYS: readonly string[] = ['epoch', 'ledger-watermark', 'config-rev'];

function nowMs(): number {
  if (typeof performance !== 'undefined' && typeof performance.now === 'function') {
    return performance.now();
  }
  return Date.now();
}

function clampDensity(density: number | undefined): number {
  if (density === undefined || !Number.isFinite(density)) {
    return DEFAULT_CHAOS_FAULT_DENSITY;
  }
  return Math.max(0.1, Math.min(1.0, density));
}

function makeChaosItem(
  seed: string,
  seq: number,
  triggerTick: number,
  description: string,
  action: FaultAction
): FaultScheduleItem {
  return {
    id: `chaos-${seed}-${seq}`,
    triggerTick,
    applied: false,
    description,
    action,
  };
}

/**
 * Deterministically generates a batch of distinct seed strings derived from `baseSeed`.
 */
export function generateSeedBatch(baseSeed: string, count: number): string[] {
  const safeCount = Math.max(0, Math.floor(count));
  const prng = new DeterministicPRNG(`batch:${baseSeed}`);
  const seeds: string[] = [];
  const seen = new Set<string>();

  for (let i = 0; i < safeCount; i++) {
    let candidate = `${baseSeed}-${String(i + 1).padStart(2, '0')}-${prng.nextU64().toString(16).slice(0, 6)}`;
    while (seen.has(candidate)) {
      candidate = `${baseSeed}-${String(i + 1).padStart(2, '0')}-${prng.nextU64().toString(16).slice(0, 6)}`;
    }
    seen.add(candidate);
    seeds.push(candidate);
  }
  return seeds;
}

/**
 * Generates a deterministic, rich adversarial chaos fault schedule for `seed` across `maxTicks`.
 */
export function generateChaosSchedule(
  seed: string,
  maxTicks: number,
  faultDensity: number = DEFAULT_CHAOS_FAULT_DENSITY
): FaultScheduleItem[] {
  const ticks = Math.max(30, Math.floor(maxTicks));
  const density = clampDensity(faultDensity);
  const prng = new DeterministicPRNG(`chaos:${seed}`);
  const nodes = [...DEFAULT_NODE_IDS];
  const items: FaultScheduleItem[] = [];
  let seq = 1;

  const pushItem = (triggerTick: number, description: string, action: FaultAction): void => {
    const safeTick = Math.max(2, Math.min(ticks - 2, Math.floor(triggerTick)));
    items.push(makeChaosItem(seed, seq++, safeTick, description, action));
  };

  // Baseline consensus write & read after initial Raft leader stabilizes (~tick 18-24).
  const initialKey = prng.pick(RAFT_KEYS);
  pushItem(22, `Chaos baseline Raft write ${initialKey}=v1`, {
    type: 'CLIENT_RAFT_WRITE',
    key: initialKey,
    value: `v1-${seed.slice(0, 8)}`,
    clientId: 'chaos-client-1',
  });

  // Deterministic targeted chaos pattern per seed so even lower fault densities (e.g. 0.25)
  // thoroughly exercise fencing, stale reads, deadlocks, and crash recovery.
  const patternKind = prng.nextInt(0, 3);
  if (patternKind === 0 && ticks >= 65) {
    // Leader isolation + quorum takeover + stale zombie probe + heal
    const tIso = prng.nextInt(24, Math.min(30, ticks - 38));
    pushItem(tIso, 'Isolate node-1 from quorum', {
      type: 'PARTITION_ISOLATE',
      targetNodeId: 'node-1',
      label: 'Chaos Zombie Isolate',
    });
    pushItem(tIso + 26, 'Majority quorum cross-shard settlement', {
      type: 'INJECT_TRANSFER',
      fromAccount: 'acct-alpha-1',
      toAccount: 'acct-gamma-1',
      amount: 12_000,
    });
    pushItem(tIso + 30, 'Stale zombie leader write probe', {
      type: 'CLIENT_RAFT_WRITE',
      key: initialKey,
      value: `zombie-${seed.slice(0, 6)}`,
      clientId: 'zombie:',
    });
    pushItem(tIso + 34, 'Heal node-1 isolation', {
      type: 'PARTITION_HEAL',
      targetNodeIds: ['node-1'],
    });
  } else if (patternKind === 1 && ticks >= 60) {
    // Lagging follower stale-read probe: degrade/isolate node-2, write v2 on majority, read from node-2
    const targetFollower = prng.pick(['node-2', 'node-3', 'node-4'] as const);
    const tSplit = prng.nextInt(26, Math.min(34, ticks - 24));
    pushItem(tSplit, `Degrade/isolate ${targetFollower} before linearizable write`, {
      type: 'PARTITION_ISOLATE',
      targetNodeId: targetFollower,
      label: 'Lagging Replica',
    });
    pushItem(tSplit + 4, `Majority Raft write ${initialKey}=v2-fresh`, {
      type: 'CLIENT_RAFT_WRITE',
      key: initialKey,
      value: `v2-fresh-${seed.slice(0, 6)}`,
      clientId: 'chaos-lin-writer',
    });
    pushItem(tSplit + 14, `Client read ${initialKey} targeting lagging ${targetFollower}`, {
      type: 'CLIENT_RAFT_READ',
      key: initialKey,
      targetNodeId: targetFollower,
      clientId: 'chaos-lin-reader',
    });
    pushItem(tSplit + 18, `Heal ${targetFollower} partition`, {
      type: 'PARTITION_HEAL',
      targetNodeIds: [targetFollower],
    });
  } else if (ticks >= 55) {
    // Asymmetric latency opposing 2PC deadlock stress + coordinator crash recovery
    const tDl = prng.nextInt(24, Math.min(34, ticks - 22));
    pushItem(tDl, 'Skew node-1 -> node-2 link latency (8 ticks)', {
      type: 'LINK_DEGRADE',
      from: 'node-1',
      to: 'node-2',
      latencyTicks: 8,
      jitterTicks: 0,
    });
    pushItem(tDl + 1, 'Opposing 2PC transfer T1 (Alpha -> Beta)', {
      type: 'INJECT_TRANSFER',
      fromAccount: 'acct-alpha-1',
      toAccount: 'acct-beta-1',
      amount: 14_000,
    });
    pushItem(tDl + 2, 'Restore fast node-1 -> node-2 link', {
      type: 'LINK_HEAL',
      from: 'node-1',
      to: 'node-2',
    });
    pushItem(tDl + 3, 'Opposing 2PC transfer T2 (Beta -> Alpha)', {
      type: 'INJECT_TRANSFER',
      fromAccount: 'acct-beta-1',
      toAccount: 'acct-alpha-1',
      amount: 11_000,
    });
  }

  const eventBudget = Math.max(5, Math.round((ticks / 7) * density));
  const minWindow = Math.min(24, Math.max(12, Math.floor(ticks * 0.2)));
  const maxWindow = Math.max(minWindow + 4, ticks - 8);

  let isolatedCandidate: string | null = null;
  let lastPartitionTick = -1;

  for (let i = 0; i < eventBudget; i++) {
    const t = prng.nextInt(minWindow, maxWindow);
    const roll = prng.nextFloat();

    if (roll < 0.16) {
      // Network partition (isolate or split) + scheduled heal
      if (prng.chance(0.55)) {
        const target = prng.chance(0.4) ? nodes[0]! : prng.pick(nodes);
        isolatedCandidate = target;
        lastPartitionTick = t;
        pushItem(t, `Isolate ${target} from mesh`, {
          type: 'PARTITION_ISOLATE',
          targetNodeId: target,
          label: 'Chaos Isolate',
        });
        const healTick = Math.min(ticks - 3, t + prng.nextInt(20, 34));
        pushItem(healTick, `Heal isolation of ${target}`, {
          type: 'PARTITION_HEAL',
          targetNodeIds: [target],
        });
      } else {
        const shuffled = prng.shuffle(nodes);
        const splitIdx = prng.nextInt(1, 3);
        const groupA = shuffled.slice(0, splitIdx);
        const groupB = shuffled.slice(splitIdx);
        const asym = prng.chance(0.4);
        isolatedCandidate = groupA[0] ?? 'node-1';
        lastPartitionTick = t;
        pushItem(
          t,
          `${asym ? 'Asymmetric' : 'Symmetric'} split [${groupA.join(',')}] | [${groupB.join(',')}]`,
          {
            type: 'PARTITION_SPLIT',
            groupA,
            groupB,
            asymmetric: asym,
          }
        );
        const healTick = Math.min(ticks - 3, t + prng.nextInt(16, 30));
        pushItem(healTick, 'Heal partition split', { type: 'PARTITION_HEAL' });
      }
    } else if (roll < 0.30) {
      // Link degradation (latency, drop, duplicate, reorder) + heal
      const from = prng.pick(nodes);
      const peers = nodes.filter((n) => n !== from);
      const to = prng.pick(peers);
      const latencyTicks = prng.nextInt(4, 24);
      const dropRate = Number((prng.nextFloat() * 0.3).toFixed(2));
      const duplicateRate = Number((prng.nextFloat() * 0.3).toFixed(2));
      const reorderRate = Number((prng.nextFloat() * 0.25).toFixed(2));

      pushItem(
        t,
        `Degrade link ${from}->${to} (lat=${latencyTicks}, drop=${dropRate}, dup=${duplicateRate})`,
        {
          type: 'LINK_DEGRADE',
          from,
          to,
          latencyTicks,
          jitterTicks: prng.nextInt(0, 3),
          dropRate,
          duplicateRate,
          reorderRate,
        }
      );
      const healTick = Math.min(ticks - 3, t + prng.nextInt(14, 30));
      pushItem(healTick, `Heal link ${from}->${to}`, {
        type: 'LINK_HEAL',
        from,
        to,
      });
    } else if (roll < 0.43) {
      // Node crash + recover OR GC pause + resume
      const nodeId = prng.pick(nodes);
      if (prng.chance(0.55)) {
        pushItem(t, `Crash ${nodeId}`, { type: 'NODE_CRASH', nodeId });
        const recoverTick = Math.min(ticks - 3, t + prng.nextInt(10, 22));
        pushItem(recoverTick, `Recover ${nodeId}`, { type: 'NODE_RECOVER', nodeId });
      } else {
        const dur = prng.nextInt(8, 22);
        isolatedCandidate = nodeId;
        lastPartitionTick = t;
        pushItem(t, `SIGSTOP pause ${nodeId} for ${dur} ticks`, {
          type: 'NODE_PAUSE',
          nodeId,
          durationTicks: dur,
        });
      }
    } else if (roll < 0.54) {
      // Physical clock skew jump + later reset
      const nodeId = prng.pick(nodes);
      const skewChoices = [-5000, -2500, 500, 1500];
      const skewOffsetMs = prng.pick(skewChoices);
      const driftRate = Number((0.85 + prng.nextFloat() * 0.35).toFixed(2));
      pushItem(t, `Clock skew ${nodeId} (${skewOffsetMs >= 0 ? '+' : ''}${skewOffsetMs}ms)`, {
        type: 'CLOCK_SKEW',
        nodeId,
        skewOffsetMs,
        driftRate,
      });
      if (t + 24 < ticks - 2) {
        pushItem(t + 24, `Reset clock ${nodeId}`, { type: 'CLOCK_RESET', nodeId });
      }
    } else if (roll < 0.74) {
      // Cross-shard 2PC transfer (with 45% chance of opposing pair to stress deadlock detector)
      const fromAcct = prng.pick(ACCOUNTS);
      const toCandidates = ACCOUNTS.filter((a) => a !== fromAcct);
      const toAcct = prng.pick(toCandidates);
      const amount = prng.nextInt(2, 25) * 1000;
      pushItem(t, `2PC transfer ${fromAcct} -> ${toAcct} (${amount})`, {
        type: 'INJECT_TRANSFER',
        fromAccount: fromAcct,
        toAccount: toAcct,
        amount,
      });

      if (prng.chance(0.45) && t + 2 < ticks - 2) {
        const oppAmount = prng.nextInt(2, 20) * 1000;
        pushItem(t + 1, `Opposing 2PC transfer ${toAcct} -> ${fromAcct} (${oppAmount})`, {
          type: 'INJECT_TRANSFER',
          fromAccount: toAcct,
          toAccount: fromAcct,
          amount: oppAmount,
        });
      }
    } else if (roll < 0.89) {
      // Raft write or read (targeting follower occasionally to catch allowStaleRead,
      // and using 'zombie:' after isolation so only an actual stale leader attempts a stale write)
      const key = prng.pick(RAFT_KEYS);
      if (prng.chance(0.55)) {
        const useZombie =
          isolatedCandidate !== null &&
          lastPartitionTick >= 0 &&
          t >= lastPartitionTick + 12 &&
          prng.chance(0.4);
        pushItem(t, useZombie ? `Stale zombie write ${key}` : `Raft write ${key}`, {
          type: 'CLIENT_RAFT_WRITE',
          key,
          value: `val-${seq}-${t}`,
          clientId: useZombie ? 'zombie:' : `chaos-client-${seq}`,
        });
      } else {
        const targetNodeId = prng.pick(nodes);
        pushItem(t, `Raft read ${key} via ${targetNodeId}`, {
          type: 'CLIENT_RAFT_READ',
          key,
          targetNodeId,
          clientId: `chaos-reader-${seq}`,
        });
      }
    } else {
      // CRDT OR-Set or PN-Counter mutation
      const nodeId = prng.pick(nodes);
      const opType = prng.pick(['orset_add', 'orset_remove', 'counter_inc', 'counter_dec'] as const);
      if (opType === 'orset_add' || opType === 'orset_remove') {
        const val = prng.pick(CRDT_VALUES);
        pushItem(t, `CRDT ${opType} "${val}" on ${nodeId}`, {
          type: 'CRDT_OP',
          nodeId,
          op: opType,
          value: val,
        });
      } else {
        const delta = prng.nextInt(1, 7);
        pushItem(t, `CRDT ${opType} ${delta} on ${nodeId}`, {
          type: 'CRDT_OP',
          nodeId,
          op: opType,
          delta,
        });
      }
    }
  }

  return items
    .map((item, idx) => ({ item, idx }))
    .sort((a, b) => a.item.triggerTick - b.item.triggerTick || a.idx - b.idx)
    .map((entry) => entry.item);
}

function createEmptyViolationsByInvariant(): Record<InvariantId, number> {
  return {
    INV_ELECTION_SAFETY: 0,
    INV_LOG_MATCHING: 0,
    INV_MONETARY_CONSERVATION: 0,
    INV_FENCING_ISOLATION: 0,
    INV_LINEARIZABILITY: 0,
    INV_DEADLOCK_FREEDOM: 0,
  };
}

export interface RunHuntOptions {
  seeds: string[];
  maxTicksPerSeed: number;
  protocolFlags: ProtocolFlags;
  faultDensity?: number;
  presetId?: string;
  autoShrinkFirstFailure?: boolean;
}

/**
 * Headless Monte Carlo Chaos Bug Hunter exercising randomized schedules
 * across seed batches and summarizing unique Merkle states & invariant violations.
 */
export class MonteCarloHunter implements IMonteCarloHunter {
  runHunt(options: RunHuntOptions): MonteCarloHuntReport {
    const startMs = nowMs();
    const startedAtIso = new Date().toISOString();
    const maxTicksPerSeed = Math.max(1, Math.floor(options.maxTicksPerSeed));
    const faultDensity = clampDensity(options.faultDensity);

    const globalMerkleStates = new Set<string>();
    const violationsByInvariant = createEmptyViolationsByInvariant();
    const failingSeeds: MonteCarloSeedResult[] = [];
    const samplePassingSeeds: MonteCarloSeedResult[] = [];

    let passedCount = 0;
    let failedCount = 0;
    let totalTransitions = 0;
    let firstFailureSchedule: FaultScheduleItem[] | null = null;
    let firstFailureSeed: string | null = null;
    let firstFailureInvariant: InvariantId | null = null;

    for (let sIdx = 0; sIdx < options.seeds.length; sIdx++) {
      const seed = options.seeds[sIdx]!;
      const seedStart = nowMs();
      const schedule = generateChaosSchedule(seed, maxTicksPerSeed, faultDensity);

      const engine = new MultiverseEngine({
        seed,
        protocolFlags: options.protocolFlags,
        faultSchedule: schedule,
        snapshotInterval: 10,
        skipIntermediateMerkle: true,
      });

      const seedMerkleStates = new Set<string>();
      const initialSnap = engine.getCurrentSnapshot();
      seedMerkleStates.add(initialSnap.merkleRoot);
      globalMerkleStates.add(initialSnap.merkleRoot);

      let ticksExecuted = 0;
      let firstViolationTick: number | null =
        initialSnap.violations.length > 0 ? initialSnap.violations[0]!.tick : null;

      if (firstViolationTick === null) {
        for (let t = 0; t < maxTicksPerSeed; t++) {
          const snap = engine.stepTick(1);
          ticksExecuted += 1;
          totalTransitions += 1;
          if (snap.tick % 10 === 0 || snap.violations.length > 0) {
            seedMerkleStates.add(snap.merkleRoot);
            globalMerkleStates.add(snap.merkleRoot);
          }

          if (snap.violations.length > 0) {
            firstViolationTick = snap.violations[0]!.tick;
            break;
          }
        }
      }

      const finalRoot = engine.ensureCurrentMerkleRoot();
      seedMerkleStates.add(finalRoot);
      globalMerkleStates.add(finalRoot);
      const finalSnap = engine.getCurrentSnapshot();
      const violations = [...finalSnap.violations];
      const violatedInvariants = Array.from(
        new Set<InvariantId>(violations.map((v) => v.invariantId))
      );
      const passed = violations.length === 0;
      const faultsInjected = finalSnap.faultSchedule.filter((f) => f.applied).length;

      const seedResult: MonteCarloSeedResult = {
        seed,
        ticksExecuted,
        faultsInjected,
        passed,
        firstViolationTick,
        violatedInvariants,
        violations,
        finalMerkleRoot: finalSnap.merkleRoot,
        uniqueMerkleStates: seedMerkleStates.size,
        durationMs: Math.max(0, nowMs() - seedStart),
      };

      if (passed) {
        passedCount += 1;
        if (samplePassingSeeds.length < 10) {
          samplePassingSeeds.push(seedResult);
        }
      } else {
        failedCount += 1;
        failingSeeds.push(seedResult);
        for (const invId of ALL_INVARIANT_IDS) {
          if (violatedInvariants.includes(invId)) {
            violationsByInvariant[invId] += 1;
          }
        }
        if (firstFailureSchedule === null) {
          firstFailureSchedule = schedule;
          firstFailureSeed = seed;
          firstFailureInvariant = violatedInvariants[0] ?? 'INV_FENCING_ISOLATION';
        }
      }
    }

    let shrunkCounterexample: CounterexampleShrinkResult | undefined;
    if (
      options.autoShrinkFirstFailure !== false &&
      firstFailureSchedule !== null &&
      firstFailureSeed !== null &&
      firstFailureInvariant !== null
    ) {
      shrunkCounterexample = this.shrinkCounterexample({
        seed: firstFailureSeed,
        maxTicks: maxTicksPerSeed,
        protocolFlags: options.protocolFlags,
        faultSchedule: firstFailureSchedule,
        targetInvariantId: firstFailureInvariant,
      });
    }

    const totalDurationMs = Math.max(0, nowMs() - startMs);
    const completedAtIso = new Date().toISOString();
    const huntSeedTag = options.seeds[0]?.slice(0, 12) ?? 'empty';

    return {
      huntId: `hunt-${options.seeds.length}s-${huntSeedTag}`,
      ...(options.presetId !== undefined ? { presetId: options.presetId } : {}),
      totalSeedsTested: options.seeds.length,
      passedCount,
      failedCount,
      maxTicksPerSeed,
      uniqueMerkleStatesDiscovered: globalMerkleStates.size,
      totalTransitions,
      protocolFlags: { ...options.protocolFlags },
      startedAtIso,
      completedAtIso,
      totalDurationMs,
      violationsByInvariant,
      failingSeeds,
      samplePassingSeeds,
      ...(shrunkCounterexample !== undefined ? { shrunkCounterexample } : {}),
    };
  }

  shrinkCounterexample(options: {
    seed: string;
    maxTicks: number;
    protocolFlags: ProtocolFlags;
    faultSchedule: FaultScheduleItem[];
    targetInvariantId: InvariantId;
  }): CounterexampleShrinkResult {
    return shrinkCounterexample(options);
  }
}

export const monteCarloHunter = new MonteCarloHunter();
