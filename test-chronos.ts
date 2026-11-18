/**
 * Chronos Multiverse — Phase 3 Formal Mathematical Verification Suite
 *
 * Uses strict `node:assert/strict` assertions with zero mocks to verify:
 *   1. Absolute Bit-for-Bit Determinism across independent executions (>= 250 discrete events)
 *   2. Hybrid Logical Clock (HLC) strict monotonicity under -5,000ms retrograde clock jumps & VectorClock causality
 *   3. SHA-256 Merkle Tree inclusion proofs, 1-bit tamper rejection & CRC32 capsule integrity
 *   4. 5-node Raft consensus election safety, log replication & 2-node crash quorum survival
 *   5. Zombie Leader Split-Brain Paradox (INV_FENCING_ISOLATION) vs Copy-on-Write Fencing Token cure
 *   6. Zeller's `ddmin` counterexample shrinker efficacy (>= 50% reduction & verified fix flag)
 *   7. Cross-Shard 2PC + Wait-For Graph DFS deadlock resolution + exact 1,000,000 supply + CRDT convergence
 */

import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { performance } from 'node:perf_hooks';

import { HybridLogicalClock, VectorClock } from './src/core/clocks';
import { DEFAULT_NODE_IDS, DEFAULT_SHARD_IDS } from './src/core/desKernel';
import { canonicalStringify, merkleVerifier, sha256Hex } from './src/core/merkle';
import { DeterministicPRNG } from './src/core/prng';
import type {
  ClusterSnapshot,
  FaultScheduleItem,
  HLCState,
  ShardId,
} from './src/core/types';
import { MultiverseEngine } from './src/multiverse/multiverseManager';
import { areCRDTsConverged, queryORSet, queryPNCounter } from './src/protocols/crdtGossip';
import { TOTAL_INITIAL_SUPPLY } from './src/protocols/shardedLedger2PC';
import { DEFAULT_SAFE_PROTOCOL_FLAGS, getScenarioPreset } from './src/scenarios/presets';
import { decodeCapsule, encodeCapsule } from './src/storage/capsuleCodec';
import { shrinkCounterexample } from './src/verification/deltaShrinker';
import { ALL_INVARIANT_IDS, tlaProver } from './src/verification/tlaVerifier';

interface ProofReportRow {
  id: number;
  title: string;
  durationMs: number;
  merkleRoot: string;
  evidence: string;
}

const SHA256_HEX_RE = /^[0-9a-f]{64}$/;
const CRC32_HEX_RE = /^[0-9a-f]{8}$/;

function computeTotalClusterSupply(snapshot: ClusterSnapshot): {
  total: number;
  liquid: number;
  escrow: number;
} {
  let liquid = 0;
  let escrow = 0;
  for (const shardId of DEFAULT_SHARD_IDS) {
    const shard = snapshot.shards[shardId];
    assert.ok(shard, `Expected shard ${shardId} to exist`);
    for (const acct of Object.values(shard.accounts)) {
      assert.ok(acct.balance >= 0, `Negative liquid balance on ${acct.accountId}: ${acct.balance}`);
      const locked = acct.escrowLocked ?? 0;
      assert.ok(locked >= 0, `Negative escrowLocked on ${acct.accountId}: ${locked}`);
      liquid += acct.balance;
      escrow += locked;
    }
  }
  return { total: liquid + escrow, liquid, escrow };
}

function resolvePhysicalEndpoint(snapshot: ClusterSnapshot, endpointId: string): string {
  if (
    (endpointId === 'Shard-Alpha' || endpointId === 'Shard-Beta' || endpointId === 'Shard-Gamma') &&
    snapshot.shards[endpointId as ShardId]
  ) {
    return snapshot.shards[endpointId as ShardId].leaderNodeId;
  }
  return endpointId;
}

function flipSingleNibbleBit(hexDigest: string): {
  tampered: string;
  originalNibble: string;
  flippedNibble: string;
} {
  assert.match(hexDigest, SHA256_HEX_RE, 'Expected 64-char SHA-256 hex digest');
  const firstChar = hexDigest[0]!;
  const val = parseInt(firstChar, 16);
  const flippedVal = val ^ 0x1;
  const flippedNibble = flippedVal.toString(16);
  return {
    tampered: flippedNibble + hexDigest.slice(1),
    originalNibble: firstChar,
    flippedNibble,
  };
}

function runProof1Determinism(): ProofReportRow {
  const start = performance.now();
  const preset = getScenarioPreset('high-freq-settlement-chaos');
  const seed = 'chronos-determinism-proof-01';
  const targetTicks = Math.max(150, preset.recommendedTicks);

  const roots: string[] = [];
  let eventCount = 0;
  let packetCount = 0;
  let sampleSnap: ClusterSnapshot | null = null;

  for (let runIdx = 0; runIdx < 3; runIdx++) {
    const engine = MultiverseEngine.fromPreset(preset, seed);
    const snap = engine.stepTick(targetTicks);
    assert.match(snap.merkleRoot, SHA256_HEX_RE, `Run ${runIdx + 1} merkleRoot must be 64-char hex`);
    assert.ok(
      snap.eventLog.length >= 250,
      `Expected >= 250 discrete events executed, got ${snap.eventLog.length}`
    );
    roots.push(snap.merkleRoot);
    if (runIdx === 0) {
      eventCount = snap.eventLog.length;
      packetCount = snap.network.totalPacketsSent;
      sampleSnap = snap;
    }
  }

  assert.equal(roots[0], roots[1], 'Run 1 and Run 2 Merkle roots must match bit-for-bit');
  assert.equal(roots[1], roots[2], 'Run 2 and Run 3 Merkle roots must match bit-for-bit');

  // Cross-check pure TS SHA-256 against Node's native OpenSSL SHA-256
  assert.ok(sampleSnap !== null);
  const canonicalShards = canonicalStringify(sampleSnap.shards);
  const nativeDigest = createHash('sha256').update(canonicalShards, 'utf8').digest('hex');
  assert.equal(sha256Hex(canonicalShards), nativeDigest, 'sha256Hex must match Node crypto SHA-256');

  // Verify PRNG xoshiro256** snapshot/restore determinism
  const prngA = new DeterministicPRNG(seed);
  for (let i = 0; i < 20; i++) prngA.nextU64();
  const prngSnap = prngA.snapshot();
  const prngB = DeterministicPRNG.fromState(prngSnap);
  for (let i = 0; i < 32; i++) {
    assert.equal(prngA.nextU64(), prngB.nextU64(), 'Restored xoshiro256** stream diverged');
  }

  // Changing the seed must produce a completely different Merkle Root
  const altEngine = MultiverseEngine.fromPreset(preset, 'chronos-determinism-alt-seed-99');
  const altSnap = altEngine.stepTick(targetTicks);
  assert.match(altSnap.merkleRoot, SHA256_HEX_RE);
  assert.notEqual(
    altSnap.merkleRoot,
    roots[0],
    'Distinct PRNG seeds must produce distinct Merkle roots'
  );

  const durationMs = performance.now() - start;
  return {
    id: 1,
    title: 'Absolute Bit-for-Bit Determinism',
    durationMs,
    merkleRoot: roots[0]!,
    evidence: `3 runs x ${targetTicks} ticks (${eventCount} discrete events, ${packetCount} packets) identical; alt-seed root=${altSnap.merkleRoot.slice(0, 16)}...`,
  };
}

function runProof2HlcMonotonicity(): ProofReportRow {
  const start = performance.now();

  // Part A: Clock-kernel level proof
  const h0 = HybridLogicalClock.create('node-1', 25_000);
  const h1 = HybridLogicalClock.tickLocal(h0, 25_100);
  assert.equal(HybridLogicalClock.compare(h0, h1), -1);

  const h2 = HybridLogicalClock.tickLocal(h1, 20_100); // -5,000ms physical jump
  assert.equal(HybridLogicalClock.compare(h1, h2), -1, 'HLC must stay strictly monotonic on -5000ms jump');
  assert.equal(h2.physicalMs, 25_100);
  assert.equal(h2.logical, 1);

  const h3 = HybridLogicalClock.tickLocal(h2, 15_100); // another -5,000ms jump
  assert.equal(HybridLogicalClock.compare(h2, h3), -1);
  assert.equal(h3.physicalMs, 25_100);
  assert.equal(h3.logical, 2);

  const remoteStale = HybridLogicalClock.create('node-2', 18_000);
  const h4 = HybridLogicalClock.receive(h3, remoteStale, 10_000);
  assert.equal(HybridLogicalClock.compare(h3, h4), -1, 'HLC receive must stay strictly monotonic');
  assert.equal(h4.physicalMs, 25_100);
  assert.equal(h4.logical, 3);

  // VectorClock causal partial-order verification
  const vcA0 = VectorClock.create(DEFAULT_NODE_IDS);
  const vcB0 = VectorClock.create(DEFAULT_NODE_IDS);
  const vcA1 = VectorClock.increment(vcA0, 'node-1');
  const vcB1 = VectorClock.receiveAndIncrement(vcB0, vcA1, 'node-2');
  assert.equal(VectorClock.happensBefore(vcA1, vcB1), true, 'Send VC must precede receive VC');
  assert.equal(VectorClock.happensBefore(vcB1, vcA1), false);

  const vcA2 = VectorClock.increment(vcA1, 'node-1');
  const vcB2 = VectorClock.increment(vcB0, 'node-2');
  assert.equal(VectorClock.areConcurrent(vcA2, vcB2), true, 'Independent increments must be concurrent');

  // Part B: MultiverseEngine simulation proof under CLOCK_SKEW: -5000ms
  const preset = getScenarioPreset('extreme-clock-skew-hlc');
  const engine = MultiverseEngine.fromPreset(preset, 'chronos-hlc-proof-02');

  const prevHlc: Record<string, HLCState> = {};
  const prevPhysical: Record<string, number> = {};
  const initialSnap = engine.getCurrentSnapshot();
  for (const nodeId of DEFAULT_NODE_IDS) {
    prevHlc[nodeId] = HybridLogicalClock.clone(initialSnap.clocks[nodeId]!.hlc);
    prevPhysical[nodeId] = initialSnap.clocks[nodeId]!.localPhysicalMs;
  }

  let hlcTransitionsChecked = 0;
  let retrogradeJumpsObserved = 0;
  let deliveredPacketsChecked = 0;
  let lastCheckedPacketIndex = 0;

  for (let t = 1; t <= preset.recommendedTicks; t++) {
    const snap = engine.stepTick(1);

    for (const nodeId of DEFAULT_NODE_IDS) {
      const clock = snap.clocks[nodeId]!;
      if (clock.localPhysicalMs < prevPhysical[nodeId]!) {
        retrogradeJumpsObserved += 1;
      }
      if (!clock.frozen) {
        const cmp = HybridLogicalClock.compare(prevHlc[nodeId]!, clock.hlc);
        assert.equal(
          cmp,
          -1,
          `HLC regression on ${nodeId} at tick ${t}: prev=${HybridLogicalClock.format(prevHlc[nodeId]!)} next=${HybridLogicalClock.format(clock.hlc)}`
        );
        hlcTransitionsChecked += 1;
      }
      prevHlc[nodeId] = HybridLogicalClock.clone(clock.hlc);
      prevPhysical[nodeId] = clock.localPhysicalMs;
    }

    // Check causal VectorClock happensBefore on every packet delivered at tick t
    for (let i = lastCheckedPacketIndex; i < snap.network.packetHistory.length; i++) {
      const pkt = snap.network.packetHistory[i]!;
      if (pkt.status === 'delivered' && pkt.deliveredTick === t) {
        const physTo = resolvePhysicalEndpoint(snap, pkt.to);
        const receiverClock = snap.clocks[pkt.to] ?? snap.clocks[physTo];
        if (receiverClock) {
          assert.equal(
            VectorClock.happensBefore(pkt.vectorClock, receiverClock.vectorClock),
            true,
            `VectorClock causal violation for ${pkt.id} (${pkt.from} -> ${pkt.to}) at tick ${t}`
          );
          deliveredPacketsChecked += 1;
        }
      }
    }
    while (
      lastCheckedPacketIndex < snap.network.packetHistory.length &&
      snap.network.packetHistory[lastCheckedPacketIndex]!.status !== 'in_flight' &&
      snap.network.packetHistory[lastCheckedPacketIndex]!.status !== 'delayed' &&
      snap.network.packetHistory[lastCheckedPacketIndex]!.status !== 'duplicated'
    ) {
      lastCheckedPacketIndex += 1;
    }
  }

  const finalSnap = engine.getCurrentSnapshot();
  assert.ok(
    retrogradeJumpsObserved >= 2,
    `Expected >= 2 physical -5000ms jumps in engine, saw ${retrogradeJumpsObserved}`
  );
  assert.ok(deliveredPacketsChecked >= 20, 'Expected delivered packets for causal VC check');
  assert.equal(finalSnap.violations.length, 0, 'Expected 0 invariant violations under HLC skew');

  const durationMs = performance.now() - start;
  return {
    id: 2,
    title: 'HLC Monotonicity (-5,000ms Jump) & VectorClock Causality',
    durationMs,
    merkleRoot: finalSnap.merkleRoot,
    evidence: `${hlcTransitionsChecked} HLC ticks strictly increasing across ${retrogradeJumpsObserved} retrograde jumps; ${deliveredPacketsChecked} packet VCs causal`,
  };
}

function runProof3MerkleAndCapsule(): ProofReportRow {
  const start = performance.now();
  const preset = getScenarioPreset('high-freq-settlement-chaos');
  const engine = MultiverseEngine.fromPreset(preset, 'chronos-merkle-proof-03');
  const snap = engine.stepTick(75);

  const tree = merkleVerifier.computeSnapshotMerkleTree(snap);
  assert.equal(tree.hash, snap.merkleRoot, 'Merkle tree root must match snapshot.merkleRoot');

  // Generate inclusion proof for Shard-Alpha state leaf
  const proof = merkleVerifier.generateInclusionProof(tree, 'shards.Shard-Alpha');
  assert.ok(proof !== null, 'Expected non-null MerkleInclusionProof for shards.Shard-Alpha');
  assert.equal(proof.targetPath, 'shards.Shard-Alpha');
  assert.ok(proof.steps.length > 0, 'Expected sibling hash steps in inclusion proof');
  assert.equal(proof.verified, true);
  assert.equal(
    merkleVerifier.verifyInclusionProof(proof),
    true,
    'Original MerkleInclusionProof must verify true'
  );

  // Flip exactly 1 bit in proof.leafHash
  const { tampered, originalNibble, flippedNibble } = flipSingleNibbleBit(proof.leafHash);
  const tamperedProof = {
    ...proof,
    leafHash: tampered,
  };
  assert.notEqual(tamperedProof.leafHash, proof.leafHash);
  assert.equal(
    merkleVerifier.verifyInclusionProof(tamperedProof),
    false,
    '1-bit tampered MerkleInclusionProof MUST fail verification'
  );

  // CapsuleCodec CRC32 roundtrip & tamper rejection
  const capsule = engine.exportCapsule('Merkle Proof 3 Capsule', 'Formal verification trace');
  assert.match(capsule.crc32, CRC32_HEX_RE, 'Capsule CRC32 must be 8-char hex');

  const { crc32: _discarded, ...capsuleBody } = capsule;
  const encodedJson = encodeCapsule(capsuleBody);
  const decoded = decodeCapsule(encodedJson);
  assert.equal(decoded.valid, true, `Valid capsule must decode cleanly: ${decoded.error ?? ''}`);
  assert.ok(decoded.capsule !== undefined);
  assert.equal(decoded.capsule.crc32, capsule.crc32);
  assert.equal(decoded.capsule.expectedFinalMerkleRoot, snap.merkleRoot);

  // Replay imported capsule and assert exact Merkle Root reproduction
  const replayEngine = new MultiverseEngine();
  const replayedSnap = replayEngine.importCapsule(decoded.capsule);
  assert.equal(replayedSnap.merkleRoot, snap.merkleRoot, 'Replayed capsule Merkle root must match');

  // Tamper 1 character in capsule payload and verify CRC32 rejection
  const tamperedSeed = `${capsule.seed.slice(0, -1)}${capsule.seed.endsWith('0') ? '1' : '0'}`;
  const tamperedObj = {
    ...decoded.capsule,
    seed: tamperedSeed,
  };
  const tamperedJson = JSON.stringify(tamperedObj, null, 2);
  assert.notEqual(tamperedJson, encodedJson);
  const tamperedDecode = decodeCapsule(tamperedJson);
  assert.equal(tamperedDecode.valid, false, 'Tampered capsule JSON must fail CRC32 check');

  const durationMs = performance.now() - start;
  return {
    id: 3,
    title: 'Merkle Inclusion Proof (1-Bit Tamper) & CRC32 Capsule',
    durationMs,
    merkleRoot: snap.merkleRoot,
    evidence: `Shard-Alpha proof (${proof.steps.length} steps) nibble ${originalNibble}->${flippedNibble} rejected; CRC32 ${capsule.crc32} verified & tamper rejected`,
  };
}

function runProof4RaftQuorumSurvival(): ProofReportRow {
  const start = performance.now();
  const engine = new MultiverseEngine({
    seed: 'chronos-raft-quorum-proof-04',
    protocolFlags: { ...DEFAULT_SAFE_PROTOCOL_FLAGS },
  });

  // 1. Initial election on 5-node cluster
  let snap = engine.stepTick(24);
  let leaders = Object.values(snap.raftNodes).filter((n) => n.role === 'leader');
  assert.equal(leaders.length, 1, `Expected strictly 1 initial Raft leader, found ${leaders.length}`);
  const initialLeader = leaders[0]!;
  assert.ok(initialLeader.currentTerm >= 1);

  // 2. Replicate 3 KV writes by majority
  for (let i = 1; i <= 3; i++) {
    engine.injectFault({
      type: 'CLIENT_RAFT_WRITE',
      key: `quorum-key-${i}`,
      value: `val-${i}`,
      clientId: 'proof-4-client',
    });
    engine.stepTick(6);
  }
  snap = engine.stepTick(8);

  const replicatedBeforeCrash = Object.values(snap.raftNodes).filter(
    (n) =>
      n.kvState['quorum-key-1'] === 'val-1' &&
      n.kvState['quorum-key-2'] === 'val-2' &&
      n.kvState['quorum-key-3'] === 'val-3'
  );
  assert.ok(
    replicatedBeforeCrash.length >= 3,
    `Expected majority (>=3) nodes to apply writes, got ${replicatedBeforeCrash.length}`
  );

  // 3. Crash 2 follower nodes leaving a 3-node quorum
  const followers = Object.values(snap.raftNodes)
    .filter((n) => n.nodeId !== initialLeader.nodeId)
    .map((n) => n.nodeId)
    .sort();
  assert.equal(followers.length, 4);
  const crashedFollowerA = followers[0]!;
  const crashedFollowerB = followers[1]!;

  engine.injectFault({ type: 'NODE_CRASH', nodeId: crashedFollowerA });
  engine.injectFault({ type: 'NODE_CRASH', nodeId: crashedFollowerB });
  snap = engine.stepTick(10);

  leaders = Object.values(snap.raftNodes).filter((n) => n.role === 'leader');
  assert.equal(leaders.length, 1, 'Exactly 1 leader must remain with 2 followers crashed');
  assert.equal(snap.network.crashedNodes[crashedFollowerA], true);
  assert.equal(snap.network.crashedNodes[crashedFollowerB], true);

  // Commit new entries under 3-node quorum
  engine.injectFault({
    type: 'CLIENT_RAFT_WRITE',
    key: 'quorum-key-4',
    value: 'survived-2-crashes',
    clientId: 'proof-4-client',
  });
  snap = engine.stepTick(16);

  const survivingWithKey4 = Object.values(snap.raftNodes).filter(
    (n) => !snap.network.crashedNodes[n.nodeId] && n.kvState['quorum-key-4'] === 'survived-2-crashes'
  );
  assert.equal(
    survivingWithKey4.length,
    3,
    `All 3 surviving quorum nodes must apply quorum-key-4, got ${survivingWithKey4.length}`
  );

  // 4. Recover follower A and crash the leader instead (still 2 nodes crashed: old leader + follower B)
  engine.injectFault({ type: 'NODE_RECOVER', nodeId: crashedFollowerA });
  snap = engine.stepTick(12);
  engine.injectFault({ type: 'NODE_CRASH', nodeId: initialLeader.nodeId });
  snap = engine.stepTick(32);

  leaders = Object.values(snap.raftNodes).filter((n) => n.role === 'leader');
  assert.equal(leaders.length, 1, '3 surviving nodes must elect strictly 1 new leader after leader crash');
  const newLeader = leaders[0]!;
  assert.notEqual(newLeader.nodeId, initialLeader.nodeId);

  engine.injectFault({
    type: 'CLIENT_RAFT_WRITE',
    key: 'quorum-key-5',
    value: 'leader-failover-ok',
    clientId: 'proof-4-client',
  });
  snap = engine.stepTick(16);

  const survivingWithKey5 = Object.values(snap.raftNodes).filter(
    (n) => !snap.network.crashedNodes[n.nodeId] && n.kvState['quorum-key-5'] === 'leader-failover-ok'
  );
  assert.equal(survivingWithKey5.length, 3, 'All 3 survivors must commit after leader failover');

  assert.equal(snap.invariantReports.INV_ELECTION_SAFETY.status, 'holding');
  assert.equal(snap.invariantReports.INV_LOG_MATCHING.status, 'holding');
  assert.equal(snap.violations.length, 0, 'Zero violations allowed across Raft quorum survival');

  const durationMs = performance.now() - start;
  return {
    id: 4,
    title: 'Raft Consensus & 2-Node Crash Quorum Survival',
    durationMs,
    merkleRoot: snap.merkleRoot,
    evidence: `Initial leader ${initialLeader.nodeId} -> 2 crashed -> failover leader ${newLeader.nodeId} (term ${newLeader.currentTerm}), 3/3 quorum commits, 0 violations`,
  };
}

function runProof5ZombieLeaderVsFencingCure(): ProofReportRow {
  const start = performance.now();
  const preset = getScenarioPreset('zombie-leader-paradox');
  assert.equal(preset.protocolFlags.disableFencingTokens, true);

  const engine = MultiverseEngine.fromPreset(preset);
  const { violation } = engine.stepUntilViolation(preset.recommendedTicks);
  assert.ok(violation !== null, 'Expected Scenario 1 to trigger a formal invariant violation');
  assert.equal(
    violation.invariantId,
    'INV_FENCING_ISOLATION',
    `Expected INV_FENCING_ISOLATION, got ${violation.invariantId}`
  );

  const firstViolationTick = violation.tick;
  assert.ok(firstViolationTick > 10, `Unexpectedly early violation tick: ${firstViolationTick}`);

  // Advance Universe Prime to recommendedTicks so full timeline is materialized
  const remainingPrimeTicks = preset.recommendedTicks - engine.getCurrentSnapshot().tick;
  const primeEndSnap = remainingPrimeTicks > 0 ? engine.stepTick(remainingPrimeTicks) : engine.getCurrentSnapshot();
  assert.equal(primeEndSnap.invariantReports.INV_FENCING_ISOLATION.status, 'violated');

  // Re-verify independently with tlaProver on a copy of the snapshot
  const proverCheck = tlaProver.evaluateSingle(primeEndSnap, 'INV_FENCING_ISOLATION');
  assert.ok(proverCheck !== null, 'tlaProver.evaluateSingle must detect INV_FENCING_ISOLATION');

  // Fork parallel universe strictly BEFORE firstViolationTick with Fencing Tokens enabled
  const forkTick = Math.max(0, firstViolationTick - 10);
  assert.ok(forkTick < firstViolationTick, 'Fork tick must precede first violation tick');

  const curedBranch = engine.forkBranch({
    sourceBranchId: 'branch-u0',
    forkTick,
    newBranchName: 'Cured Universe (Fencing Tokens Enabled)',
    patchedFlags: { disableFencingTokens: false },
  });
  assert.equal(curedBranch.forkTick, forkTick);

  const curedSnap = engine.stepTick(preset.recommendedTicks - forkTick);
  assert.equal(curedSnap.tick, preset.recommendedTicks);
  assert.equal(
    curedSnap.violations.length,
    0,
    `Expected 0 violations in cured branch, got ${curedSnap.violations.map((v) => v.invariantId).join(', ')}`
  );

  for (const invId of ALL_INVARIANT_IDS) {
    assert.equal(
      curedSnap.invariantReports[invId].status,
      'holding',
      `Expected ${invId} holding in cured branch`
    );
    assert.equal(curedSnap.invariantReports[invId].violationCount, 0);
  }

  const diff = merkleVerifier.diffSnapshots(primeEndSnap, curedSnap);
  assert.equal(diff.identical, false, 'Prime (violated) and Cured universes must diverge');

  const durationMs = performance.now() - start;
  return {
    id: 5,
    title: 'Zombie Leader Paradox vs Fencing Token Cure',
    durationMs,
    merkleRoot: curedSnap.merkleRoot,
    evidence: `Prime violated INV_FENCING_ISOLATION @ T:${firstViolationTick} (root=${primeEndSnap.merkleRoot.slice(0, 12)}...); forked @ T:${forkTick} -> 0/6 violations (${diff.entries.length} diff entries)`,
  };
}

function runProof6DeltaShrinker(): ProofReportRow {
  const start = performance.now();
  const preset = getScenarioPreset('zombie-leader-paradox');

  // Mix 12 irrelevant noise faults into Scenario 1's 10-fault schedule (total = 22 faults)
  const noiseFaults: FaultScheduleItem[] = [
    {
      id: 'noise-01-crdt-add',
      triggerTick: 4,
      applied: false,
      description: 'Noise CRDT add on node-2',
      action: { type: 'CRDT_OP', nodeId: 'node-2', op: 'orset_add', value: 'noise-tag-a' },
    },
    {
      id: 'noise-02-raft-read',
      triggerTick: 14,
      applied: false,
      description: 'Noise Raft read on node-3',
      action: { type: 'CLIENT_RAFT_READ', key: 'noise-key', clientId: 'noise-reader' },
    },
    {
      id: 'noise-03-crdt-inc',
      triggerTick: 18,
      applied: false,
      description: 'Noise CRDT counter +2 on node-4',
      action: { type: 'CRDT_OP', nodeId: 'node-4', op: 'counter_inc', delta: 2 },
    },
    {
      id: 'noise-04-clock-skew-n5',
      triggerTick: 20,
      applied: false,
      description: 'Noise benign +120ms clock skew on node-5',
      action: { type: 'CLOCK_SKEW', nodeId: 'node-5', skewOffsetMs: 120, driftRate: 1.02 },
    },
    {
      id: 'noise-05-raft-write-benign',
      triggerTick: 24,
      applied: false,
      description: 'Noise benign Raft KV write',
      action: { type: 'CLIENT_RAFT_WRITE', key: 'noise-epoch', value: 'v1', clientId: 'noise-c1' },
    },
    {
      id: 'noise-06-link-degrade-45',
      triggerTick: 26,
      applied: false,
      description: 'Noise link degrade node-4 -> node-5',
      action: { type: 'LINK_DEGRADE', from: 'node-4', to: 'node-5', latencyTicks: 3, jitterTicks: 1 },
    },
    {
      id: 'noise-07-link-heal-45',
      triggerTick: 34,
      applied: false,
      description: 'Noise link heal node-4 -> node-5',
      action: { type: 'LINK_HEAL', from: 'node-4', to: 'node-5' },
    },
    {
      id: 'noise-08-crdt-add-b',
      triggerTick: 38,
      applied: false,
      description: 'Noise CRDT add on node-5',
      action: { type: 'CRDT_OP', nodeId: 'node-5', op: 'orset_add', value: 'noise-tag-b' },
    },
    {
      id: 'noise-09-clock-reset-n5',
      triggerTick: 44,
      applied: false,
      description: 'Noise clock reset on node-5',
      action: { type: 'CLOCK_RESET', nodeId: 'node-5' },
    },
    {
      id: 'noise-10-crdt-dec',
      triggerTick: 50,
      applied: false,
      description: 'Noise CRDT counter -1 on node-3',
      action: { type: 'CRDT_OP', nodeId: 'node-3', op: 'counter_dec', delta: 1 },
    },
    {
      id: 'noise-11-raft-read-2',
      triggerTick: 60,
      applied: false,
      description: 'Noise Raft read noise-epoch',
      action: { type: 'CLIENT_RAFT_READ', key: 'noise-epoch', clientId: 'noise-reader-2' },
    },
    {
      id: 'noise-12-crdt-rm',
      triggerTick: 84,
      applied: false,
      description: 'Noise CRDT remove on node-2',
      action: { type: 'CRDT_OP', nodeId: 'node-2', op: 'orset_remove', value: 'noise-tag-a' },
    },
  ];

  const noisySchedule: FaultScheduleItem[] = [
    ...preset.faultSchedule.map((item) => ({
      ...item,
      applied: false,
      action: { ...item.action },
    })),
    ...noiseFaults,
  ];

  const shrinkRes = shrinkCounterexample({
    seed: preset.recommendedSeed,
    maxTicks: preset.recommendedTicks,
    protocolFlags: preset.protocolFlags,
    faultSchedule: noisySchedule,
    targetInvariantId: 'INV_FENCING_ISOLATION',
  });

  assert.equal(shrinkRes.reproduced, true, 'ddmin shrinker must reproduce target violation');
  assert.equal(shrinkRes.targetInvariantId, 'INV_FENCING_ISOLATION');
  assert.ok(shrinkRes.violation !== null, 'Shrinker result must include reproduced violation');
  assert.equal(shrinkRes.originalFaultCount, 22);
  assert.ok(
    shrinkRes.shrunkFaultCount < shrinkRes.originalFaultCount,
    `Expected shrunkFaultCount < ${shrinkRes.originalFaultCount}, got ${shrinkRes.shrunkFaultCount}`
  );
  assert.ok(
    shrinkRes.reductionPercent >= 50,
    `Expected >= 50% fault reduction, got ${shrinkRes.reductionPercent}%`
  );
  assert.equal(shrinkRes.minimalSchedule.length, shrinkRes.shrunkFaultCount);
  assert.equal(
    shrinkRes.recommendedFixFlag,
    'disableFencingTokens',
    `Expected recommendedFixFlag === 'disableFencingTokens', got ${String(shrinkRes.recommendedFixFlag)}`
  );

  // Independently verify minimalSchedule produces exact violation
  const verifyMinEngine = new MultiverseEngine({
    seed: preset.recommendedSeed,
    protocolFlags: preset.protocolFlags,
    faultSchedule: shrinkRes.minimalSchedule,
  });
  const verifyMinSnap = verifyMinEngine.stepTick(shrinkRes.shrunkTicks);
  assert.ok(
    verifyMinSnap.violations.some((v) => v.invariantId === 'INV_FENCING_ISOLATION'),
    'Minimal shrunk trace must independently reproduce INV_FENCING_ISOLATION'
  );

  const durationMs = performance.now() - start;
  return {
    id: 6,
    title: "Zeller's ddmin Counterexample Shrinker",
    durationMs,
    merkleRoot: verifyMinSnap.merkleRoot,
    evidence: `${shrinkRes.originalFaultCount} -> ${shrinkRes.shrunkFaultCount} faults (${shrinkRes.reductionPercent}% reduction, ${shrinkRes.iterations} iters, fix=${shrinkRes.recommendedFixFlag})`,
  };
}

function runProof7CrossShardDeadlockAndCRDT(): ProofReportRow {
  const start = performance.now();
  const safeFlags = {
    ...DEFAULT_SAFE_PROTOCOL_FLAGS,
    enableDeadlockDetector: true,
    enableIdempotencyKeys: true,
    disableWalRecovery: false,
    disableFencingTokens: false,
  };

  const combinedSchedule: FaultScheduleItem[] = [
    // Initial CRDT mutations before partition
    {
      id: 'p7-crdt-1-add-aml',
      triggerTick: 18,
      applied: false,
      description: 'OR-Set add "aml-watch" on node-1',
      action: { type: 'CRDT_OP', nodeId: 'node-1', op: 'orset_add', value: 'aml-watch' },
    },
    {
      id: 'p7-crdt-2-add-sanction',
      triggerTick: 18,
      applied: false,
      description: 'OR-Set add "sanction-hold" on node-3',
      action: { type: 'CRDT_OP', nodeId: 'node-3', op: 'orset_add', value: 'sanction-hold' },
    },
    {
      id: 'p7-crdt-3-inc-n2',
      triggerTick: 18,
      applied: false,
      description: 'PN-Counter +4 on node-2',
      action: { type: 'CRDT_OP', nodeId: 'node-2', op: 'counter_inc', delta: 4 },
    },
    // Opposing cross-shard 2PC deadlock contention (Alpha->Beta vs Beta->Alpha)
    {
      id: 'p7-dl-1-degrade-12',
      triggerTick: 22,
      applied: false,
      description: 'Delay node-1 -> node-2 so T1 locks Alpha first',
      action: { type: 'LINK_DEGRADE', from: 'node-1', to: 'node-2', latencyTicks: 8, jitterTicks: 0 },
    },
    {
      id: 'p7-dl-2-tx-alpha-beta',
      triggerTick: 24,
      applied: false,
      description: 'Start T1: acct-alpha-1 -> acct-beta-1 (35,000)',
      action: {
        type: 'INJECT_TRANSFER',
        fromAccount: 'acct-alpha-1',
        toAccount: 'acct-beta-1',
        amount: 35_000,
      },
    },
    {
      id: 'p7-dl-3-heal-12',
      triggerTick: 25,
      applied: false,
      description: 'Restore node-1 -> node-2 link so T2 locks Beta first',
      action: { type: 'LINK_HEAL', from: 'node-1', to: 'node-2' },
    },
    {
      id: 'p7-dl-4-tx-beta-alpha',
      triggerTick: 26,
      applied: false,
      description: 'Start T2: opposing acct-beta-1 -> acct-alpha-1 (25,000)',
      action: {
        type: 'INJECT_TRANSFER',
        fromAccount: 'acct-beta-1',
        toAccount: 'acct-alpha-1',
        amount: 25_000,
      },
    },
    // Temporary network partition with divergent CRDT mutations on both sides
    {
      id: 'p7-part-1-split',
      triggerTick: 48,
      applied: false,
      description: 'Split {node-1, node-2} | {node-3, node-4, node-5}',
      action: {
        type: 'PARTITION_SPLIT',
        groupA: ['node-1', 'node-2'],
        groupB: ['node-3', 'node-4', 'node-5'],
        asymmetric: false,
      },
    },
    {
      id: 'p7-crdt-4-west-add',
      triggerTick: 52,
      applied: false,
      description: 'West partition OR-Set add "partition-west" on node-1',
      action: { type: 'CRDT_OP', nodeId: 'node-1', op: 'orset_add', value: 'partition-west' },
    },
    {
      id: 'p7-crdt-5-west-inc',
      triggerTick: 52,
      applied: false,
      description: 'West partition PN-Counter +6 on node-1',
      action: { type: 'CRDT_OP', nodeId: 'node-1', op: 'counter_inc', delta: 6 },
    },
    {
      id: 'p7-crdt-6-east-add',
      triggerTick: 56,
      applied: false,
      description: 'East partition OR-Set add "partition-east" on node-4',
      action: { type: 'CRDT_OP', nodeId: 'node-4', op: 'orset_add', value: 'partition-east' },
    },
    {
      id: 'p7-crdt-7-east-dec',
      triggerTick: 56,
      applied: false,
      description: 'East partition PN-Counter -3 on node-4',
      action: { type: 'CRDT_OP', nodeId: 'node-4', op: 'counter_dec', delta: 3 },
    },
    {
      id: 'p7-crdt-8-rm-aml',
      triggerTick: 58,
      applied: false,
      description: 'East partition OR-Set remove "aml-watch" on node-3',
      action: { type: 'CRDT_OP', nodeId: 'node-3', op: 'orset_remove', value: 'aml-watch' },
    },
    // Heal partition and run follow-up transfer
    {
      id: 'p7-part-2-heal',
      triggerTick: 72,
      applied: false,
      description: 'Heal partition for CRDT anti-entropy convergence',
      action: { type: 'PARTITION_HEAL' },
    },
    {
      id: 'p7-tx-3-gamma',
      triggerTick: 82,
      applied: false,
      description: 'Post-heal transfer acct-beta-2 -> acct-gamma-1 (12,500)',
      action: {
        type: 'INJECT_TRANSFER',
        fromAccount: 'acct-beta-2',
        toAccount: 'acct-gamma-1',
        amount: 12_500,
      },
    },
  ];

  const engine = new MultiverseEngine({
    seed: 'chronos-2pc-crdt-proof-07',
    protocolFlags: safeFlags,
    faultSchedule: combinedSchedule,
  });

  const totalTicks = 150;
  let deadlockVictimDetected = false;
  let peakEscrow = 0;

  // Verify initial supply at tick 0
  assert.equal(computeTotalClusterSupply(engine.getCurrentSnapshot()).total, TOTAL_INITIAL_SUPPLY);

  for (let t = 1; t <= totalTicks; t++) {
    const snap = engine.stepTick(1);
    const supply = computeTotalClusterSupply(snap);
    assert.equal(
      supply.total,
      TOTAL_INITIAL_SUPPLY,
      `Monetary supply drift at tick ${t}: got ${supply.total} (liquid=${supply.liquid}, escrow=${supply.escrow})`
    );
    if (supply.escrow > peakEscrow) {
      peakEscrow = supply.escrow;
    }

    for (const tx of Object.values(snap.transactions)) {
      if (tx.abortReason && tx.abortReason.includes('Wait-For cycle')) {
        deadlockVictimDetected = true;
      }
    }
  }

  const finalSnap = engine.getCurrentSnapshot();
  assert.equal(deadlockVictimDetected, true, 'Expected Wait-For DFS detector to resolve a deadlock cycle');
  assert.equal(finalSnap.waitForGraph.length, 0, 'Wait-For Graph must be completely clear after resolution');

  const txList = Object.values(finalSnap.transactions);
  assert.ok(txList.length >= 3, `Expected >= 3 2PC transactions, got ${txList.length}`);
  for (const tx of txList) {
    assert.ok(
      tx.status === 'committed' || tx.status === 'aborted',
      `Transaction ${tx.txId} remained non-terminal: ${tx.status}`
    );
  }
  assert.ok(
    txList.some((tx) => tx.status === 'committed'),
    'At least the winning 2PC transactions must commit'
  );

  // Verify exact CRDT convergence across all 5 active nodes after partition healing
  assert.equal(
    areCRDTsConverged(finalSnap, [...DEFAULT_NODE_IDS]),
    true,
    'All 5 active nodes must converge to identical CRDT state after partition heal'
  );

  const expectedORSet = ['partition-east', 'partition-west', 'sanction-hold'];
  const expectedCounter = 7; // +4 +6 -3 = 7
  for (const nodeId of DEFAULT_NODE_IDS) {
    const crdt = finalSnap.crdtNodes[nodeId]!;
    assert.deepEqual(
      queryORSet(crdt.orSet),
      expectedORSet,
      `OR-Set mismatch on ${nodeId}`
    );
    assert.equal(
      queryPNCounter(crdt.pnCounter),
      expectedCounter,
      `PN-Counter mismatch on ${nodeId}`
    );
  }

  assert.equal(finalSnap.violations.length, 0, 'Expected 0 invariant violations in Proof 7');
  for (const invId of ALL_INVARIANT_IDS) {
    assert.equal(finalSnap.invariantReports[invId].status, 'holding');
  }

  const durationMs = performance.now() - start;
  return {
    id: 7,
    title: '2PC Cross-Shard + Wait-For Deadlock + CRDT Convergence',
    durationMs,
    merkleRoot: finalSnap.merkleRoot,
    evidence: `Wait-For deadlock victim aborted; supply=${TOTAL_INITIAL_SUPPLY} (0 drift, peakEscrow=${peakEscrow}); 5/5 CRDTs converged (ORSet=[${expectedORSet.join(',')}], PN=${expectedCounter})`,
  };
}

function main(): void {
  const suiteStart = performance.now();
  const rows: ProofReportRow[] = [
    runProof1Determinism(),
    runProof2HlcMonotonicity(),
    runProof3MerkleAndCapsule(),
    runProof4RaftQuorumSurvival(),
    runProof5ZombieLeaderVsFencingCure(),
    runProof6DeltaShrinker(),
    runProof7CrossShardDeadlockAndCRDT(),
  ];
  const totalDurationMs = performance.now() - suiteStart;

  console.log('================================================================================');
  console.log(' CHRONOS MULTIVERSE — FORMAL MATHEMATICAL VERIFICATION REPORT');
  console.log('================================================================================');
  for (const row of rows) {
    console.log(
      `[PROOF ${row.id}/7] PASS | ${row.title} | ${row.durationMs.toFixed(2)} ms`
    );
    console.log(`           SHA-256 Merkle Root : ${row.merkleRoot}`);
    console.log(`           Verified Evidence   : ${row.evidence}`);
  }
  console.log('--------------------------------------------------------------------------------');
  console.log(`Total Execution Time: ${totalDurationMs.toFixed(2)} ms`);
  console.log('[PASS] ALL 7 FORMAL MATHEMATICAL PROOFS VERIFIED');
}

main();
