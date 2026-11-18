import type {
  ClusterSnapshot,
  ClusterStateDiff,
  DiffSubsystem,
  IMerkleVerifier,
  JsonValue,
  MerkleInclusionProof,
  MerkleNode,
  MerkleProofStep,
  StateDiffEntry,
} from './types';

// Standard SHA-256 round constants K[0..63]
const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

const SHA256_H0 = new Uint32Array([
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
]);

const SHARED_TEXT_ENCODER = typeof TextEncoder !== 'undefined' ? new TextEncoder() : null;
const SHA256_W = new Uint32Array(64);
const HEX64_REGEX = /^[0-9a-f]{64}$/;

function encodeUtf8Bytes(input: string): Uint8Array {
  if (SHARED_TEXT_ENCODER !== null) {
    return SHARED_TEXT_ENCODER.encode(input);
  }
  const bytes: number[] = [];
  for (let i = 0; i < input.length; i++) {
    let code = input.charCodeAt(i);
    if (code < 0x80) {
      bytes.push(code);
    } else if (code < 0x800) {
      bytes.push(0xc0 | (code >> 6), 0x80 | (code & 0x3f));
    } else if (code >= 0xd800 && code <= 0xdbff && i + 1 < input.length) {
      const low = input.charCodeAt(i + 1);
      if (low >= 0xdc00 && low <= 0xdfff) {
        code = 0x10000 + (((code - 0xd800) << 10) | (low - 0xdc00));
        i += 1;
        bytes.push(
          0xf0 | (code >> 18),
          0x80 | ((code >> 12) & 0x3f),
          0x80 | ((code >> 6) & 0x3f),
          0x80 | (code & 0x3f)
        );
      } else {
        bytes.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 0x3f), 0x80 | (code & 0x3f));
      }
    } else {
      bytes.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 0x3f), 0x80 | (code & 0x3f));
    }
  }
  return new Uint8Array(bytes);
}

/**
 * Pure synchronous SHA-256 digest returning 64 lowercase hexadecimal characters.
 * Works identically in Node.js and browser environments without async WebCrypto.
 */
export function sha256Hex(input: string): string {
  const bytes = encodeUtf8Bytes(input);
  const byteLen = bytes.length;

  // Total length with 0x80 byte + 8-byte bit length must be a multiple of 64
  const paddedLen = Math.ceil((byteLen + 9) / 64) * 64;
  const padded = new Uint8Array(paddedLen);
  padded.set(bytes, 0);
  padded[byteLen] = 0x80;

  const bitLen = byteLen * 8;
  const highBits = Math.floor(bitLen / 0x100000000);
  const lowBits = bitLen >>> 0;
  const view = new DataView(padded.buffer);
  view.setUint32(paddedLen - 8, highBits, false);
  view.setUint32(paddedLen - 4, lowBits, false);

  let h0 = SHA256_H0[0];
  let h1 = SHA256_H0[1];
  let h2 = SHA256_H0[2];
  let h3 = SHA256_H0[3];
  let h4 = SHA256_H0[4];
  let h5 = SHA256_H0[5];
  let h6 = SHA256_H0[6];
  let h7 = SHA256_H0[7];

  const w = SHA256_W;
  const k = SHA256_K;

  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i++) {
      w[i] = view.getUint32(offset + i * 4, false);
    }

    for (let i = 16; i < 64; i++) {
      const w15 = w[i - 15];
      const w2 = w[i - 2];
      const s0 = ((w15 >>> 7) | (w15 << 25)) ^ ((w15 >>> 18) | (w15 << 14)) ^ (w15 >>> 3);
      const s1 = ((w2 >>> 17) | (w2 << 15)) ^ ((w2 >>> 19) | (w2 << 13)) ^ (w2 >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }

    let a = h0;
    let b = h1;
    let c = h2;
    let d = h3;
    let e = h4;
    let f = h5;
    let g = h6;
    let h = h7;

    for (let i = 0; i < 64; i++) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const temp1 = (h + S1 + ch + k[i] + w[i]) >>> 0;
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const temp2 = (S0 + maj) >>> 0;

      h = g;
      g = f;
      f = e;
      e = (d + temp1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (temp1 + temp2) >>> 0;
    }

    h0 = (h0 + a) >>> 0;
    h1 = (h1 + b) >>> 0;
    h2 = (h2 + c) >>> 0;
    h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0;
    h5 = (h5 + f) >>> 0;
    h6 = (h6 + g) >>> 0;
    h7 = (h7 + h) >>> 0;
  }

  return (
    h0.toString(16).padStart(8, '0') +
    h1.toString(16).padStart(8, '0') +
    h2.toString(16).padStart(8, '0') +
    h3.toString(16).padStart(8, '0') +
    h4.toString(16).padStart(8, '0') +
    h5.toString(16).padStart(8, '0') +
    h6.toString(16).padStart(8, '0') +
    h7.toString(16).padStart(8, '0')
  );
}

function compareAscii(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * Deterministic canonical JSON serializer with lexicographically sorted object keys.
 */
export function canonicalStringify(value: unknown): string {
  if (value === null || value === undefined) {
    return 'null';
  }
  if (typeof value === 'boolean') {
    return value ? 'true' : 'false';
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      return 'null';
    }
    return Object.is(value, -0) ? '0' : JSON.stringify(value);
  }
  if (typeof value === 'bigint') {
    return JSON.stringify(value.toString());
  }
  if (typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    const parts: string[] = new Array(value.length);
    for (let i = 0; i < value.length; i++) {
      const item = value[i];
      parts[i] = item === undefined ? 'null' : canonicalStringify(item);
    }
    return `[${parts.join(',')}]`;
  }
  if (value instanceof Date) {
    return JSON.stringify(value.toISOString());
  }
  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record).sort(compareAscii);
    const parts: string[] = [];
    for (const key of keys) {
      const prop = record[key];
      if (prop === undefined || typeof prop === 'function' || typeof prop === 'symbol') {
        continue;
      }
      parts.push(`${JSON.stringify(key)}:${canonicalStringify(prop)}`);
    }
    return `{${parts.join(',')}}`;
  }
  return 'null';
}

function toJsonValue(value: unknown): JsonValue {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? (Object.is(value, -0) ? 0 : value) : null;
  }
  if (typeof value === 'bigint') {
    return value.toString();
  }
  if (Array.isArray(value)) {
    return value.map((item) => toJsonValue(item));
  }
  if (typeof value === 'object') {
    const obj = value as Record<string, unknown>;
    const out: Record<string, JsonValue> = {};
    for (const key of Object.keys(obj).sort(compareAscii)) {
      const prop = obj[key];
      if (prop !== undefined && typeof prop !== 'function' && typeof prop !== 'symbol') {
        out[key] = toJsonValue(prop);
      }
    }
    return out;
  }
  return null;
}

function hashInternal(leftHash: string, rightHash: string): string {
  return sha256Hex(`node:${leftHash}|${rightHash}`);
}

function createLeaf(label: string, path: string, value: unknown): MerkleNode {
  const serialized = canonicalStringify(value);
  const leafValueHash = sha256Hex(serialized);
  const hash = sha256Hex(`leaf:${path}:${leafValueHash}`);
  return {
    hash,
    label,
    path,
    kind: 'leaf',
    leafValueHash,
    byteSize: serialized.length,
  };
}

function buildBinarySubtree(
  label: string,
  path: string,
  kind: 'root' | 'branch',
  children: MerkleNode[]
): MerkleNode {
  if (children.length === 0) {
    return createLeaf(label, path, {});
  }
  if (children.length === 1) {
    const only = children[0];
    return {
      hash: only.hash,
      label,
      path,
      kind,
      children: [only],
      byteSize: only.byteSize,
    };
  }

  let layer: MerkleNode[] = children;
  let level = 0;

  while (layer.length > 2) {
    const nextLayer: MerkleNode[] = [];
    for (let i = 0; i < layer.length; i += 2) {
      if (i + 1 < layer.length) {
        const left = layer[i];
        const right = layer[i + 1];
        nextLayer.push({
          hash: hashInternal(left.hash, right.hash),
          label: `${label}[${level}:${i >> 1}]`,
          path: `${path}.__pair_${level}_${i >> 1}`,
          kind: 'branch',
          children: [left, right],
          byteSize: (left.byteSize ?? 0) + (right.byteSize ?? 0),
        });
      } else {
        nextLayer.push(layer[i]);
      }
    }
    layer = nextLayer;
    level += 1;
  }

  const left = layer[0];
  const right = layer[1];
  return {
    hash: hashInternal(left.hash, right.hash),
    label,
    path,
    kind,
    children: [left, right],
    byteSize: (left.byteSize ?? 0) + (right.byteSize ?? 0),
  };
}

function buildRecordBranch(label: string, path: string, record: Record<string, unknown>): MerkleNode {
  const keys = Object.keys(record).sort(compareAscii);
  if (keys.length === 0) {
    return createLeaf(label, path, {});
  }
  const leaves = keys.map((key) => createLeaf(key, `${path}.${key}`, record[key]));
  return buildBinarySubtree(label, path, 'branch', leaves);
}

function findNodeTrail(
  node: MerkleNode,
  predicate: (candidate: MerkleNode) => boolean
): MerkleNode[] | null {
  if (!node.children || node.children.length === 0) {
    return predicate(node) ? [node] : null;
  }
  for (const child of node.children) {
    const trail = findNodeTrail(child, predicate);
    if (trail !== null) {
      return [node, ...trail];
    }
  }
  return predicate(node) ? [node] : null;
}

/**
 * Canonical Merkle state verifier & differential state comparator.
 * Computes deterministic binary Merkle trees excluding `merkleRoot` and `merkleTree`.
 */
export class MerkleVerifier implements IMerkleVerifier {
  computeSnapshotMerkleTree(snapshot: ClusterSnapshot): MerkleNode {
    const networkLeaves: MerkleNode[] = [
      createLeaf('nodeIds', 'network.nodeIds', snapshot.network.nodeIds),
      createLeaf('partitionGroups', 'network.partitionGroups', snapshot.network.partitionGroups),
      createLeaf('crashedNodes', 'network.crashedNodes', snapshot.network.crashedNodes),
      createLeaf('pausedNodes', 'network.pausedNodes', snapshot.network.pausedNodes),
      createLeaf('links', 'network.links', snapshot.network.links),
      createLeaf('packetsInFlight', 'network.packetsInFlight', snapshot.network.packetsInFlight),
      createLeaf('packetHistory', 'network.packetHistory', snapshot.network.packetHistory),
      createLeaf('counters', 'network.counters', {
        totalPacketsSent: snapshot.network.totalPacketsSent,
        totalPacketsDelivered: snapshot.network.totalPacketsDelivered,
        totalPacketsDropped: snapshot.network.totalPacketsDropped,
        totalPacketsDuplicated: snapshot.network.totalPacketsDuplicated,
        totalPacketsCorrupted: snapshot.network.totalPacketsCorrupted,
      }),
    ];

    const subtrees: MerkleNode[] = [
      createLeaf('prng', 'prng', snapshot.prng),
      createLeaf('protocolFlags', 'protocolFlags', snapshot.protocolFlags),
      buildRecordBranch('clocks', 'clocks', snapshot.clocks),
      buildBinarySubtree('network', 'network', 'branch', networkLeaves),
      buildRecordBranch('raftNodes', 'raftNodes', snapshot.raftNodes),
      buildRecordBranch('shards', 'shards', snapshot.shards),
      buildRecordBranch('transactions', 'transactions', snapshot.transactions),
      createLeaf('waitForGraph', 'waitForGraph', snapshot.waitForGraph),
      buildRecordBranch('crdtNodes', 'crdtNodes', snapshot.crdtNodes),
      createLeaf('pendingEvents', 'pendingEvents', snapshot.pendingEvents),
      createLeaf('faultSchedule', 'faultSchedule', snapshot.faultSchedule),
      createLeaf(
        'linearizabilityHistory',
        'linearizabilityHistory',
        snapshot.linearizabilityHistory
      ),
      buildRecordBranch('invariantReports', 'invariantReports', snapshot.invariantReports),
      createLeaf('violations', 'violations', snapshot.violations),
    ];

    return buildBinarySubtree('root', 'root', 'root', subtrees);
  }

  computeSnapshotRoot(snapshot: ClusterSnapshot): string {
    return this.computeSnapshotMerkleTree(snapshot).hash;
  }

  generateInclusionProof(tree: MerkleNode, targetPath: string): MerkleInclusionProof | null {
    if (!targetPath) {
      return null;
    }

    // 1. Exact path match on leaf first, then any node
    let trail =
      findNodeTrail(tree, (n) => n.kind === 'leaf' && n.path === targetPath) ??
      findNodeTrail(tree, (n) => n.path === targetPath);

    // 2. Leaf whose path is a strict prefix of targetPath (e.g., querying a field inside a leaf)
    if (trail === null) {
      trail = findNodeTrail(
        tree,
        (n) => n.kind === 'leaf' && targetPath.startsWith(`${n.path}.`)
      );
    }

    // 3. First leaf under targetPath subtree prefix
    if (trail === null) {
      trail = findNodeTrail(
        tree,
        (n) => n.kind === 'leaf' && n.path.startsWith(`${targetPath}.`)
      );
    }

    if (trail === null || trail.length === 0) {
      return null;
    }

    const targetNode = trail[trail.length - 1];
    const steps: MerkleProofStep[] = [];

    for (let i = trail.length - 1; i > 0; i--) {
      const current = trail[i];
      const parent = trail[i - 1];
      const children = parent.children ?? [];
      if (children.length === 1) {
        // Pass-through single-child wrapper; hashes match directly
        continue;
      }
      if (children.length === 2) {
        const [left, right] = children;
        if (left === current || left.path === current.path) {
          steps.push({
            siblingHash: right.hash,
            position: 'right',
            label: right.label,
          });
        } else {
          steps.push({
            siblingHash: left.hash,
            position: 'left',
            label: left.label,
          });
        }
      }
    }

    const proof: MerkleInclusionProof = {
      rootHash: tree.hash,
      targetPath: targetNode.path,
      leafHash: targetNode.hash,
      steps,
      verified: false,
    };

    proof.verified = this.verifyInclusionProof(proof);
    return proof;
  }

  verifyInclusionProof(proof: MerkleInclusionProof): boolean {
    if (
      !proof ||
      !HEX64_REGEX.test(proof.rootHash) ||
      !HEX64_REGEX.test(proof.leafHash) ||
      !Array.isArray(proof.steps)
    ) {
      return false;
    }

    let currentHash = proof.leafHash;
    for (const step of proof.steps) {
      if (!step || !HEX64_REGEX.test(step.siblingHash)) {
        return false;
      }
      if (step.position === 'left') {
        currentHash = hashInternal(step.siblingHash, currentHash);
      } else if (step.position === 'right') {
        currentHash = hashInternal(currentHash, step.siblingHash);
      } else {
        return false;
      }
    }

    return currentHash === proof.rootHash;
  }

  diffSnapshots(base: ClusterSnapshot, target: ClusterSnapshot): ClusterStateDiff {
    const baseMerkleRoot = this.computeSnapshotRoot(base);
    const targetMerkleRoot = this.computeSnapshotRoot(target);
    const entries: StateDiffEntry[] = [];

    const pushDiff = (
      path: string,
      subsystem: DiffSubsystem,
      beforeVal: unknown,
      afterVal: unknown,
      labelOverride?: string
    ): void => {
      const hasBefore = beforeVal !== undefined;
      const hasAfter = afterVal !== undefined;

      if (!hasBefore && !hasAfter) {
        return;
      }
      if (!hasBefore && hasAfter) {
        const afterSer = canonicalStringify(afterVal);
        entries.push({
          path,
          subsystem,
          kind: 'added',
          afterHash: sha256Hex(afterSer),
          afterValue: toJsonValue(afterVal),
          summary: `Added ${labelOverride ?? path}`,
        });
        return;
      }
      if (hasBefore && !hasAfter) {
        const beforeSer = canonicalStringify(beforeVal);
        entries.push({
          path,
          subsystem,
          kind: 'removed',
          beforeHash: sha256Hex(beforeSer),
          beforeValue: toJsonValue(beforeVal),
          summary: `Removed ${labelOverride ?? path}`,
        });
        return;
      }

      const beforeSer = canonicalStringify(beforeVal);
      const afterSer = canonicalStringify(afterVal);
      if (beforeSer !== afterSer) {
        entries.push({
          path,
          subsystem,
          kind: 'modified',
          beforeHash: sha256Hex(beforeSer),
          afterHash: sha256Hex(afterSer),
          beforeValue: toJsonValue(beforeVal),
          afterValue: toJsonValue(afterVal),
          summary: `Modified ${labelOverride ?? path}`,
        });
      }
    };

    const diffRecord = (
      prefix: string,
      subsystem: DiffSubsystem,
      beforeRec: Record<string, unknown>,
      afterRec: Record<string, unknown>,
      onBothChanged?: (key: string, bVal: unknown, aVal: unknown) => void
    ): void => {
      const keys = Array.from(
        new Set<string>([...Object.keys(beforeRec), ...Object.keys(afterRec)])
      ).sort(compareAscii);

      for (const key of keys) {
        const bVal = beforeRec[key];
        const aVal = afterRec[key];
        if (bVal === undefined || aVal === undefined) {
          pushDiff(`${prefix}.${key}`, subsystem, bVal, aVal);
        } else if (canonicalStringify(bVal) !== canonicalStringify(aVal)) {
          if (onBothChanged) {
            onBothChanged(key, bVal, aVal);
          } else {
            pushDiff(`${prefix}.${key}`, subsystem, bVal, aVal);
          }
        }
      }
    };

    // 1. PRNG & Protocol Flags
    pushDiff('prng', 'prng', base.prng, target.prng);
    diffRecord('protocolFlags', 'raft', base.protocolFlags as unknown as Record<string, unknown>, target.protocolFlags as unknown as Record<string, unknown>);

    // 2. Clocks
    diffRecord('clocks', 'clocks', base.clocks, target.clocks);

    // 3. Network
    pushDiff('network.nodeIds', 'network', base.network.nodeIds, target.network.nodeIds);
    pushDiff(
      'network.partitionGroups',
      'network',
      base.network.partitionGroups,
      target.network.partitionGroups
    );
    diffRecord(
      'network.crashedNodes',
      'network',
      base.network.crashedNodes,
      target.network.crashedNodes
    );
    diffRecord(
      'network.pausedNodes',
      'network',
      base.network.pausedNodes,
      target.network.pausedNodes
    );
    diffRecord('network.links', 'network', base.network.links, target.network.links);
    pushDiff(
      'network.packetsInFlight',
      'network',
      base.network.packetsInFlight,
      target.network.packetsInFlight
    );
    pushDiff(
      'network.packetHistory',
      'network',
      base.network.packetHistory,
      target.network.packetHistory
    );
    pushDiff(
      'network.counters',
      'network',
      {
        totalPacketsSent: base.network.totalPacketsSent,
        totalPacketsDelivered: base.network.totalPacketsDelivered,
        totalPacketsDropped: base.network.totalPacketsDropped,
        totalPacketsDuplicated: base.network.totalPacketsDuplicated,
        totalPacketsCorrupted: base.network.totalPacketsCorrupted,
      },
      {
        totalPacketsSent: target.network.totalPacketsSent,
        totalPacketsDelivered: target.network.totalPacketsDelivered,
        totalPacketsDropped: target.network.totalPacketsDropped,
        totalPacketsDuplicated: target.network.totalPacketsDuplicated,
        totalPacketsCorrupted: target.network.totalPacketsCorrupted,
      }
    );

    // 4. Raft Nodes (field-level diff for changed nodes)
    diffRecord('raftNodes', 'raft', base.raftNodes, target.raftNodes, (nodeId, bNode, aNode) => {
      diffRecord(
        `raftNodes.${nodeId}`,
        'raft',
        bNode as Record<string, unknown>,
        aNode as Record<string, unknown>
      );
    });

    // 5. Shards (field-level diff for changed shards)
    diffRecord('shards', 'shards', base.shards, target.shards, (shardId, bShard, aShard) => {
      diffRecord(
        `shards.${shardId}`,
        'shards',
        bShard as Record<string, unknown>,
        aShard as Record<string, unknown>
      );
    });

    // 6. Transactions & Wait-For Graph
    diffRecord('transactions', 'transactions', base.transactions, target.transactions);
    pushDiff('waitForGraph', 'transactions', base.waitForGraph, target.waitForGraph);

    // 7. CRDT Nodes
    diffRecord('crdtNodes', 'crdt', base.crdtNodes, target.crdtNodes);

    // 8. Events & Fault Schedule
    pushDiff('pendingEvents', 'events', base.pendingEvents, target.pendingEvents);
    pushDiff('faultSchedule', 'events', base.faultSchedule, target.faultSchedule);

    // 9. Verification & Invariants
    pushDiff(
      'linearizabilityHistory',
      'invariants',
      base.linearizabilityHistory,
      target.linearizabilityHistory
    );
    diffRecord(
      'invariantReports',
      'invariants',
      base.invariantReports,
      target.invariantReports
    );
    pushDiff('violations', 'invariants', base.violations, target.violations);

    let added = 0;
    let removed = 0;
    let modified = 0;
    for (const entry of entries) {
      if (entry.kind === 'added') added += 1;
      else if (entry.kind === 'removed') removed += 1;
      else modified += 1;
    }

    return {
      baseBranchId: base.branchId,
      baseTick: base.tick,
      baseMerkleRoot,
      targetBranchId: target.branchId,
      targetTick: target.tick,
      targetMerkleRoot,
      identical: baseMerkleRoot === targetMerkleRoot && entries.length === 0,
      entries,
      summaryCounts: {
        added,
        removed,
        modified,
      },
    };
  }
}

export const merkleVerifier = new MerkleVerifier();
