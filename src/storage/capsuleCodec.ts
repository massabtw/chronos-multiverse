/**
 * Chronos Multiverse — Deterministic Replay Capsule Codec & IEEE 802.3 CRC32
 *
 * Pure TypeScript implementation (Node.js & Browser compatible) providing
 * canonical JSON serialization and IEEE 802.3 CRC32 integrity verification
 * for exportable deterministic multiverse replay capsules.
 */

import type {
  ChronosCapsule,
  FaultAction,
  FaultScheduleItem,
  InvariantId,
  ProtocolFlags,
} from '../core/types';

const CRC32_POLYNOMIAL = 0xedb88320;

const CRC32_TABLE: Uint32Array = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let crc = i;
    for (let bit = 0; bit < 8; bit++) {
      crc = (crc & 1) !== 0 ? (CRC32_POLYNOMIAL ^ (crc >>> 1)) : (crc >>> 1);
    }
    table[i] = crc >>> 0;
  }
  return table;
})();

const TEXT_ENCODER = new TextEncoder();

const REQUIRED_PROTOCOL_FLAGS: readonly (keyof ProtocolFlags)[] = [
  'allowSplitBrainVoting',
  'disableFencingTokens',
  'disableWalRecovery',
  'allowNonAtomicTransfer',
  'allowOutOfOrderApply',
  'disable2PCDurableLog',
  'allowStaleRead',
  'enablePreVote',
  'enableIdempotencyKeys',
  'enableDeadlockDetector',
];

const VALID_INVARIANT_IDS: ReadonlySet<string> = new Set<InvariantId>([
  'INV_ELECTION_SAFETY',
  'INV_LOG_MATCHING',
  'INV_MONETARY_CONSERVATION',
  'INV_FENCING_ISOLATION',
  'INV_LINEARIZABILITY',
  'INV_DEADLOCK_FREEDOM',
]);

const VALID_FAULT_ACTION_TYPES: ReadonlySet<FaultAction['type']> = new Set<FaultAction['type']>([
  'PARTITION_ISOLATE',
  'PARTITION_SPLIT',
  'PARTITION_HEAL',
  'LINK_DEGRADE',
  'LINK_HEAL',
  'NODE_CRASH',
  'NODE_RECOVER',
  'NODE_PAUSE',
  'NODE_RESUME',
  'CLOCK_SKEW',
  'CLOCK_RESET',
  'ENABLE_PROTOCOL_FLAG',
  'DROP_INFLIGHT_PACKET',
  'INJECT_TRANSFER',
  'CLIENT_RAFT_WRITE',
  'CLIENT_RAFT_READ',
  'CRDT_OP',
]);

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * Computes an IEEE 802.3 CRC32 checksum over UTF-8 encoded text, returned as an
 * 8-character lowercase hexadecimal string.
 */
export function computeCRC32Hex(text: string): string {
  const bytes = TEXT_ENCODER.encode(text);
  let crc = 0xffffffff;
  for (let i = 0; i < bytes.length; i++) {
    const byte = bytes[i] ?? 0;
    const tableEntry = CRC32_TABLE[(crc ^ byte) & 0xff] ?? 0;
    crc = (tableEntry ^ (crc >>> 8)) >>> 0;
  }
  const finalized = (crc ^ 0xffffffff) >>> 0;
  return finalized.toString(16).padStart(8, '0');
}

/**
 * Deterministically serializes arbitrary JSON-compatible values with
 * lexicographically sorted object keys so whitespace or key-order changes
 * never alter the canonical capsule digest.
 */
export function canonicalCapsuleStringify(value: unknown): string {
  if (value === null) {
    return 'null';
  }
  if (typeof value === 'boolean' || typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? JSON.stringify(value) : 'null';
  }
  if (Array.isArray(value)) {
    const parts: string[] = [];
    for (let i = 0; i < value.length; i++) {
      const item = value[i];
      if (item === undefined || typeof item === 'function' || typeof item === 'symbol') {
        parts.push('null');
      } else {
        parts.push(canonicalCapsuleStringify(item));
      }
    }
    return `[${parts.join(',')}]`;
  }
  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const sortedKeys = Object.keys(record).sort();
    const entries: string[] = [];
    for (let i = 0; i < sortedKeys.length; i++) {
      const key = sortedKeys[i];
      if (key === undefined) continue;
      const fieldValue = record[key];
      if (
        fieldValue === undefined ||
        typeof fieldValue === 'function' ||
        typeof fieldValue === 'symbol'
      ) {
        continue;
      }
      entries.push(`${JSON.stringify(key)}:${canonicalCapsuleStringify(fieldValue)}`);
    }
    return `{${entries.join(',')}}`;
  }
  return 'null';
}

function validateProtocolFlags(raw: unknown): string | null {
  if (!isPlainRecord(raw)) {
    return 'protocolFlags must be an object.';
  }
  for (let i = 0; i < REQUIRED_PROTOCOL_FLAGS.length; i++) {
    const flag = REQUIRED_PROTOCOL_FLAGS[i];
    if (flag === undefined) continue;
    if (typeof raw[flag] !== 'boolean') {
      return `protocolFlags.${flag} must be a boolean.`;
    }
  }
  return null;
}

function extractProtocolFlags(raw: Record<string, unknown>): ProtocolFlags {
  return {
    allowSplitBrainVoting: Boolean(raw.allowSplitBrainVoting),
    disableFencingTokens: Boolean(raw.disableFencingTokens),
    disableWalRecovery: Boolean(raw.disableWalRecovery),
    allowNonAtomicTransfer: Boolean(raw.allowNonAtomicTransfer),
    allowOutOfOrderApply: Boolean(raw.allowOutOfOrderApply),
    disable2PCDurableLog: Boolean(raw.disable2PCDurableLog),
    allowStaleRead: Boolean(raw.allowStaleRead),
    enablePreVote: Boolean(raw.enablePreVote),
    enableIdempotencyKeys: Boolean(raw.enableIdempotencyKeys),
    enableDeadlockDetector: Boolean(raw.enableDeadlockDetector),
  };
}

function validateFaultScheduleItem(item: unknown, index: number): string | null {
  if (!isPlainRecord(item)) {
    return `faultSchedule[${index}] must be an object.`;
  }
  if (typeof item.id !== 'string' || item.id.length === 0) {
    return `faultSchedule[${index}].id must be a non-empty string.`;
  }
  if (typeof item.triggerTick !== 'number' || !Number.isFinite(item.triggerTick) || item.triggerTick < 0) {
    return `faultSchedule[${index}].triggerTick must be a non-negative finite number.`;
  }
  if (typeof item.applied !== 'boolean') {
    return `faultSchedule[${index}].applied must be a boolean.`;
  }
  if (item.appliedTick !== undefined && (typeof item.appliedTick !== 'number' || !Number.isFinite(item.appliedTick))) {
    return `faultSchedule[${index}].appliedTick must be a finite number when present.`;
  }
  if (typeof item.description !== 'string') {
    return `faultSchedule[${index}].description must be a string.`;
  }
  if (!isPlainRecord(item.action) || typeof item.action.type !== 'string') {
    return `faultSchedule[${index}].action must be an object with a string type.`;
  }
  if (!VALID_FAULT_ACTION_TYPES.has(item.action.type as FaultAction['type'])) {
    return `faultSchedule[${index}].action.type "${item.action.type}" is not supported.`;
  }
  return null;
}

function validateCapsuleFields(parsed: Record<string, unknown>): string | null {
  if (parsed.schemaVersion !== '1.0.0') {
    return `Unsupported schemaVersion: expected "1.0.0", received ${String(parsed.schemaVersion)}.`;
  }
  if (typeof parsed.capsuleId !== 'string' || parsed.capsuleId.trim().length === 0) {
    return 'capsuleId must be a non-empty string.';
  }
  if (typeof parsed.title !== 'string') {
    return 'title must be a string.';
  }
  if (typeof parsed.description !== 'string') {
    return 'description must be a string.';
  }
  if (typeof parsed.createdAtIso !== 'string' || parsed.createdAtIso.trim().length === 0) {
    return 'createdAtIso must be a non-empty string.';
  }
  if (typeof parsed.seed !== 'string' || parsed.seed.length === 0) {
    return 'seed must be a non-empty string.';
  }
  if (
    typeof parsed.targetTicks !== 'number' ||
    !Number.isInteger(parsed.targetTicks) ||
    parsed.targetTicks < 0
  ) {
    return 'targetTicks must be a non-negative integer.';
  }
  if (typeof parsed.crc32 !== 'string' || !/^[0-9a-fA-F]{8}$/.test(parsed.crc32)) {
    return 'crc32 must be an 8-character hexadecimal string.';
  }

  const flagsError = validateProtocolFlags(parsed.protocolFlags);
  if (flagsError !== null) {
    return flagsError;
  }

  if (!Array.isArray(parsed.faultSchedule)) {
    return 'faultSchedule must be an array.';
  }
  for (let i = 0; i < parsed.faultSchedule.length; i++) {
    const itemError = validateFaultScheduleItem(parsed.faultSchedule[i], i);
    if (itemError !== null) {
      return itemError;
    }
  }

  if (
    parsed.initialBalancePerAccount !== undefined &&
    (typeof parsed.initialBalancePerAccount !== 'number' ||
      !Number.isFinite(parsed.initialBalancePerAccount) ||
      parsed.initialBalancePerAccount <= 0)
  ) {
    return 'initialBalancePerAccount must be a positive finite number when specified.';
  }
  if (parsed.presetId !== undefined && typeof parsed.presetId !== 'string') {
    return 'presetId must be a string when specified.';
  }
  if (parsed.expectedViolations !== undefined) {
    if (!Array.isArray(parsed.expectedViolations)) {
      return 'expectedViolations must be an array when specified.';
    }
    for (let i = 0; i < parsed.expectedViolations.length; i++) {
      const inv = parsed.expectedViolations[i];
      if (typeof inv !== 'string' || !VALID_INVARIANT_IDS.has(inv)) {
        return `expectedViolations[${i}] is not a valid InvariantId.`;
      }
    }
  }
  if (
    parsed.expectedFinalMerkleRoot !== undefined &&
    typeof parsed.expectedFinalMerkleRoot !== 'string'
  ) {
    return 'expectedFinalMerkleRoot must be a string when specified.';
  }

  return null;
}

/**
 * Encodes a Chronos replay capsule into formatted JSON with an embedded
 * IEEE 802.3 CRC32 checksum computed over the canonical payload (excluding `crc32`).
 */
export function encodeCapsule(capsuleWithoutCrc: Omit<ChronosCapsule, 'crc32'>): string {
  const payloadCopy: Record<string, unknown> = {};
  const sourceRecord = capsuleWithoutCrc as unknown as Record<string, unknown>;
  const keys = Object.keys(sourceRecord).sort();
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    if (key === undefined || key === 'crc32') continue;
    const val = sourceRecord[key];
    if (val !== undefined) {
      payloadCopy[key] = val;
    }
  }

  const canonical = canonicalCapsuleStringify(payloadCopy);
  const crc32 = computeCRC32Hex(canonical);

  const encoded: ChronosCapsule = {
    ...(capsuleWithoutCrc as ChronosCapsule),
    crc32,
  };
  return JSON.stringify(encoded, null, 2);
}

/**
 * Decodes and validates a Chronos replay capsule JSON string, verifying both
 * structural schema requirements and exact IEEE 802.3 CRC32 integrity.
 */
export function decodeCapsule(jsonText: string): {
  valid: boolean;
  capsule?: ChronosCapsule;
  error?: string;
} {
  if (typeof jsonText !== 'string' || jsonText.trim().length === 0) {
    return { valid: false, error: 'Capsule JSON input is empty.' };
  }

  let parsedUnknown: unknown;
  try {
    parsedUnknown = JSON.parse(jsonText) as unknown;
  } catch (err: unknown) {
    const message = err instanceof Error ? err.message : 'Unknown JSON parse failure';
    return { valid: false, error: `Invalid capsule JSON: ${message}` };
  }

  if (!isPlainRecord(parsedUnknown)) {
    return { valid: false, error: 'Capsule root value must be a JSON object.' };
  }

  const validationError = validateCapsuleFields(parsedUnknown);
  if (validationError !== null) {
    return { valid: false, error: validationError };
  }

  const payloadWithoutCrc: Record<string, unknown> = {};
  const keys = Object.keys(parsedUnknown).sort();
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    if (key === undefined || key === 'crc32') continue;
    const val = parsedUnknown[key];
    if (val !== undefined) {
      payloadWithoutCrc[key] = val;
    }
  }

  const expectedCrc = computeCRC32Hex(canonicalCapsuleStringify(payloadWithoutCrc));
  const actualCrc = String(parsedUnknown.crc32).toLowerCase();

  if (actualCrc !== expectedCrc) {
    return {
      valid: false,
      error: `CRC32 checksum mismatch: expected ${expectedCrc}, got ${actualCrc}.`,
    };
  }

  const protocolFlagsRecord = parsedUnknown.protocolFlags as Record<string, unknown>;
  const faultScheduleRaw = parsedUnknown.faultSchedule as FaultScheduleItem[];

  const normalizedCapsule: ChronosCapsule = {
    schemaVersion: '1.0.0',
    capsuleId: parsedUnknown.capsuleId as string,
    title: parsedUnknown.title as string,
    description: parsedUnknown.description as string,
    createdAtIso: parsedUnknown.createdAtIso as string,
    seed: parsedUnknown.seed as string,
    targetTicks: parsedUnknown.targetTicks as number,
    crc32: actualCrc,
    protocolFlags: extractProtocolFlags(protocolFlagsRecord),
    faultSchedule: faultScheduleRaw,
    ...(parsedUnknown.initialBalancePerAccount !== undefined
      ? { initialBalancePerAccount: parsedUnknown.initialBalancePerAccount as number }
      : {}),
    ...(parsedUnknown.presetId !== undefined ? { presetId: parsedUnknown.presetId as string } : {}),
    ...(parsedUnknown.expectedViolations !== undefined
      ? { expectedViolations: parsedUnknown.expectedViolations as InvariantId[] }
      : {}),
    ...(parsedUnknown.expectedFinalMerkleRoot !== undefined
      ? { expectedFinalMerkleRoot: parsedUnknown.expectedFinalMerkleRoot as string }
      : {}),
  };

  return { valid: true, capsule: normalizedCapsule };
}
