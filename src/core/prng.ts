import type { HexU64, IDeterministicPRNG, PRNGState, PRNGWords } from './types';

const MASK64 = 0xffffffffffffffffn;
const TWO_POW_64 = 0x10000000000000000n;
const INV_TWO_POW_53 = 1 / 9007199254740992; // 2^-53

const FALLBACK_WORDS: readonly [bigint, bigint, bigint, bigint] = [
  0x9e3779b97f4a7c15n,
  0xbf58476d1ce4e5b9n,
  0x94d049bb133111ebn,
  0x243f6a8885a308d3n,
];

function rotl64(x: bigint, k: number): bigint {
  const shift = BigInt(k);
  return ((x << shift) | (x >> (64n - shift))) & MASK64;
}

function splitMix64Next(state: bigint): { nextState: bigint; value: bigint } {
  const nextState = (state + 0x9e3779b97f4a7c15n) & MASK64;
  let z = nextState;
  z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & MASK64;
  z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & MASK64;
  z = (z ^ (z >> 31n)) & MASK64;
  return { nextState, value: z };
}

function hashSeedToU64(seed: string | number): bigint {
  if (
    typeof seed === 'number' &&
    Number.isFinite(seed) &&
    Number.isInteger(seed) &&
    Number.isSafeInteger(seed)
  ) {
    return BigInt.asUintN(64, BigInt(seed));
  }

  const text = String(seed);
  // 64-bit FNV-1a over UTF-16 code units + length mixing
  let hash = 0xcbf29ce484222325n;
  const prime = 0x100000001b3n;

  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i);
    hash ^= BigInt(code & 0xff);
    hash = (hash * prime) & MASK64;
    if (code > 0xff) {
      hash ^= BigInt((code >>> 8) & 0xff);
      hash = (hash * prime) & MASK64;
    }
  }

  hash ^= BigInt(text.length);
  hash = (hash * prime) & MASK64;
  return hash;
}

function u64ToHex(value: bigint): HexU64 {
  return (value & MASK64).toString(16).padStart(16, '0');
}

function parseHexU64(hex: string): bigint {
  if (!/^[0-9a-fA-F]{1,16}$/.test(hex)) {
    throw new Error(`Invalid HexU64 state word: "${hex}"`);
  }
  return BigInt(`0x${hex}`) & MASK64;
}

/**
 * Deterministic 256-bit PRNG backed by xoshiro256** and initialized via SplitMix64.
 * Supports lossless JSON-serializable state snapshots for Copy-on-Write time-travel.
 */
export class DeterministicPRNG implements IDeterministicPRNG {
  private seedStr: string;
  private s: [bigint, bigint, bigint, bigint];
  private drawCount: number;

  constructor(seed: string | number) {
    this.seedStr = String(seed);
    this.drawCount = 0;

    let smState = hashSeedToU64(seed);
    const words: [bigint, bigint, bigint, bigint] = [0n, 0n, 0n, 0n];
    for (let i = 0; i < 4; i++) {
      const step = splitMix64Next(smState);
      smState = step.nextState;
      words[i] = step.value;
    }

    if ((words[0] | words[1] | words[2] | words[3]) === 0n) {
      words[0] = FALLBACK_WORDS[0];
      words[1] = FALLBACK_WORDS[1];
      words[2] = FALLBACK_WORDS[2];
      words[3] = FALLBACK_WORDS[3];
    }

    this.s = words;
  }

  static fromState(state: PRNGState): DeterministicPRNG {
    const instance = new DeterministicPRNG(state.seed);
    instance.restoreState(state);
    return instance;
  }

  cloneState(): PRNGState {
    const words: PRNGWords = [
      u64ToHex(this.s[0]),
      u64ToHex(this.s[1]),
      u64ToHex(this.s[2]),
      u64ToHex(this.s[3]),
    ];
    return {
      seed: this.seedStr,
      words,
      drawCount: this.drawCount,
    };
  }

  restoreState(state: PRNGState): void {
    if (!state || !Array.isArray(state.words) || state.words.length !== 4) {
      throw new Error('Invalid PRNGState: expected 4 hex u64 words');
    }
    const w0 = parseHexU64(state.words[0]);
    const w1 = parseHexU64(state.words[1]);
    const w2 = parseHexU64(state.words[2]);
    const w3 = parseHexU64(state.words[3]);

    if ((w0 | w1 | w2 | w3) === 0n) {
      throw new Error('Invalid PRNGState: xoshiro256** state cannot be all zero');
    }

    this.seedStr = String(state.seed);
    this.s = [w0, w1, w2, w3];
    this.drawCount = Number.isFinite(state.drawCount) ? Math.max(0, Math.floor(state.drawCount)) : 0;
  }

  snapshot(): PRNGState {
    return this.cloneState();
  }

  clone(): DeterministicPRNG {
    return DeterministicPRNG.fromState(this.snapshot());
  }

  nextU64(): bigint {
    const s1 = this.s[1];
    const result = (rotl64((s1 * 5n) & MASK64, 7) * 9n) & MASK64;
    const t = (s1 << 17n) & MASK64;

    this.s[2] ^= this.s[0];
    this.s[3] ^= this.s[1];
    this.s[1] ^= this.s[2];
    this.s[0] ^= this.s[3];

    this.s[2] ^= t;
    this.s[3] = rotl64(this.s[3], 45);

    this.drawCount += 1;
    return result;
  }

  nextFloat(): number {
    return Number(this.nextU64() >> 11n) * INV_TWO_POW_53;
  }

  nextInt(minInclusive: number, maxExclusive: number): number {
    const min = Math.ceil(minInclusive);
    const max = Math.floor(maxExclusive);
    if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || max <= min) {
      throw new RangeError(
        `Invalid nextInt bounds [${minInclusive}, ${maxExclusive}): maxExclusive must exceed minInclusive`
      );
    }

    const span = BigInt(max - min);
    const limit = TWO_POW_64 - (TWO_POW_64 % span);

    let r = this.nextU64();
    while (r >= limit) {
      r = this.nextU64();
    }

    return min + Number(r % span);
  }

  chance(probability: number): boolean {
    if (Number.isNaN(probability) || probability <= 0) {
      return false;
    }
    if (probability >= 1) {
      return true;
    }
    return this.nextFloat() < probability;
  }

  pick<T>(items: readonly T[]): T {
    if (items.length === 0) {
      throw new Error('Cannot pick an item from an empty collection');
    }
    const idx = this.nextInt(0, items.length);
    return items[idx];
  }

  shuffle<T>(items: T[]): T[] {
    const result = [...items];
    for (let i = result.length - 1; i > 0; i--) {
      const j = this.nextInt(0, i + 1);
      const temp = result[i];
      result[i] = result[j];
      result[j] = temp;
    }
    return result;
  }

  gaussianJitter(mean: number, stdDev: number): number {
    if (stdDev === 0) {
      return mean;
    }
    let u1 = this.nextFloat();
    while (u1 <= 1e-16) {
      u1 = this.nextFloat();
    }
    const u2 = this.nextFloat();
    const z0 = Math.sqrt(-2.0 * Math.log(u1)) * Math.cos(2.0 * Math.PI * u2);
    return mean + z0 * stdDev;
  }
}
