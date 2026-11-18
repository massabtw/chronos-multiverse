# Chronos Multiverse

**Deterministic Distributed Systems Multiverse Engine, Causal Time-Travel Debugger & Formal TLA+ Invariant Prover**  
*Motor Determinístico de Sistemas Distribuídos em Multiverso, Depurador Causal de Viagem no Tempo & Provador Formal de Invariantes TLA+*

---

> **English & Português (PT-BR)** — Complete technical specification and operational guide for **Chronos Multiverse**, a pure-TypeScript deterministic simulation and formal verification studio running identically in Node.js (`npx tsx`) and the browser (Next.js 14).
>
> *Especificação técnica completa e guia operacional do **Chronos Multiverse**, um estúdio determinístico de simulação e verificação formal em TypeScript puro que executa de forma bit-a-bit idêntica no Node.js (`npx tsx`) e no navegador (Next.js 14).*

---

## Table of Contents / Índice

1. [Overview / Visão Geral](#1-overview--visão-geral)
2. [System Architecture / Arquitetura do Sistema](#2-system-architecture--arquitetura-do-sistema)
3. [Core Deterministic Kernel / Núcleo Determinístico](#3-core-deterministic-kernel--núcleo-determinístico)
4. [Distributed Protocols / Protocolos Distribuídos](#4-distributed-protocols--protocolos-distribuídos)
5. [Formal Verification, Shrinking & Chaos Hunting / Verificação Formal, Shrinking & Caça Monte Carlo](#5-formal-verification-shrinking--caça-monte-carlo)
6. [Copy-on-Write Multiverse Branching & `.chronos` Capsules](#6-copy-on-write-multiverse-branching--chronos-capsules)
7. [Interactive Studio UI / Estúdio Visual Interativo](#7-interactive-studio-ui--estúdio-visual-interativo)
8. [Built-in Adversarial Scenarios / Cenários Adversariais](#8-built-in-adversarial-scenarios--cenários-adversariais)
9. [Running, Verifying & Building / Execução, Verificação e Build](#9-running-verifying--building--execução-verificação-e-build)
10. [Repository Map / Mapa do Repositório](#10-repository-map--mapa-do-repositório)

---

## 1. Overview / Visão Geral

**EN:**  
Distributed systems bugs—split-brain leaders, stale fencing tokens, asymmetric partitions, deadlocks across shards, and non-linearizable follower reads—rarely reproduce under non-deterministic wall-clock testing. **Chronos Multiverse** eliminates non-determinism completely. Every PRNG draw, physical clock tick, packet latency, network fault, consensus step, 2PC lock acquisition, and CRDT gossip merge executes inside a single-threaded **Discrete-Event Simulation (DES)** kernel whose entire state is 100% JSON-serializable and hashed into a **SHA-256 Merkle Tree** at every tick.

**PT-BR:**  
Bugs em sistemas distribuídos — líderes split-brain, *fencing tokens* expirados, partições assimétricas, deadlocks entre shards e leituras não-linearizáveis — raramente são reproduzíveis com testes baseados em relógio real. O **Chronos Multiverse** elimina o não-determinismo por completo. Cada sorteio de PRNG, avanço de relógio, latência de pacote, falha de rede, passo de consenso, bloqueio 2PC e troca CRDT executa dentro de um núcleo determinístico de **Simulação a Eventos Discretos (DES)** cujo estado completo é 100% serializável em JSON e resumido em uma **Árvore de Merkle SHA-256** a cada tick.

---

## 2. System Architecture / Arquitetura do Sistema

```
+--------------------------------------------------------------------------------------------------+
|                          Chronos Multiverse Studio (Next.js 14 + HTML5 Canvas)                   |
|  ClusterFabricCanvas (60fps) | SpaceTimeCanvas (Lamport) | MultiverseDagCanvas | MerkleDiffModal |
+------------------------------------------------+-------------------------------------------------+
                                                 |
                                                 v
+--------------------------------------------------------------------------------------------------+
|                    MultiverseEngine  (src/multiverse/multiverseManager.ts)                       |
|    Copy-on-Write Snapshots  |  timeTravelToTick()  |  forkBranch()  |  ChronosCapsule Codec      |
+--------+-------------------+--------------------+-------------------+-------------------+--------+
         |                   |                    |                   |                   |
         v                   v                    v                   v                   v
+----------------+  +------------------+  +---------------+  +-----------------+  +----------------+
| DESKernel      |  | Distributed      |  | TLA+ Formal   |  | Zeller ddmin    |  | Monte Carlo    |
| MinHeap<(t,s)> |  | Protocols        |  | Prover        |  | Delta Shrinker  |  | Bug Hunter     |
| VirtualNetwork |  | - RaftEngine     |  | 6 Invariants  |  | 1-Minimal Trace |  | Multi-Seed     |
| xoshiro256**   |  | - Sharded 2PC    |  | Wing-Gong Lin |  | Auto Fix Flag   |  | Merkle State   |
| HLC + VectorClk|  | - ORSet/PNCounter|  | DFS Deadlock  |  |                 |  | Exploration    |
+----------------+  +------------------+  +---------------+  +-----------------+  +----------------+
```

---

## 3. Core Deterministic Kernel / Núcleo Determinístico

### 3.1 `xoshiro256**` & `SplitMix64` (`src/core/prng.ts`)
- **EN:** `DeterministicPRNG` implements 256-bit `xoshiro256**` using 4×64-bit `BigInt` state words masked to `0xFFFFFFFFFFFFFFFFn`, seeded via `SplitMix64` from any string or integer seed (hashed via 64-bit FNV-1a). Exposes unbiased `nextInt`, `nextFloat` ($2^{-53}$ precision), `chance`, `pick`, `shuffle`, and Box-Muller `gaussianJitter`. Lossless `PRNGState` (`words` as 16-char hex `HexU64` + `drawCount`) allows exact CoW branching and time-travel restore via `DeterministicPRNG.fromState`.
- **PT-BR:** `DeterministicPRNG` implementa `xoshiro256**` de 256 bits com 4 palavras `BigInt` de 64 bits inicializadas por `SplitMix64` a partir de qualquer seed string ou numérica. O estado (`PRNGState`) é serializado sem perda para suportar bifurcações de multiverso e viagem no tempo determinística.

### 3.2 Discrete-Event Simulation Kernel & Virtual Network (`src/core/desKernel.ts`)
- **EN:** `DESKernel` wraps a binary `MinHeap<DiscreteEvent>` strictly ordered by `(scheduledTick, seq)`. Every event and virtual packet (`VirtualPacket`) advances through `VirtualNetworkFabric` across 5 consensus nodes (`node-1`..`node-5`) and 3 replicated shards (`Shard-Alpha`, `Shard-Beta`, `Shard-Gamma`), simulating directed symmetric/asymmetric partitions, latency, jitter, packet drop, duplication, corruption, and reordering (`DEFAULT_TICK_MS = 10`).
- **PT-BR:** `DESKernel` utiliza um `MinHeap<DiscreteEvent>` ordenado estritamente por `(scheduledTick, seq)`. Todos os pacotes (`VirtualPacket`) trafegam pelo `VirtualNetworkFabric`, simulando partições simétricas e assimétricas, latência, jitter, perda, duplicação, corrupção e reordenação de pacotes.

### 3.3 Hybrid Logical Clocks (HLC) & Vector Clocks (`src/core/clocks.ts`)
- **EN:**
  - `HybridLogicalClock` implements the Kulkarni et al. (2014) update rules (`tickLocal`, `receive`, `compare`). When a physical clock suffers an abrupt retrograde jump (e.g. `CLOCK_SKEW: -5000ms`), `lNext = max(lPrev, pt)` holds the physical component steady and increments `logical`, guaranteeing `HybridLogicalClock.compare(prev, next) === -1` at every transition.
  - `VectorClock` (`create`, `increment`, `merge`, `receiveAndIncrement`, `happensBefore`, `areConcurrent`) tracks exact causal partial order across send/receive edges.
- **PT-BR:**
  - `HybridLogicalClock` implementa o algoritmo de Kulkarni et al. (2014): mesmo diante de saltos retrógrados de `-5000ms` no relógio físico local, o HLC mantém monotonicidade estrita (`compare(prev, next) === -1`).
  - `VectorClock` rastreia a ordem parcial causal (`happensBefore`) e concorrência (`areConcurrent`) em cada envio e recebimento de mensagem.

### 3.4 Synchronous SHA-256 Merkle Tree & State Diff (`src/core/merkle.ts`)
- **EN:** Pure synchronous TypeScript `sha256Hex` (zero async WebCrypto dependencies, verified bit-for-bit against Node.js OpenSSL SHA-256) combined with `canonicalStringify` builds a hierarchical binary Merkle tree across all deterministic `ClusterSnapshot` subsystems (`prng`, `protocolFlags`, `clocks`, `network`, `raftNodes`, `shards`, `transactions`, `waitForGraph`, `crdtNodes`, `pendingEvents`, `faultSchedule`, `linearizabilityHistory`, `invariantReports`, `violations` — excluding transient `merkleRoot`/`merkleTree`). `MerkleVerifier` generates cryptographic sibling paths (`generateInclusionProof`), recomputes roots from leaf hashes (`verifyInclusionProof`, rejecting any 1-bit modification), and produces field-level `ClusterStateDiff` reports (`diffSnapshots`).
- **PT-BR:** Implementação síncrona pura de `sha256Hex` e `canonicalStringify` em TypeScript. Constrói uma árvore binária de Merkle sobre todo o estado determinístico do `ClusterSnapshot`, gera provas criptográficas de inclusão (`generateInclusionProof`), rejeita adulterações de 1 bit (`verifyInclusionProof`) e calcula diffs estruturais entre universos (`diffSnapshots`).

---

## 4. Distributed Protocols / Protocolos Distribuídos

### 4.1 Raft Consensus Engine (`src/protocols/raftEngine.ts`)
- **Features:**
  - Deterministic staggered election timeouts (`12..24` ticks) & leader heartbeats (`4` ticks).
  - **Pre-Vote (`enablePreVote`)**: prevents isolated nodes from inflating `currentTerm` and disrupting stable leaders during asymmetric partitions.
  - **Election Restriction & Figure 8 Commit Rule**: commits only current-term entries replicated on a strict majority (`Math.floor(N / 2) + 1`).
  - **Monotonic Fencing Tokens**: each newly elected leader acquires a strictly increasing cluster-wide `fencingToken` and emits `FENCING_LEASE_RENEW` leases to shards.
  - **Linearizable `ReadIndex` vs Stale Reads**: enforces quorum heartbeat confirmation before serving reads unless `allowStaleRead` is toggled on.
  - **Adversarial Pathology Toggles**: `allowSplitBrainVoting`, `disableFencingTokens`, `allowOutOfOrderApply`, `allowStaleRead`.

### 4.2 Sharded 2PC Ledger & Wait-For DFS Deadlock Detector (`src/protocols/shardedLedger2PC.ts`)
- **Features:**
  - Three storage shards (`Shard-Alpha`, `Shard-Beta`, `Shard-Gamma`) initialized with 6 accounts summing to exactly **`TOTAL_INITIAL_SUPPLY = 1_000_000`**.
  - **Two-Phase Commit (`2PC_PREPARE` / `2PC_VOTE_YES` / `2PC_VOTE_NO` / `2PC_COMMIT` / `2PC_ABORT` / `2PC_ACK`)** with pessimistic per-account row locks (`activeLocks`) and escrow isolation (`escrowLocked`) so total monetary supply (`balance + escrowLocked`) remains invariant at every intermediate tick.
  - **Wait-For Graph DFS Cycle Detector (`detectAndResolveDeadlocks`)**: when `enableDeadlockDetector` is enabled and opposing locks form a cycle (e.g. `Alpha -> Beta` vs `Beta -> Alpha`), DFS detects the cycle and aborts the youngest transaction (`highest startedTick`), releasing locks and waking blocked waiters.
  - **Write-Ahead Log (WAL) & Idempotency**: durable recovery after `NODE_CRASH` (`!disableWalRecovery`) and duplicate-packet deduplication (`enableIdempotencyKeys`), plus fencing-token watermark checks (`!disableFencingTokens`).

### 4.3 Delta / State-Based CRDT Gossip (`src/protocols/crdtGossip.ts`)
- **Features:**
  - **OR-Set (Observed-Remove Set)** with per-node causal dot tags (`nodeId:dot`) providing Add-Wins conflict resolution (`applyORSetAdd`, `applyORSetRemove`, `mergeORSet`, `queryORSet`).
  - **PN-Counter (Positive-Negative Counter)** with monotonic `p` and `n` node vectors (`applyCounterInc`, `applyCounterDec`, `mergePNCounter`, `queryPNCounter`).
  - **Push-Pull Anti-Entropy Gossip (`CRDT_GOSSIP_INTERVAL_TICKS = 5`)**: converges all surviving replicas across partitions once network connectivity heals (`areCRDTsConverged`).

---

## 5. Formal Verification, Shrinking & Caça Monte Carlo

### 5.1 TLA+ Temporal Invariant Prover (`src/verification/tlaVerifier.ts`)
Continuously evaluates 6 formal properties on every `ClusterSnapshot`:

| Invariant ID | Class | Formal Property Verified |
| :--- | :---: | :--- |
| `INV_ELECTION_SAFETY` | $\square$ Safety | At most one Raft leader may exist or propose entries in any given `term`. |
| `INV_LOG_MATCHING` | $\square$ Safety | If two Raft logs share `(index, term)`, all preceding entries `1..index` match identically. |
| `INV_MONETARY_CONSERVATION` | $\square$ Safety | $\sum (\text{balance} + \text{escrowLocked}) = \text{initialTotalBalance}$ ($1{,}000{,}000$) and $\text{balance}, \text{escrowLocked} \ge 0$. |
| `INV_FENCING_ISOLATION` | $\square$ Safety | Storage shards never accept WAL writes/commits with `fencingToken < highestFencingTokenSeen`. |
| `INV_LINEARIZABILITY` | $\square$ Safety | Multi-key Wing-Gong interval-graph linearizability checker over `linearizabilityHistory`. |
| `INV_DEADLOCK_FREEDOM` | $\diamond$ Liveness | Wait-For Graph contains no unresolved circular lock-wait cycles (`DEADLOCK_LIVENESS_THRESHOLD_TICKS = 8`). |

### 5.2 Zeller's `ddmin` Counterexample Shrinker (`src/verification/deltaShrinker.ts`)
- **EN:** `shrinkCounterexample` takes any failing multi-fault schedule, replays headless `MultiverseEngine` instances (`snapshotInterval: 50`, `skipIntermediateMerkle: true`) with memoized subset/complement partitioning ($n = 2 \to 4 \to \dots$), trims `shrunkTicks` to `firstViolationTick + 1`, and tests candidate `ProtocolFlags` cures to verify `recommendedFixFlag`.
- **PT-BR:** `shrinkCounterexample` aplica o algoritmo `ddmin` de Zeller para reduzir automaticamente agendas ruidosas de falhas ao menor contraexemplo causal 1-minimal, além de validar por reexecução qual flag de `ProtocolFlags` corrige o bug (`recommendedFixFlag`).

### 5.3 Antithesis-Style Monte Carlo Bug Hunter (`src/verification/monteCarloHunter.ts`)
- **EN:** `MonteCarloHunter` (`monteCarloHunter`) uses `generateSeedBatch` and `generateChaosSchedule` to explore dozens or hundreds of deterministic fault-injection trajectories, tracking `uniqueMerkleStatesDiscovered`, `totalTransitions`, per-invariant failure counts, and auto-shrinking the first failing seed. Every failing seed can be deterministically reconstructed in 1 click inside the Studio UI.
- **PT-BR:** `MonteCarloHunter` explora lotes inteiros de seeds com falhas adversariais geradas deterministicamente, contabilizando estados únicos de Merkle e minimizando automaticamente a primeira falha descoberta.

---

## 6. Copy-on-Write Multiverse Branching & `.chronos` Capsules

- **Multiverse Branching (`src/multiverse/multiverseManager.ts`):** `MultiverseEngine` maintains independent `UniverseBranch` timelines (`Universe Prime (U-0)` and forked child universes). `timeTravelToTick(branchId, tick)` restores exact CoW state (including `DESKernel` heap events and `xoshiro256**` `PRNGState`), while `forkBranch(...)` spawns a parallel universe from any historical tick with patched `ProtocolFlags`, healed partitions, or new faults.
- **Deterministic Replay Capsules (`src/storage/capsuleCodec.ts`):** `exportCapsule` / `importCapsule` serialize minimal deterministic seeds, flags, `faultSchedule`, and `expectedFinalMerkleRoot` protected by an IEEE 802.3 **CRC32** checksum (`0xEDB88320`, `computeCRC32Hex`, `encodeCapsule`, `decodeCapsule`), allowing bit-for-bit reproduction and tamper rejection across machines.

---

## 7. Interactive Studio UI / Estúdio Visual Interativo

Built with Next.js 14 (`src/app/page.tsx`) and an abyssal dark telemetry aesthetic (`#030712` obsidian, `cyan-400`, `violet-500`, `emerald-400`, `amber-400`, `rose-500`):

- **`ClusterFabricCanvas` (`src/components/ClusterFabricCanvas.tsx`)**: 60fps high-DPI orbital visualizer of the 5 Raft nodes + 3 Shards + live RPC packet vectors (`AE`/`RI`, `RV`/`PV`, `2PC`, `CRDT`, `DROP`), with direct canvas hit-testing to crash/recover nodes, inject clock skew, or cut/heal mesh links.
- **`SpaceTimeCanvas` (`src/components/SpaceTimeCanvas.tsx`)**: Interactive Lamport causal Space-Time diagram with slanted packet arrows, dropped-packet `X` markers, partition/crash bands, Merkle checkpoints, violation explosions, and a draggable Time-Travel scrubber needle.
- **`MultiverseDagCanvas` (`src/components/MultiverseDagCanvas.tsx`)**: Interactive parallel-reality DAG allowing 1-click timeline switching between broken and cured branches.
- **`MerkleAndDiffModal` (`src/components/MerkleAndDiffModal.tsx`)**: Interactive SHA-256 Merkle tree explorer, cryptographic sibling inclusion proof generator with a live **1-Bit Tamper Test**, and side-by-side parallel universe state diff viewer.
- **`FormalProverPanel` (`src/components/FormalProverPanel.tsx`)**: Live monitor for all 6 TLA+ invariants, Protocol Toggle Lab, `Fork & Auto-Cure`, asynchronous Monte Carlo Bug Hunt runner, and `ddmin` Counterexample Shrinker view.

---

## 8. Built-in Adversarial Scenarios / Cenários Adversariais

Defined in `src/scenarios/presets.ts`:

1. **`zombie-leader-paradox`** *(Expected: Violation -> Cure via Fork)* — Unfenced Term-1 Zombie Leader (`node-1`, `disableFencingTokens: true`) overwrites shard WAL after Term-2 quorum takeover, triggering `INV_FENCING_ISOLATION`. Forking prior to violation with `disableFencingTokens: false` cures all 6 invariants.
2. **`asymmetric-triangle-partition`** *(Expected: Safe)* — Non-transitive one-way split + triangle link degradation with `enablePreVote: false` demonstrating term inflation while preserving Election Safety & Log Matching.
3. **`cross-shard-2pc-deadlock`** *(Expected: Safe)* — Opposing `Alpha -> Beta` and `Beta -> Alpha` transfers create a Wait-For cycle resolved by DFS youngest-victim abort plus `node-2` crash & WAL recovery at exact `1,000,000` supply.
4. **`extreme-clock-skew-hlc`** *(Expected: Safe)* — Multiple `-5000ms` backward physical clock regressions and `+500ms` forward jumps neutralized by HLC strict monotonicity.
5. **`high-freq-settlement-chaos`** *(Expected: Safe)* — High-frequency 2PC settlements + OR-Set/PN-Counter mutations under 25% packet duplication, 12% drop, 20% reordering, and temporary partition + heal.

---

## 9. Running, Verifying & Building / Execução, Verificação e Build

### Install Dependencies / Instalar Dependências
```bash
npm install --no-audit --no-fund
```

### Run Formal Mathematical Verification Suite / Executar Suíte de Verificação Formal (`test-chronos.ts`)
```bash
npm run verify
```
Runs all **7 formal mathematical proofs** using `node:assert/strict` (zero mocks):
1. **Absolute Bit-for-Bit Determinism** (3 independent runs × 150 ticks, ≥ 250 discrete events → identical 64-char SHA-256 Merkle Root; distinct seed → distinct Merkle Root).
2. **HLC Monotonicity under `-5,000ms` Jump & VectorClock Causality** (kernel + `MultiverseEngine` verification across 550 HLC transitions and delivered packet Vector Clocks).
3. **Merkle Cryptography & 1-Bit Tamper Detection + CRC32 Capsule** (`Shard-Alpha` inclusion proof passes; 1-bit leaf nibble flip fails; CRC32 roundtrip passes & tampered capsule fails).
4. **Raft Consensus & 2-Node Crash Quorum Survival** (5-node election, majority replication, follower crash, leader crash failover, 0 violations).
5. **Zombie Leader Paradox vs Fencing Token Cure** (Scenario 1 triggers `INV_FENCING_ISOLATION`; `forkBranch` before violation with `disableFencingTokens: false` completes with 0/6 violations).
6. **Zeller `ddmin` Counterexample Shrinker Efficacy** (22-fault noisy schedule minimized to 2 causal steps — 90.9% reduction, `recommendedFixFlag: 'disableFencingTokens'`).
7. **2PC Cross-Shard + Wait-For Deadlock + CRDT Convergence** (Wait-For cycle victim aborted cleanly; exact `1,000,000` supply preserved on every tick; 5/5 nodes converge on OR-Set & PN-Counter after partition heal).

### Type-Check & Production Build / Checagem TypeScript e Build de Produção
```bash
npx tsc --noEmit
npm run build
```

### Start Development or Production Server / Iniciar Servidor
```bash
# Development server (http://localhost:3000)
npm run dev

# Production server (after npm run build)
npm run start
```

---

## 10. Repository Map / Mapa do Repositório

```
chronos-multiverse/
├── package.json
├── tsconfig.json
├── tailwind.config.ts
├── next.config.mjs
├── test-chronos.ts                     # 7-proof formal mathematical verification suite
├── README.md
└── src/
    ├── core/
    │   ├── types.ts                    # Canonical strict TypeScript contracts (zero `any`)
    │   ├── prng.ts                     # xoshiro256** + SplitMix64 deterministic PRNG
    │   ├── clocks.ts                   # HybridLogicalClock (Kulkarni et al.) + VectorClock
    │   ├── merkle.ts                   # Pure-TS SHA-256, MerkleVerifier, inclusion proofs & diff
    │   └── desKernel.ts                # Binary MinHeap DESKernel & VirtualNetworkFabric
    ├── protocols/
    │   ├── raftEngine.ts               # Raft (Pre-Vote, Figure 8, Fencing Tokens, ReadIndex)
    │   ├── shardedLedger2PC.ts         # 3-Shard 2PC, WAL, Escrow, DFS Wait-For Deadlock Detector
    │   └── crdtGossip.ts               # OR-Set (Add-Wins) & PN-Counter anti-entropy gossip
    ├── multiverse/
    │   └── multiverseManager.ts        # MultiverseEngine (CoW snapshots, time-travel, forkBranch)
    ├── verification/
    │   ├── tlaVerifier.ts              # 6-invariant TLA+ prover + Wing-Gong linearizability
    │   ├── deltaShrinker.ts            # Zeller's ddmin 1-minimal counterexample shrinker
    │   └── monteCarloHunter.ts         # Deterministic Monte Carlo chaos seed hunter
    ├── storage/
    │   └── capsuleCodec.ts             # Canonical .chronos JSON codec + IEEE 802.3 CRC32
    ├── scenarios/
    │   └── presets.ts                  # 5 adversarial distributed-systems presets
    ├── components/
    │   ├── ClusterFabricCanvas.tsx     # 60fps orbital topology & interactive fault mesh
    │   ├── SpaceTimeCanvas.tsx         # Causal Lamport space-time diagram & scrubber
    │   ├── MultiverseDagCanvas.tsx     # Parallel universe causal DAG switcher
    │   ├── MerkleAndDiffModal.tsx      # SHA-256 Merkle proof inspector & universe diff
    │   └── FormalProverPanel.tsx       # TLA+ monitor, Protocol Lab, Hunter & ddmin UI
    └── app/
        ├── layout.tsx                  # Cyber-abyssal dark layout shell
        ├── globals.css                 # Tailwind + cyber-abyssal telemetry utilities
        └── page.tsx                    # Chronos Multiverse Workbench studio page
```
