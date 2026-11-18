# Chronos Multiverse

**Motor Determinístico de Simulação de Sistemas Distribuídos em Multiverso, Depurador Causal de Viagem no Tempo e Provador Formal de Invariantes TLA+**

---

> **Chronos Multiverse** é um simulador matemático de eventos discretos (*Discrete-Event Simulation — DES*) 100% em memória e em TypeScript puro, projetado para engenharia de confiabilidade, verificação de algoritmos clássicos de consenso (Raft, Two-Phase Commit, HLC, Vector Clocks, Delta-CRDTs, Árvores de Merkle SHA-256) e prova formal automatizada de invariantes temporais com reprodução determinística bit a bit tanto no Node.js (`npx tsx`) quanto no navegador (Next.js 14).

---

## Índice

1. [Visão Geral](#1-visão-geral)
2. [Arquitetura do Sistema](#2-arquitetura-do-sistema)
3. [Núcleo Determinístico, Relógios e Criptografia](#3-núcleo-determinístico-relógios-e-criptografia)
4. [Protocolos Distribuídos Reais](#4-protocolos-distribuídos-reais)
5. [Verificação Formal TLA+, Shrinker `ddmin` e Caça Monte Carlo](#5-verificação-formal-tla-shrinker-ddmin-e-caça-monte-carlo)
6. [Ramificação de Multiversos Copy-on-Write e Cápsulas `.chronos`](#6-ramificação-de-multiversos-copy-on-write-e-cápsulas-chronos)
7. [Estúdio Visual Interativo (60fps)](#7-estúdio-visual-interativo-60fps)
8. [Cenários Adversariais Integrados](#8-cenários-adversariais-integrados)
9. [Execução, Verificação Matemática e Build](#9-execução-verificação-matemática-e-build)
10. [Mapa do Repositório](#10-mapa-do-repositório)

---

## 1. Visão Geral

Bugs sutis em sistemas distribuídos — líderes *split-brain*, *fencing tokens* expirados (*Zombie Leader*), partições de rede assimétricas, *deadlocks* entre shards e leituras não-linearizáveis — raramente são reproduzíveis em testes convencionais baseados em relógio físico e concorrência do sistema operacional.

O **Chronos Multiverse** elimina totalmente o não-determinismo. Cada sorteio pseudoaleatório, avanço de relógio, latência de pacote, injeção de falha, transição de consenso, bloqueio de transação 2PC e troca anti-entropia CRDT executa dentro de um único kernel **DES** determinístico cujo estado integral é serializável em JSON e resumido criptograficamente em uma **Árvore de Merkle SHA-256** a cada *tick*.

---

## 2. Arquitetura do Sistema

```text
+--------------------------------------------------------------------------------------------------+
|                        Chronos Multiverse Studio (Next.js 14 + HTML5 Canvas)                     |
|  ClusterFabricCanvas (60fps) | SpaceTimeCanvas (Lamport) | MultiverseDagCanvas | MerkleDiffModal |
+------------------------------------------------+-------------------------------------------------+
                                                 |
                                                 v
+--------------------------------------------------------------------------------------------------+
|                   MultiverseEngine  (src/multiverse/multiverseManager.ts)                        |
|   Snapshots Copy-on-Write  |  timeTravelToTick()  |  forkBranch()  |  Codec ChronosCapsule      |
+--------+-------------------+--------------------+-------------------+-------------------+--------+
         |                   |                    |                   |                   |
         v                   v                    v                   v                   v
+----------------+  +------------------+  +---------------+  +-----------------+  +----------------+
| DESKernel      |  | Protocolos       |  | Provador TLA+ |  | Zeller ddmin    |  | Caçador        |
| MinHeap<(t,s)> |  | Distribuídos     |  | 6 Invariantes |  | Delta Shrinker  |  | Monte Carlo    |
| VirtualNetwork |  | - RaftEngine     |  | Linearizabil. |  | Contraexemplo   |  | Múltiplas      |
| xoshiro256**   |  | - Sharded 2PC    |  | Wing-Gong     |  | 1-Minimal +     |  | Seeds & Cobertura|
| HLC + VectorClk|  | - ORSet/PNCounter|  | DFS Deadlock  |  | Flag de Cura    |  | de Merkle      |
+----------------+  +------------------+  +---------------+  +-----------------+  +----------------+
```

---

## 3. Núcleo Determinístico, Relógios e Criptografia

### 3.1 PRNG `xoshiro256**` e `SplitMix64` (`src/core/prng.ts`)
- `DeterministicPRNG` implementa o algoritmo **xoshiro256\*\*** operando sobre 4 palavras de 64 bits (`BigInt` mascarado com `0xFFFFFFFFFFFFFFFFn`), inicializadas via **SplitMix64** a partir de qualquer *seed* textual ou numérica (via hash FNV-1a de 64 bits).
- Oferece métodos determinísticos: `nextU64()`, `nextFloat()`, `nextInt(min, max)`, `chance(p)`, `pick(array)`, `shuffle(array)` e `gaussianJitter(mean, stdDev)` via transformada de Box-Muller.
- Suporta `cloneState()` / `snapshot()` e `restoreState()` sem perda de entropia, garantindo que qualquer ramificação de multiverso herde exatamente a mesma sequência pseudoaleatória bit a bit.

### 3.2 Kernel DES e Malha de Rede Virtual (`src/core/desKernel.ts`)
- `DESKernel` encapsula uma `MinHeap<DiscreteEvent>` binária ordenada estritamente pela chave total `(scheduledTick, seq)`.
- `VirtualNetworkFabric` gerencia a matriz direcional de conectividade entre os 5 nós de consenso (`node-1`..`node-5`) e os 3 *shards* de armazenamento (`Shard-Alpha`, `Shard-Beta`, `Shard-Gamma`), com `DEFAULT_TICK_MS = 10` (`10ms` / `10.000µs` por tick).
- Modela partições simétricas, partições assimétricas (A alcança B, mas B não alcança A), isolamento completo de líder, latência base + *jitter* gaussiano, taxa de perda (*drop*), duplicação, corrupção e reordenação de pacotes, mantendo `packetsInFlight` e `packetHistory` para o estúdio visual.

### 3.3 Hybrid Logical Clocks e Vector Clocks (`src/core/clocks.ts`)
- **`HybridLogicalClock`** (algoritmo de Kulkarni et al.): tupla `(physicalMs, logical, nodeId)` com `tickLocal`, `receive`, `compare` e `format`. Mesmo quando o relógio físico local sofre um salto retrógrado severo (ex.: `-5.000ms`), o HLC mantém monotonicidade estrita (`HybridLogicalClock.compare(anterior, próximo) === -1`).
- **`VectorClock`**: mapa imutável com `create`, `increment`, `merge`, `receiveAndIncrement`, `happensBefore(a, b)`, `areConcurrent(a, b)` e `serialize` canônico para rastrear causalidade exata entre pacotes RPC.

### 3.4 Árvore de Merkle SHA-256 Síncrona e Diff Estrutural (`src/core/merkle.ts`)
- Implementação pura e síncrona de **SHA-256** em TypeScript (`sha256Hex`) combinada com serialização determinística de chaves ordenadas (`canonicalStringify`) — executando de forma idêntica no Node.js e no navegador a 60fps sem depender de APIs assíncronas WebCrypto.
- `MerkleVerifier` constrói a árvore hierárquica sobre todos os subsistemas determinísticos do `ClusterSnapshot` (`prng`, `protocolFlags`, `clocks`, `network`, `raftNodes`, `shards`, `transactions`, `waitForGraph`, `crdtNodes`, `pendingEvents`, `faultSchedule`, `linearizabilityHistory`, `invariantReports`, `violations`), excluindo metadados transitórios (`merkleRoot`/`merkleTree`).
- Gera provas criptográficas de inclusão (`generateInclusionProof`), valida provas recomputando o caminho de hashes até a raiz (`verifyInclusionProof`, rejeitando qualquer adulteração de 1 bit) e calcula diffs detalhados entre quaisquer dois pontos ou universos (`diffSnapshots`).

---

## 4. Protocolos Distribuídos Reais

### 4.1 Consenso Raft Completo (`src/protocols/raftEngine.ts`)
- Máquina de estados real com 5 nós (`follower`, `candidate`, `leader`, `crashed`, `paused`), *timeouts* escalonados determinísticos (`12..24` ticks) e *heartbeats* periódicos (`4` ticks).
- **Pre-Vote (`enablePreVote`)**: impede que nós isolados por partições assimétricas inflem destrutivamente o `currentTerm` e perturbem líderes estáveis.
- **Restrição de Eleição e Regra da Figura 8**: só elege candidatos com log pelo menos tão atualizado quanto a maioria e só avança `commitIndex` para entradas do termo atual replicadas em quórum majoritário (`Math.floor(N / 2) + 1`).
- **Fencing Tokens Monotônicos e `ReadIndex`**: cada eleição emite um `fencingToken` estritamente crescente acompanhado de renovação de *lease* (`FENCING_LEASE_RENEW`), além de leituras linearizáveis via confirmação de quórum (`!allowStaleRead`).
- **Laboratório de Patologias (*Protocol Toggle Lab*)**: `disableFencingTokens`, `allowSplitBrainVoting`, `allowOutOfOrderApply` e `allowStaleRead` permitem reproduzir falhas reais de protocolo sob demanda.

### 4.2 Ledger Sharded 2PC e Detector de Deadlock Wait-For (`src/protocols/shardedLedger2PC.ts`)
- Três *shards* de armazenamento financeiro (`Shard-Alpha`, `Shard-Beta`, `Shard-Gamma`) com 6 contas somando exatamente **`TOTAL_INITIAL_SUPPLY = 1_000_000`** unidades monetárias.
- **Two-Phase Commit (2PC)** completo (`2PC_PREPARE`, `2PC_VOTE_YES`/`NO`, `2PC_COMMIT`, `2PC_ABORT`, `2PC_ACK`) com travas pessimistas por conta (`activeLocks`), retenção em *escrow* (`escrowLocked`) e *Write-Ahead Log* (`wal`) para recuperação após queda de nó (`!disableWalRecovery`).
- **Detector Matemático de Deadlock (`detectAndResolveDeadlocks`)**: aplica busca em profundidade (DFS) no grafo `waitForGraph` para detectar ciclos de espera circular entre transações concorrentes e aborta deterministicamente a transação vítima mais jovem, liberando travas e desbloqueando transações pendentes.
- **Chaves de Idempotência e Marca d'Água de Fencing**: deduplica pacotes repetidos (`enableIdempotencyKeys`) e valida `fencingToken >= highestFencingTokenSeen` quando a proteção por *fencing tokens* está ativa.

### 4.3 Replicação Anti-Entropia com Delta-CRDTs (`src/protocols/crdtGossip.ts`)
- **OR-Set (*Observed-Remove Set*)** com tags causais únicas (`nodeId:dot`) e semântica *Add-Wins* para flags de risco e contas congeladas (`applyORSetAdd`, `applyORSetRemove`, `mergeORSet`, `queryORSet`).
- **PN-Counter** vetorial (`p` e `n` por nó) para telemetria distribuída (`applyCounterInc`, `applyCounterDec`, `mergePNCounter`, `queryPNCounter`).
- Sincronização periódica via **Gossip** (`CRDT_GOSSIP_INTERVAL_TICKS = 5`) demonstrando convergência eventual forte (*Strong Eventual Consistency*) após a cura de partições de rede (`areCRDTsConverged`).

---

## 5. Verificação Formal TLA+, Shrinker `ddmin` e Caça Monte Carlo

### 5.1 Provador Temporal Estilo TLA+ (`src/verification/tlaVerifier.ts`)
Avalia continuamente 6 invariantes formais a cada transição de estado do cluster:

| Invariante | Classe | Propriedade Verificada |
| :--- | :---: | :--- |
| `INV_ELECTION_SAFETY` | $\square$ Safety | Nunca existem dois líderes Raft eleitos ou propondo no mesmo `term`. |
| `INV_LOG_MATCHING` | $\square$ Safety | Se dois logs possuem o mesmo `(index, term)`, todo o prefixo `1..index` é idêntico bit a bit. |
| `INV_MONETARY_CONSERVATION` | $\square$ Safety | $\sum (\text{balance} + \text{escrowLocked}) = 1{,}000{,}000$ sem saldos ou *escrows* negativos. |
| `INV_FENCING_ISOLATION` | $\square$ Safety | Nenhum *shard* aceita mutação ou entrada no WAL com `fencingToken < highestFencingTokenSeen`. |
| `INV_LINEARIZABILITY` | $\square$ Safety | Verificador Wing-Gong em grafo de intervalos sobre `linearizabilityHistory` (detecta *stale reads*). |
| `INV_DEADLOCK_FREEDOM` | $\diamond$ Liveness | O grafo `waitForGraph` não mantém ciclos sem resolução além do limiar (`8` ticks). |

### 5.2 Minimizador Automático de Contraexemplos `ddmin` (`src/verification/deltaShrinker.ts`)
- `shrinkCounterexample` aplica o algoritmo **Delta Debugging (`ddmin`) de Zeller**: particiona iterativamente a agenda de falhas e cargas com memoização ($n = 2 \to 4 \to \dots$), re-executando simulações determinísticas em memória até isolar uma **cadeia causal 1-minimal** que ainda reproduz a violação.
- Reduz também a duração até o ponto exato da falha (`firstViolationTick + 1`), gera explicação automática da causa-raiz (`rootCauseExplanation`) e testa flags candidatas para comprovar matematicamente qual correção elimina o defeito (`recommendedFixFlag`).

### 5.3 Caçador Autônomo Multi-Seed Estilo Antithesis (`src/verification/monteCarloHunter.ts`)
- `MonteCarloHunter` (`monteCarloHunter`) gera topologias adversariais e agendas de caos via `generateSeedBatch` e `generateChaosSchedule`, explorando dezenas de *seeds* consecutivas, contabilizando transições verificadas e estados únicos de Merkle (`uniqueMerkleStatesDiscovered`), minimizando automaticamente a primeira falha descoberta e permitindo abrir qualquer *seed* quebrada em 1 clique no estúdio de viagem no tempo.

---

## 6. Ramificação de Multiversos Copy-on-Write e Cápsulas `.chronos`

- **Multiverso Copy-on-Write (`src/multiverse/multiverseManager.ts`)**: `MultiverseEngine` mantém a árvore de universos paralelos a partir de `Universe Prime (U-0)`.
  - `timeTravelToTick(branchId, tick)` restaura instantaneamente qualquer estado passado (incluindo registradores PRNG `xoshiro256**`, fila `MinHeap` do `DESKernel`, logs Raft, saldos 2PC e CRDTs).
  - `forkBranch(...)` cria um universo filho paralelo em qualquer *tick* histórico aplicando mutações de realidade (ex.: ativar *Fencing Tokens*, curar partições ou injetar novas falhas) para comprovar a correção ao vivo.
- **Cápsulas Portáteis `.chronos.json` (`src/storage/capsuleCodec.ts`)**: `exportCapsule` e `importCapsule` utilizam `encodeCapsule` / `decodeCapsule` com checksum real **IEEE 802.3 CRC32** (polinômio `0xEDB88320`) para exportar, validar integridade e reproduzir sessões bit a bit.

---

## 7. Estúdio Visual Interativo (60fps)

Construído em Next.js 14 (`src/app/page.tsx`) com estética cyber-abissal (`#030712` obsidiana, `cyan-400`, `violet-500`, `emerald-400`, `amber-400`, `rose-500`):

- **`ClusterFabricCanvas`** (`src/components/ClusterFabricCanvas.tsx`): Canvas 60fps de alta densidade exibindo o anel orbital dos 5 nós Raft, os 3 Shards no núcleo, coroa luminosa no líder, arcos de *timeout* de eleição e pacotes RPC em voo coloridos por protocolo; permite clicar diretamente em nós para derrubar/recuperar ou injetar *clock skew*, e clicar em arestas para cortar/curar partições de rede.
- **`SpaceTimeCanvas`** (`src/components/SpaceTimeCanvas.tsx`): Diagrama Espaço-Tempo Causal de Lamport com vetores diagonais de pacotes, marcadores de descarte (`X`), faixas de partição/queda, diamantes de Merkle, explosões de violação TLA+ e agulha interativa de *Time-Travel* clicável/arrastável.
- **`MultiverseDagCanvas`** (`src/components/MultiverseDagCanvas.tsx`): Grafo cósmico das ramificações do multiverso, destacando universos íntegros em esmeralda/ciano e universos violados em carmesim, com alternância de realidade em 1 clique.
- **`MerkleAndDiffModal`** (`src/components/MerkleAndDiffModal.tsx`): Inspetor interativo da árvore SHA-256 com gerador de prova de inclusão, teste ao vivo de adulteração de 1 bit e comparador lado a lado entre dois universos/ticks (*Universe A vs Universe B Diff*).
- **`FormalProverPanel`** (`src/components/FormalProverPanel.tsx`): Painel em tempo real das 6 invariantes TLA+, *Protocol Toggle Lab*, criação de *fork* com auto-cura, caçador Monte Carlo multi-seed e visualizador do shrinker `ddmin`.

---

## 8. Cenários Adversariais Integrados

Definidos em `src/scenarios/presets.ts`:

1. **`zombie-leader-paradox`** *(Resultado esperado: Violação → Cura via Fork)* — Líder zumbi do Termo 1 (`node-1`) isolado por partição com `disableFencingTokens: true` sobrescreve o WAL de *shard* após o novo quórum assumir o Termo 2, disparando `INV_FENCING_ISOLATION`. Fazer *fork* antes da falha ativando Fencing Tokens (`disableFencingTokens: false`) zera as violações.
2. **`asymmetric-triangle-partition`** *(Resultado esperado: Seguro)* — Partição assimétrica em triângulo com `enablePreVote: false` demonstrando inflação de termos enquanto preserva *Election Safety* e *Log Matching*.
3. **`cross-shard-2pc-deadlock`** *(Resultado esperado: Seguro)* — Transferências cruzadas simultâneas (`Alpha -> Beta` e `Beta -> Alpha`) criam ciclo no grafo Wait-For resolvido via DFS + queda e recuperação WAL de `node-2` com supply exato de `1,000,000`.
4. **`extreme-clock-skew-hlc`** *(Resultado esperado: Seguro)* — Saltos físicos retrógrados de `-5000ms` e avanços de `+500ms` neutralizados pela monotonicidade estrita do HLC.
5. **`high-freq-settlement-chaos`** *(Resultado esperado: Seguro)* — Rajada de liquidações 2PC + operações OR-Set/PN-Counter sob 25% de duplicação, 12% de perda, 20% de reordenação e partição temporária com cura e convergência CRDT.

---

## 9. Execução, Verificação Matemática e Build

### Instalar Dependências
```bash
npm install --no-audit --no-fund
```

### Executar Suíte de Prova Matemática (`test-chronos.ts`)
```bash
npm run verify
```
Executa **7 provas formais rigorosas** com `node:assert/strict` (sem mocks):
1. **Determinismo Bit a Bit Absoluto**: 3 execuções independentes de 150 ticks (830 eventos discretos, 556 pacotes) produzem exatamente o mesmo Merkle Root SHA-256, enquanto outra seed gera hash distinto.
2. **Monotonicidade HLC sob Salto Retrógrado de `-5.000ms` e Causalidade VectorClock**: 550 transições HLC estritamente crescentes sob 4 recuos físicos abruptos e 351 pacotes com ordem causal preservada.
3. **Criptografia Merkle (Adulteração de 1 Bit) e Cápsula CRC32**: prova de inclusão de `Shard-Alpha` (6 passos) aprovada, inversão de 1 nibble (`6->7`) rejeitada e roundtrip CRC32 validado.
4. **Consenso Raft e Sobrevivência à Queda de 2 Nós**: eleição em 5 nós, replicação por maioria, queda de 2 nós com *failover* de liderança no Termo 3 e 0 violações.
5. **Paradoxo Zombie Leader vs Cura por Fencing Tokens**: violação de `INV_FENCING_ISOLATION` no tick `68` no universo primário e `0/6` violações após `forkBranch` no tick `58` com Fencing Tokens habilitados.
6. **Eficácia do Shrinker `ddmin` de Zeller**: redução de 22 falhas para 2 passos causais mínimos (`90.9%` de redução em 34 iterações, identificando `recommendedFixFlag: 'disableFencingTokens'`).
7. **2PC Cross-Shard + Detector Wait-For + Convergência CRDT**: ciclo de deadlock resolvido abortando a vítima mais jovem, supply monetário exato de `1,000,000` em todos os ticks (erro zero) e convergência `5/5` dos nós CRDT após cura da partição.

### Verificação de Tipos e Build de Produção
```bash
npx tsc --noEmit
npm run build
```

### Iniciar Servidor Local
```bash
# Modo desenvolvimento (http://localhost:3000)
npm run dev

# Modo produção (após npm run build)
npm run start
```

---

## 10. Mapa do Repositório

```text
chronos-multiverse/
├── package.json
├── tsconfig.json
├── tailwind.config.ts
├── next.config.mjs
├── test-chronos.ts                     # Suíte de 7 provas matemáticas formais
├── README.md
└── src/
    ├── core/
    │   ├── types.ts                    # Contratos TypeScript estritos (zero `any`)
    │   ├── prng.ts                     # PRNG determinístico xoshiro256** + SplitMix64
    │   ├── clocks.ts                   # HybridLogicalClock (Kulkarni) + VectorClock
    │   ├── merkle.ts                   # SHA-256 síncrono, MerkleVerifier, provas e diff
    │   └── desKernel.ts                # MinHeap binária DESKernel e VirtualNetworkFabric
    ├── protocols/
    │   ├── raftEngine.ts               # Raft (Pre-Vote, Figura 8, Fencing Tokens, ReadIndex)
    │   ├── shardedLedger2PC.ts         # 2PC em 3 shards, WAL, Escrow e Wait-For DFS
    │   └── crdtGossip.ts               # OR-Set (Add-Wins) e PN-Counter via Gossip
    ├── multiverse/
    │   └── multiverseManager.ts        # MultiverseEngine (CoW, timeTravelToTick, forkBranch)
    ├── verification/
    │   ├── tlaVerifier.ts              # Provador de 6 invariantes TLA+ + Wing-Gong
    │   ├── deltaShrinker.ts            # Shrinker ddmin de Zeller 1-minimal
    │   └── monteCarloHunter.ts         # Caçador multi-seed estilo Antithesis
    ├── storage/
    │   └── capsuleCodec.ts             # Codec canônico .chronos + checksum IEEE 802.3 CRC32
    ├── scenarios/
    │   └── presets.ts                  # 5 cenários adversariais pré-configurados
    ├── components/
    │   ├── ClusterFabricCanvas.tsx     # Topologia orbital 60fps e injeção interativa de falhas
    │   ├── SpaceTimeCanvas.tsx         # Diagrama espaço-tempo causal de Lamport e scrubber
    │   ├── MultiverseDagCanvas.tsx     # Grafo DAG de universos paralelos
    │   ├── MerkleAndDiffModal.tsx      # Inspetor SHA-256 Merkle e comparador de universos
    │   └── FormalProverPanel.tsx       # Painel TLA+, Protocol Toggle Lab, Hunter e ddmin
    └── app/
        ├── layout.tsx                  # Layout dark cyber-abissal
        ├── globals.css                 # Utilitários Tailwind e estilos de telemetria
        └── page.tsx                    # Workbench principal Chronos Multiverse
```
