/**
 * Chronos Multiverse — Sharded Transactional Ledger & Two-Phase Commit (2PC)
 *
 * Implements distributed cross-shard atomic transfers across 3 replicated shards
 * ('Shard-Alpha', 'Shard-Beta', 'Shard-Gamma') with:
 *   - Exact initial monetary supply conservation (1,000,000)
 *   - Pessimistic row-level locking with escrow isolation
 *   - Wait-For Graph tracking + DFS cycle deadlock detection & youngest-victim abort
 *   - Write-Ahead Logging (WAL) & crash recovery
 *   - Monotonic Fencing Token enforcement (and Zombie Leader pathology when disabled)
 *   - Idempotency key deduplication
 */

import { VirtualNetworkFabric } from '../core/desKernel';
import type { DESKernel } from '../core/desKernel';
import type { DeterministicPRNG } from '../core/prng';
import type {
  AccountState,
  ClusterSnapshot,
  RaftCommand,
  ShardId,
  ShardState,
  TwoPCTransaction,
  VirtualPacket,
  WALOperation,
  WALRecord,
  WaitForEdge,
} from '../core/types';

export const TOTAL_INITIAL_SUPPLY = 1_000_000;
export const TWOPC_TIMEOUT_TICKS = 50;

const SHARD_ACCOUNT_SEEDS: ReadonlyArray<{
  shardId: ShardId;
  leaderIndex: number;
  accounts: ReadonlyArray<{ accountId: string; balance: number }>;
}> = [
  {
    shardId: 'Shard-Alpha',
    leaderIndex: 0,
    accounts: [
      { accountId: 'acct-alpha-1', balance: 200_000 },
      { accountId: 'acct-alpha-2', balance: 150_000 },
    ],
  },
  {
    shardId: 'Shard-Beta',
    leaderIndex: 1,
    accounts: [
      { accountId: 'acct-beta-1', balance: 200_000 },
      { accountId: 'acct-beta-2', balance: 150_000 },
    ],
  },
  {
    shardId: 'Shard-Gamma',
    leaderIndex: 2,
    accounts: [
      { accountId: 'acct-gamma-1', balance: 150_000 },
      { accountId: 'acct-gamma-2', balance: 150_000 },
    ],
  },
];

function compareStrings(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function isNodePaused(snapshot: ClusterSnapshot, nodeId: string): boolean {
  const pause = snapshot.network.pausedNodes[nodeId];
  if (!pause) return false;
  if (pause.pausedUntilTick === null) return true;
  return snapshot.tick < pause.pausedUntilTick;
}

function isNodeAlive(snapshot: ClusterSnapshot, nodeId: string): boolean {
  return !snapshot.network.crashedNodes[nodeId] && !isNodePaused(snapshot, nodeId);
}

/**
 * Initializes the 3 storage shards with 6 deterministic accounts summing exactly to 1,000,000.
 */
export function createInitialShards(nodeIds: readonly string[]): Record<ShardId, ShardState> {
  const shards = {} as Record<ShardId, ShardState>;
  const replicas = [...nodeIds];

  for (const spec of SHARD_ACCOUNT_SEEDS) {
    const accounts: Record<string, AccountState> = {};
    for (const acct of spec.accounts) {
      accounts[acct.accountId] = {
        accountId: acct.accountId,
        shardId: spec.shardId,
        balance: acct.balance,
        version: 0,
        lockedByTxId: null,
        lastFencingToken: 0,
        pendingDelta: 0,
        escrowLocked: 0,
      };
    }

    const leaderNodeId = nodeIds[spec.leaderIndex] ?? nodeIds[0] ?? 'node-1';
    shards[spec.shardId] = {
      shardId: spec.shardId,
      leaderNodeId,
      replicaNodeIds: replicas,
      accounts,
      wal: [],
      nextLsn: 1,
      highestFencingTokenSeen: 0,
      activeLocks: {},
      preparedTxIds: [],
      appliedIdempotencyKeys: [],
      escrowTotal: 0,
    };
  }

  return shards;
}

export function resolveAccountShard(
  snapshot: ClusterSnapshot,
  accountId: string
): ShardId | null {
  const shardIds: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
  for (const shardId of shardIds) {
    const shard = snapshot.shards[shardId];
    if (shard && shard.accounts[accountId] !== undefined) {
      return shardId;
    }
  }
  const lower = accountId.toLowerCase();
  if (lower.includes('alpha')) return 'Shard-Alpha';
  if (lower.includes('beta')) return 'Shard-Beta';
  if (lower.includes('gamma')) return 'Shard-Gamma';
  return null;
}

function appendWalRecord(
  snapshot: ClusterSnapshot,
  shard: ShardState,
  params: {
    txId: string;
    operation: WALOperation;
    accountId: string;
    delta: number;
    fencingToken: number;
  }
): WALRecord {
  const record: WALRecord = {
    lsn: shard.nextLsn,
    txId: params.txId,
    shardId: shard.shardId,
    operation: params.operation,
    accountId: params.accountId,
    delta: params.delta,
    fencingToken: params.fencingToken,
    tick: snapshot.tick,
    persisted: !snapshot.protocolFlags.disableWalRecovery,
  };
  shard.nextLsn += 1;
  shard.wal.push(record);
  return record;
}

function addWaitForEdge(snapshot: ClusterSnapshot, edge: WaitForEdge): void {
  if (edge.waitingTxId === edge.holdingTxId) return;
  const exists = snapshot.waitForGraph.some(
    (e) =>
      e.waitingTxId === edge.waitingTxId &&
      e.holdingTxId === edge.holdingTxId &&
      e.resourceAccountId === edge.resourceAccountId
  );
  if (!exists) {
    snapshot.waitForGraph.push(edge);
  }
}

function removeWaitForEdgesForTx(snapshot: ClusterSnapshot, txId: string): WaitForEdge[] {
  const wokenEdges: WaitForEdge[] = [];
  snapshot.waitForGraph = snapshot.waitForGraph.filter((edge) => {
    if (edge.holdingTxId === txId) {
      wokenEdges.push(edge);
      return false;
    }
    if (edge.waitingTxId === txId) {
      return false;
    }
    return true;
  });
  return wokenEdges;
}

function wakeWaitingTransactions(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  wokenEdges: readonly WaitForEdge[]
): void {
  const wokenTxIds = new Set<string>();
  for (const edge of wokenEdges) {
    if (wokenTxIds.has(edge.waitingTxId)) continue;
    const waitingTx = snapshot.transactions[edge.waitingTxId];
    if (!waitingTx || waitingTx.status !== 'preparing') continue;

    wokenTxIds.add(edge.waitingTxId);
    const targetShard = edge.shardId;
    if (waitingTx.participantVotes[targetShard] === 'pending') {
      kernel.sendPacket(snapshot, prng, {
        protocol: '2pc',
        type: '2PC_PREPARE',
        from: waitingTx.coordinatorId,
        to: targetShard,
        payload: {
          kind: 'twopc_prepare',
          txId: waitingTx.txId,
          coordinatorId: waitingTx.coordinatorId,
          participantShard: targetShard,
          fromAccount: waitingTx.fromAccount,
          toAccount: waitingTx.toAccount,
          amount: waitingTx.amount,
          fencingToken: waitingTx.fencingToken,
        },
      });
    }
  }
}

function failoverShardLeaderIfReachable(
  snapshot: ClusterSnapshot,
  shardId: ShardId,
  coordinatorId: string
): void {
  const shard = snapshot.shards[shardId];
  if (!shard) return;

  const currentShardLeader = shard.leaderNodeId;
  const currentAlive = isNodeAlive(snapshot, currentShardLeader);
  const currentReachable =
    currentAlive && VirtualNetworkFabric.isLinkUp(snapshot.network, coordinatorId, currentShardLeader);

  if (currentReachable) return;

  // Only fail over shard leadership if coordinator has majority connectivity.
  const allNodes = Object.keys(snapshot.raftNodes);
  const majority = Math.floor(allNodes.length / 2) + 1;
  let reachableCount = isNodeAlive(snapshot, coordinatorId) ? 1 : 0;
  for (const peerId of allNodes) {
    if (peerId === coordinatorId) continue;
    if (isNodeAlive(snapshot, peerId) && VirtualNetworkFabric.isLinkUp(snapshot.network, coordinatorId, peerId)) {
      reachableCount += 1;
    }
  }
  if (reachableCount < majority) {
    return;
  }

  if (isNodeAlive(snapshot, coordinatorId)) {
    shard.leaderNodeId = coordinatorId;
    return;
  }

  for (const replicaId of shard.replicaNodeIds) {
    if (isNodeAlive(snapshot, replicaId) && VirtualNetworkFabric.isLinkUp(snapshot.network, coordinatorId, replicaId)) {
      shard.leaderNodeId = replicaId;
      return;
    }
  }
}

function selectCoordinatorAndToken(
  snapshot: ClusterSnapshot,
  params: { coordinatorId?: string; fencingToken?: number; clientId?: string }
): { coordinatorId: string; fencingToken: number; isExplicitZombie: boolean } {
  if (params.coordinatorId && snapshot.raftNodes[params.coordinatorId]) {
    const node = snapshot.raftNodes[params.coordinatorId]!;
    return {
      coordinatorId: node.nodeId,
      fencingToken: params.fencingToken ?? Math.max(1, node.fencingToken),
      isExplicitZombie: params.clientId?.startsWith('zombie:') ?? false,
    };
  }

  if (params.clientId?.startsWith('zombie:')) {
    const targetId = params.clientId.slice('zombie:'.length);
    const explicitNode = targetId ? snapshot.raftNodes[targetId] : undefined;
    if (explicitNode) {
      return {
        coordinatorId: explicitNode.nodeId,
        fencingToken: params.fencingToken ?? Math.max(1, explicitNode.fencingToken),
        isExplicitZombie: true,
      };
    }
    const staleLeader = Object.values(snapshot.raftNodes)
      .filter((n) => n.role === 'leader')
      .sort((a, b) => a.fencingToken - b.fencingToken || compareStrings(a.nodeId, b.nodeId))[0];
    if (staleLeader) {
      return {
        coordinatorId: staleLeader.nodeId,
        fencingToken: params.fencingToken ?? Math.max(1, staleLeader.fencingToken),
        isExplicitZombie: true,
      };
    }
  }

  const activeLeaders = Object.values(snapshot.raftNodes)
    .filter((n) => n.role === 'leader' && isNodeAlive(snapshot, n.nodeId))
    .sort((a, b) => b.currentTerm - a.currentTerm || b.fencingToken - a.fencingToken || compareStrings(a.nodeId, b.nodeId));

  if (activeLeaders.length > 0) {
    const leader = activeLeaders[0]!;
    return {
      coordinatorId: leader.nodeId,
      fencingToken: params.fencingToken ?? Math.max(1, leader.fencingToken),
      isExplicitZombie: false,
    };
  }

  const fallbackNode =
    Object.values(snapshot.raftNodes)
      .filter((n) => isNodeAlive(snapshot, n.nodeId))
      .sort((a, b) => b.currentTerm - a.currentTerm || compareStrings(a.nodeId, b.nodeId))[0]?.nodeId ??
    'node-1';

  const maxTokenSeen = Math.max(
    1,
    ...Object.values(snapshot.raftNodes).map((n) => n.fencingToken),
    ...Object.values(snapshot.shards).map((s) => s.highestFencingTokenSeen)
  );

  return {
    coordinatorId: fallbackNode,
    fencingToken: params.fencingToken ?? maxTokenSeen,
    isExplicitZombie: false,
  };
}

function allocateTxId(snapshot: ClusterSnapshot): string {
  let idx = Object.keys(snapshot.transactions).length + 1;
  while (snapshot.transactions[`tx-${idx}`] !== undefined) {
    idx += 1;
  }
  return `tx-${idx}`;
}

function releaseLockForAccount(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  shard: ShardState,
  accountId: string,
  txId: string
): void {
  if (shard.activeLocks[accountId] === txId) {
    delete shard.activeLocks[accountId];
  }
  const acct = shard.accounts[accountId];
  if (acct && acct.lockedByTxId === txId) {
    acct.lockedByTxId = null;
    acct.pendingDelta = 0;
  }
  const woken = removeWaitForEdgesForTx(snapshot, txId);
  if (woken.length > 0) {
    wakeWaitingTransactions(snapshot, kernel, prng, woken);
  }
}

function finalizeAtomicCommitBarrierIfReady(
  snapshot: ClusterSnapshot,
  tx: TwoPCTransaction
): void {
  if (snapshot.protocolFlags.allowNonAtomicTransfer) {
    return;
  }
  if (tx.status === 'committed' || tx.status === 'aborted' || tx.status === 'aborting') {
    return;
  }

  const fromReady = Boolean(tx.participantAcks[tx.fromShard]);
  const toReady = tx.fromShard === tx.toShard ? fromReady : Boolean(tx.participantAcks[tx.toShard]);
  if (!fromReady || !toReady) {
    return;
  }

  const fromShard = snapshot.shards[tx.fromShard];
  const toShard = snapshot.shards[tx.toShard];
  const fromAcct = fromShard?.accounts[tx.fromAccount];
  const toAcct = toShard?.accounts[tx.toAccount];
  if (!fromShard || !toShard || !fromAcct || !toAcct) {
    return;
  }

  const escrowAvail = fromAcct.escrowLocked ?? 0;
  const moveAmount = Math.min(tx.amount, escrowAvail);
  if (moveAmount > 0) {
    fromAcct.escrowLocked = escrowAvail - moveAmount;
    fromShard.escrowTotal = Math.max(0, (fromShard.escrowTotal ?? 0) - moveAmount);
    toAcct.balance += moveAmount;
  } else if (escrowAvail === 0) {
    // Fallback if non-escrowed path occurred earlier
    const debit = Math.min(fromAcct.balance, tx.amount);
    fromAcct.balance -= debit;
    toAcct.balance += debit;
  }

  tx.status = 'committed';
  tx.updatedTick = snapshot.tick;
}

function abortShardPreparation(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  shard: ShardState,
  tx: TwoPCTransaction
): void {
  const abortKey = `abort:${tx.txId}`;
  const isFrom = shard.shardId === tx.fromShard;
  const isTo = shard.shardId === tx.toShard;
  const wasPrepared = shard.preparedTxIds.includes(tx.txId);

  if (wasPrepared) {
    shard.preparedTxIds = shard.preparedTxIds.filter((id) => id !== tx.txId);
    if (isFrom) {
      const fromAcct = shard.accounts[tx.fromAccount];
      if (fromAcct) {
        if (!snapshot.protocolFlags.allowNonAtomicTransfer) {
          const locked = fromAcct.escrowLocked ?? 0;
          const refund = Math.min(tx.amount, locked);
          if (refund > 0) {
            fromAcct.escrowLocked = locked - refund;
            fromAcct.balance += refund;
            shard.escrowTotal = Math.max(0, (shard.escrowTotal ?? 0) - refund);
          }
        }
        fromAcct.pendingDelta = 0;
        fromAcct.version += 1;
        appendWalRecord(snapshot, shard, {
          txId: tx.txId,
          operation: 'TX_ABORT',
          accountId: tx.fromAccount,
          delta: 0,
          fencingToken: Math.max(tx.fencingToken, shard.highestFencingTokenSeen),
        });
      }
    }
    if (isTo && !isFrom) {
      const toAcct = shard.accounts[tx.toAccount];
      if (toAcct) {
        toAcct.pendingDelta = 0;
        toAcct.version += 1;
        appendWalRecord(snapshot, shard, {
          txId: tx.txId,
          operation: 'TX_ABORT',
          accountId: tx.toAccount,
          delta: 0,
          fencingToken: Math.max(tx.fencingToken, shard.highestFencingTokenSeen),
        });
      }
    }
  }

  if (!shard.appliedIdempotencyKeys.includes(abortKey)) {
    shard.appliedIdempotencyKeys.push(abortKey);
  }

  if (isFrom) {
    releaseLockForAccount(snapshot, kernel, prng, shard, tx.fromAccount, tx.txId);
  }
  if (isTo) {
    releaseLockForAccount(snapshot, kernel, prng, shard, tx.toAccount, tx.txId);
  }

  tx.participantAcks[shard.shardId] = true;
}

function triggerTransactionAbort(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  tx: TwoPCTransaction,
  reason: string
): void {
  if (tx.status === 'committed' || tx.status === 'aborted') {
    return;
  }

  tx.status = 'aborting';
  tx.abortReason = reason;
  tx.updatedTick = snapshot.tick;

  // Remove any wait edges where this transaction is waiting so deadlock clears promptly.
  const woken = removeWaitForEdgesForTx(snapshot, tx.txId);
  if (woken.length > 0) {
    wakeWaitingTransactions(snapshot, kernel, prng, woken);
  }

  const participants: ShardId[] =
    tx.fromShard === tx.toShard ? [tx.fromShard] : [tx.fromShard, tx.toShard];

  for (const shardId of participants) {
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_ABORT',
      from: tx.coordinatorId,
      to: shardId,
      payload: {
        kind: 'twopc_decision',
        txId: tx.txId,
        decision: 'abort',
        fencingToken: tx.fencingToken,
      },
    });
  }

  // Schedule decision retry in case 2PC_ABORT is dropped by network degradation.
  const retryTick = snapshot.tick + 12;
  tx.timeoutTick = retryTick;
  const hasRetry = snapshot.pendingEvents.some(
    (ev) =>
      ev.kind === 'TWOPC_TX_TIMEOUT' &&
      typeof ev.data === 'object' &&
      ev.data !== null &&
      !Array.isArray(ev.data) &&
      ev.data['txId'] === tx.txId &&
      ev.scheduledTick >= snapshot.tick + 1
  );
  if (!hasRetry) {
    kernel.scheduleEvent(snapshot, {
      scheduledTick: retryTick,
      kind: 'TWOPC_TX_TIMEOUT',
      targetNodeId: tx.coordinatorId,
      description: `2PC abort retry guard for ${tx.txId}`,
      data: { txId: tx.txId },
    });
  }
}

/**
 * Initiates a distributed cross-shard 2PC transfer using the active Raft leader and fencing token.
 */
export function startCrossShardTransfer(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  params: {
    fromAccount: string;
    toAccount: string;
    amount: number;
    coordinatorId?: string;
    fencingToken?: number;
    clientId?: string;
  }
): TwoPCTransaction | null {
  if (!Number.isFinite(params.amount) || params.amount <= 0) {
    return null;
  }
  if (params.fromAccount === params.toAccount) {
    return null;
  }

  const fromShard = resolveAccountShard(snapshot, params.fromAccount);
  const toShard = resolveAccountShard(snapshot, params.toAccount);
  if (!fromShard || !toShard) {
    return null;
  }

  const { coordinatorId, fencingToken, isExplicitZombie } = selectCoordinatorAndToken(snapshot, params);

  if (!isExplicitZombie) {
    failoverShardLeaderIfReachable(snapshot, fromShard, coordinatorId);
    if (toShard !== fromShard) {
      failoverShardLeaderIfReachable(snapshot, toShard, coordinatorId);
    }
  }

  const txId = allocateTxId(snapshot);
  const participantVotes: Partial<Record<ShardId, 'pending' | 'yes' | 'no'>> =
    fromShard === toShard
      ? { [fromShard]: 'pending' }
      : { [fromShard]: 'pending', [toShard]: 'pending' };

  const tx: TwoPCTransaction = {
    txId,
    coordinatorId,
    fromAccount: params.fromAccount,
    toAccount: params.toAccount,
    fromShard,
    toShard,
    amount: params.amount,
    status: 'preparing',
    fencingToken,
    participantVotes,
    participantAcks: {},
    startedTick: snapshot.tick,
    updatedTick: snapshot.tick,
    timeoutTick: snapshot.tick + TWOPC_TIMEOUT_TICKS,
  };

  snapshot.transactions[txId] = tx;

  // If explicitly invoked as a Zombie Leader while partitioned, push direct fenced command as well
  // so disableFencingTokens=true demonstrates stale WAL mutation and false rejects cleanly.
  const shardLeader = snapshot.shards[fromShard]?.leaderNodeId;
  if (
    isExplicitZombie &&
    shardLeader &&
    !VirtualNetworkFabric.isLinkUp(snapshot.network, coordinatorId, shardLeader)
  ) {
    const res = applyDirectFencedCommand(
      snapshot,
      fromShard,
      {
        id: txId,
        kind: 'TRANSFER',
        txId,
        fromAccount: params.fromAccount,
        toAccount: params.toAccount,
        amount: params.amount,
        fencingToken,
        clientId: params.clientId,
      },
      fencingToken
    );
    tx.status = res.accepted ? 'committed' : 'aborted';
    if (!res.accepted) {
      tx.abortReason = res.reason ?? 'Rejected stale fencing token';
    }
    tx.updatedTick = snapshot.tick;
    return tx;
  }

  kernel.scheduleEvent(snapshot, {
    scheduledTick: tx.timeoutTick,
    kind: 'TWOPC_TX_TIMEOUT',
    targetNodeId: coordinatorId,
    description: `2PC timeout guard for ${txId}`,
    data: { txId },
  });

  // Send Phase-1 2PC_PREPARE in parallel to all participating shards.
  const participants: ShardId[] =
    fromShard === toShard ? [fromShard] : [fromShard, toShard];

  for (const participantShard of participants) {
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_PREPARE',
      from: coordinatorId,
      to: participantShard,
      payload: {
        kind: 'twopc_prepare',
        txId,
        coordinatorId,
        participantShard,
        fromAccount: params.fromAccount,
        toAccount: params.toAccount,
        amount: params.amount,
        fencingToken,
      },
    });
  }

  return tx;
}

function handlePrepareOnShard(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  packet: VirtualPacket
): void {
  if (packet.payload.kind !== 'twopc_prepare') return;
  const { txId, coordinatorId, participantShard, fromAccount, toAccount, amount, fencingToken } =
    packet.payload;

  const shard = snapshot.shards[participantShard];
  const tx = snapshot.transactions[txId];
  if (!shard) return;

  if (!isNodeAlive(snapshot, shard.leaderNodeId)) {
    return;
  }

  if (
    tx &&
    (tx.status === 'aborted' ||
      tx.status === 'aborting' ||
      tx.status === 'committed' ||
      tx.status === 'committing')
  ) {
    return;
  }

  if (
    snapshot.protocolFlags.enableIdempotencyKeys &&
    (shard.appliedIdempotencyKeys.includes(`commit:${txId}`) ||
      shard.appliedIdempotencyKeys.includes(`abort:${txId}`))
  ) {
    return;
  }

  // Idempotent duplicate PREPARE delivery when tx is already prepared on this shard.
  if (snapshot.protocolFlags.enableIdempotencyKeys && shard.preparedTxIds.includes(txId)) {
    const lockKeys = [
      ...(shard.accounts[fromAccount] ? [fromAccount] : []),
      ...(shard.accounts[toAccount] && toAccount !== fromAccount ? [toAccount] : []),
    ];
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_VOTE_YES',
      from: shard.shardId,
      to: coordinatorId,
      causalParentEventId: packet.causalParentEventId,
      payload: {
        kind: 'twopc_vote',
        txId,
        shardId: shard.shardId,
        vote: 'yes',
        lockKeys,
      },
    });
    return;
  }

  // Fencing Token validation (unless disableFencingTokens is true).
  if (!snapshot.protocolFlags.disableFencingTokens && fencingToken < shard.highestFencingTokenSeen) {
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_VOTE_NO',
      from: shard.shardId,
      to: coordinatorId,
      causalParentEventId: packet.causalParentEventId,
      payload: {
        kind: 'twopc_vote',
        txId,
        shardId: shard.shardId,
        vote: 'no',
        reason: `Stale fencing token ${fencingToken} < highest seen ${shard.highestFencingTokenSeen}`,
        lockKeys: [],
      },
    });
    return;
  }

  const isSource = shard.accounts[fromAccount] !== undefined;
  const isDest = shard.accounts[toAccount] !== undefined;
  const lockTargets: string[] = [];
  if (isSource) lockTargets.push(fromAccount);
  if (isDest && toAccount !== fromAccount) lockTargets.push(toAccount);

  if (lockTargets.length === 0) {
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_VOTE_NO',
      from: shard.shardId,
      to: coordinatorId,
      payload: {
        kind: 'twopc_vote',
        txId,
        shardId: shard.shardId,
        vote: 'no',
        reason: `Account(s) not hosted on ${shard.shardId}`,
        lockKeys: [],
      },
    });
    return;
  }

  // Check pessimistic locks; if held by another active tx, insert WaitForEdge and pause prepare.
  for (const acctId of lockTargets) {
    const holder = shard.activeLocks[acctId];
    if (holder && holder !== txId) {
      addWaitForEdge(snapshot, {
        waitingTxId: txId,
        holdingTxId: holder,
        resourceAccountId: acctId,
        shardId: shard.shardId,
        sinceTick: snapshot.tick,
      });
      return;
    }
  }

  // Validate sufficient balance on source account.
  if (isSource) {
    const fromAcct = shard.accounts[fromAccount]!;
    if (fromAcct.balance < amount) {
      kernel.sendPacket(snapshot, prng, {
        protocol: '2pc',
        type: '2PC_VOTE_NO',
        from: shard.shardId,
        to: coordinatorId,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'twopc_vote',
          txId,
          shardId: shard.shardId,
          vote: 'no',
          reason: `Insufficient balance on ${fromAccount}: ${fromAcct.balance} < ${amount}`,
          lockKeys: [],
        },
      });
      return;
    }
  }

  // Acquire pessimistic locks & escrow funds.
  if (fencingToken > shard.highestFencingTokenSeen) {
    shard.highestFencingTokenSeen = fencingToken;
  }

  for (const acctId of lockTargets) {
    shard.activeLocks[acctId] = txId;
    const acct = shard.accounts[acctId]!;
    acct.lockedByTxId = txId;
    acct.lastFencingToken = fencingToken;
    acct.version += 1;
  }

  if (isSource) {
    const fromAcct = shard.accounts[fromAccount]!;
    fromAcct.balance -= amount;
    if (!snapshot.protocolFlags.allowNonAtomicTransfer) {
      fromAcct.escrowLocked = (fromAcct.escrowLocked ?? 0) + amount;
      shard.escrowTotal = (shard.escrowTotal ?? 0) + amount;
    }
    fromAcct.pendingDelta = -amount;
    appendWalRecord(snapshot, shard, {
      txId,
      operation: 'DEBIT_PREPARE',
      accountId: fromAccount,
      delta: -amount,
      fencingToken,
    });
  }

  if (isDest && (!isSource || toAccount !== fromAccount)) {
    const toAcct = shard.accounts[toAccount]!;
    toAcct.pendingDelta = amount;
    appendWalRecord(snapshot, shard, {
      txId,
      operation: 'CREDIT_PREPARE',
      accountId: toAccount,
      delta: amount,
      fencingToken,
    });
  }

  if (!shard.preparedTxIds.includes(txId)) {
    shard.preparedTxIds.push(txId);
  }

  // Clean any wait-for edge where this tx was waiting on this resource since it now owns the lock.
  snapshot.waitForGraph = snapshot.waitForGraph.filter(
    (e) => !(e.waitingTxId === txId && e.shardId === shard.shardId)
  );

  kernel.sendPacket(snapshot, prng, {
    protocol: '2pc',
    type: '2PC_VOTE_YES',
    from: shard.shardId,
    to: coordinatorId,
    causalParentEventId: packet.causalParentEventId,
    payload: {
      kind: 'twopc_vote',
      txId,
      shardId: shard.shardId,
      vote: 'yes',
      lockKeys: lockTargets,
    },
  });
}

function handleVoteOnCoordinator(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  packet: VirtualPacket
): void {
  if (packet.payload.kind !== 'twopc_vote') return;
  const { txId, shardId, vote, reason } = packet.payload;
  const tx = snapshot.transactions[txId];
  if (!tx) return;

  if (!isNodeAlive(snapshot, tx.coordinatorId)) {
    return;
  }

  if (
    tx.status === 'committing' ||
    tx.status === 'committed' ||
    tx.status === 'aborting' ||
    tx.status === 'aborted'
  ) {
    return;
  }

  if (vote === 'no') {
    tx.participantVotes[shardId] = 'no';
    triggerTransactionAbort(snapshot, kernel, prng, tx, reason ?? `Shard ${shardId} voted NO`);
    return;
  }

  if (tx.participantVotes[shardId] === 'yes') {
    return;
  }

  tx.participantVotes[shardId] = 'yes';
  tx.updatedTick = snapshot.tick;

  const allYes =
    tx.participantVotes[tx.fromShard] === 'yes' &&
    (tx.fromShard === tx.toShard || tx.participantVotes[tx.toShard] === 'yes');

  if (!allYes) {
    return;
  }

  tx.status = 'prepared';
  tx.status = 'committing';
  tx.updatedTick = snapshot.tick;

  const participants: ShardId[] =
    tx.fromShard === tx.toShard ? [tx.fromShard] : [tx.fromShard, tx.toShard];

  for (const pShard of participants) {
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_COMMIT',
      from: tx.coordinatorId,
      to: pShard,
      causalParentEventId: packet.causalParentEventId,
      payload: {
        kind: 'twopc_decision',
        txId: tx.txId,
        decision: 'commit',
        fencingToken: tx.fencingToken,
      },
    });
  }
}

function handleDecisionOnShard(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  packet: VirtualPacket
): void {
  if (packet.payload.kind !== 'twopc_decision') return;
  const { txId, decision, fencingToken } = packet.payload;
  const shardId = packet.to as ShardId;
  const shard = snapshot.shards[shardId];
  const tx = snapshot.transactions[txId];
  if (!shard || !tx) return;

  if (!isNodeAlive(snapshot, shard.leaderNodeId)) {
    return;
  }

  if (decision === 'abort') {
    abortShardPreparation(snapshot, kernel, prng, shard, tx);
    kernel.sendPacket(snapshot, prng, {
      protocol: '2pc',
      type: '2PC_ACK',
      from: shard.shardId,
      to: tx.coordinatorId,
      causalParentEventId: packet.causalParentEventId,
      payload: {
        kind: 'twopc_ack',
        txId: tx.txId,
        shardId: shard.shardId,
        finalizedStatus: 'aborted',
      },
    });
    return;
  }

  // Decision === 'commit'
  if (!snapshot.protocolFlags.disableFencingTokens && fencingToken < shard.highestFencingTokenSeen) {
    // Reject stale commit if fencing enforcement is active.
    return;
  }

  const commitKey = `commit:${txId}`;
  const alreadyCommitted = shard.appliedIdempotencyKeys.includes(commitKey);
  if (alreadyCommitted) {
    if (snapshot.protocolFlags.enableIdempotencyKeys) {
      kernel.sendPacket(snapshot, prng, {
        protocol: '2pc',
        type: '2PC_ACK',
        from: shard.shardId,
        to: tx.coordinatorId,
        causalParentEventId: packet.causalParentEventId,
        payload: {
          kind: 'twopc_ack',
          txId: tx.txId,
          shardId: shard.shardId,
          finalizedStatus: 'committed',
        },
      });
      return;
    }

    // Bug pathology when enableIdempotencyKeys is false: duplicate commit re-applies balance delta.
    if (shardId === tx.toShard) {
      const toAcct = shard.accounts[tx.toAccount];
      if (toAcct) {
        toAcct.balance += tx.amount;
        toAcct.version += 1;
        appendWalRecord(snapshot, shard, {
          txId: tx.txId,
          operation: 'TX_COMMIT',
          accountId: tx.toAccount,
          delta: tx.amount,
          fencingToken,
        });
      }
    } else if (shardId === tx.fromShard) {
      const fromAcct = shard.accounts[tx.fromAccount];
      if (fromAcct) {
        fromAcct.balance -= tx.amount;
        fromAcct.version += 1;
        appendWalRecord(snapshot, shard, {
          txId: tx.txId,
          operation: 'TX_COMMIT',
          accountId: tx.fromAccount,
          delta: -tx.amount,
          fencingToken,
        });
      }
    }
    return;
  }

  if (fencingToken > shard.highestFencingTokenSeen) {
    shard.highestFencingTokenSeen = fencingToken;
  }

  shard.appliedIdempotencyKeys.push(commitKey);
  shard.preparedTxIds = shard.preparedTxIds.filter((id) => id !== txId);

  if (shardId === tx.fromShard) {
    const fromAcct = shard.accounts[tx.fromAccount];
    if (fromAcct) {
      fromAcct.lastFencingToken = fencingToken;
      fromAcct.version += 1;
      fromAcct.pendingDelta = 0;
      if (snapshot.protocolFlags.allowNonAtomicTransfer) {
        fromAcct.escrowLocked = Math.max(0, (fromAcct.escrowLocked ?? 0) - tx.amount);
        shard.escrowTotal = Math.max(0, (shard.escrowTotal ?? 0) - tx.amount);
      }
      appendWalRecord(snapshot, shard, {
        txId: tx.txId,
        operation: 'TX_COMMIT',
        accountId: tx.fromAccount,
        delta: -tx.amount,
        fencingToken,
      });
    }
    releaseLockForAccount(snapshot, kernel, prng, shard, tx.fromAccount, txId);
  }

  if (shardId === tx.toShard) {
    const toAcct = shard.accounts[tx.toAccount];
    if (toAcct) {
      toAcct.lastFencingToken = fencingToken;
      toAcct.version += 1;
      toAcct.pendingDelta = 0;
      if (snapshot.protocolFlags.allowNonAtomicTransfer) {
        toAcct.balance += tx.amount;
      }
      appendWalRecord(snapshot, shard, {
        txId: tx.txId,
        operation: 'TX_COMMIT',
        accountId: tx.toAccount,
        delta: tx.amount,
        fencingToken,
      });
    }
    releaseLockForAccount(snapshot, kernel, prng, shard, tx.toAccount, txId);
  }

  tx.participantAcks[shardId] = true;
  if (snapshot.protocolFlags.allowNonAtomicTransfer) {
    const allAcked =
      Boolean(tx.participantAcks[tx.fromShard]) &&
      (tx.fromShard === tx.toShard || Boolean(tx.participantAcks[tx.toShard]));
    if (allAcked) {
      tx.status = 'committed';
      tx.updatedTick = snapshot.tick;
    }
  } else {
    finalizeAtomicCommitBarrierIfReady(snapshot, tx);
  }

  kernel.sendPacket(snapshot, prng, {
    protocol: '2pc',
    type: '2PC_ACK',
    from: shard.shardId,
    to: tx.coordinatorId,
    causalParentEventId: packet.causalParentEventId,
    payload: {
      kind: 'twopc_ack',
      txId: tx.txId,
      shardId: shard.shardId,
      finalizedStatus: tx.status === 'committed' ? 'committed' : 'committing',
    },
  });
}

function handleAckOnCoordinator(snapshot: ClusterSnapshot, packet: VirtualPacket): void {
  if (packet.payload.kind !== 'twopc_ack') return;
  const { txId, shardId, finalizedStatus } = packet.payload;
  const tx = snapshot.transactions[txId];
  if (!tx) return;
  if (tx.status === 'committed' || tx.status === 'aborted') {
    return;
  }

  tx.participantAcks[shardId] = true;
  const allAcked =
    Boolean(tx.participantAcks[tx.fromShard]) &&
    (tx.fromShard === tx.toShard || Boolean(tx.participantAcks[tx.toShard]));

  if (!allAcked) return;

  if (finalizedStatus === 'aborted' || tx.status === 'aborting') {
    tx.status = 'aborted';
    tx.updatedTick = snapshot.tick;
  } else if (tx.status === 'committing' || finalizedStatus === 'committed') {
    finalizeAtomicCommitBarrierIfReady(snapshot, tx);
    tx.status = 'committed';
    tx.updatedTick = snapshot.tick;
  }
}

function handleLeaseRenewOnShard(snapshot: ClusterSnapshot, packet: VirtualPacket): void {
  const shardId = packet.to as ShardId;
  const shard = snapshot.shards[shardId];
  if (!shard) return;

  let token = 0;
  if (packet.payload.kind === 'raft_client_cmd') {
    token = packet.payload.command.fencingToken ?? 0;
  } else if (packet.payload.kind === 'generic' && typeof packet.payload.data === 'object' && packet.payload.data !== null && !Array.isArray(packet.payload.data)) {
    const raw = packet.payload.data['fencingToken'];
    if (typeof raw === 'number') token = raw;
  }

  if (token > shard.highestFencingTokenSeen) {
    shard.highestFencingTokenSeen = token;
  }
  if (snapshot.raftNodes[packet.from] && isNodeAlive(snapshot, packet.from)) {
    shard.leaderNodeId = packet.from;
  }
}

/**
 * Dispatches incoming 2PC protocol packets (`2PC_PREPARE`, `2PC_VOTE_YES`, `2PC_VOTE_NO`,
 * `2PC_COMMIT`, `2PC_ABORT`, `2PC_ACK`, `FENCING_LEASE_RENEW`).
 */
export function handleTwoPCPacket(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  packet: VirtualPacket
): void {
  if (packet.corrupted) {
    return;
  }

  switch (packet.type) {
    case '2PC_PREPARE':
      handlePrepareOnShard(snapshot, kernel, prng, packet);
      break;
    case '2PC_VOTE_YES':
    case '2PC_VOTE_NO':
      handleVoteOnCoordinator(snapshot, kernel, prng, packet);
      break;
    case '2PC_COMMIT':
    case '2PC_ABORT':
      handleDecisionOnShard(snapshot, kernel, prng, packet);
      break;
    case '2PC_ACK':
      handleAckOnCoordinator(snapshot, packet);
      break;
    case 'FENCING_LEASE_RENEW':
      handleLeaseRenewOnShard(snapshot, packet);
      break;
    default:
      break;
  }
}

/**
 * Handles coordinator timeout for an in-flight 2PC transaction, aborting stalled prepares.
 */
export function handleTwoPCTimeout(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  txId: string
): void {
  const tx = snapshot.transactions[txId];
  if (!tx) return;
  if (tx.status === 'committed' || tx.status === 'aborted') {
    return;
  }
  if (snapshot.tick < tx.timeoutTick) {
    kernel.scheduleEvent(snapshot, {
      scheduledTick: tx.timeoutTick,
      kind: 'TWOPC_TX_TIMEOUT',
      targetNodeId: tx.coordinatorId,
      description: `2PC timeout guard for ${txId}`,
      data: { txId },
    });
    return;
  }
  if (!isNodeAlive(snapshot, tx.coordinatorId)) {
    return;
  }

  const participants: ShardId[] =
    tx.fromShard === tx.toShard ? [tx.fromShard] : [tx.fromShard, tx.toShard];

  // Durable 2PC decision retry: once committing or aborting, re-drive decision to unacked shards.
  if (tx.status === 'committing' || tx.status === 'aborting') {
    const decision = tx.status === 'committing' ? 'commit' : 'abort';
    const packetType = tx.status === 'committing' ? '2PC_COMMIT' : '2PC_ABORT';
    for (const sId of participants) {
      if (!tx.participantAcks[sId]) {
        kernel.sendPacket(snapshot, prng, {
          protocol: '2pc',
          type: packetType,
          from: tx.coordinatorId,
          to: sId,
          payload: {
            kind: 'twopc_decision',
            txId: tx.txId,
            decision,
            fencingToken: tx.fencingToken,
          },
        });
      }
    }
    tx.timeoutTick = snapshot.tick + 12;
    kernel.scheduleEvent(snapshot, {
      scheduledTick: tx.timeoutTick,
      kind: 'TWOPC_TX_TIMEOUT',
      targetNodeId: tx.coordinatorId,
      description: `2PC decision retry guard for ${txId}`,
      data: { txId },
    });
    return;
  }

  triggerTransactionAbort(snapshot, kernel, prng, tx, `Transaction ${txId} timed out at tick ${snapshot.tick}`);
}

/**
 * Performs DFS cycle detection over `snapshot.waitForGraph`.
 * When `enableDeadlockDetector` is enabled and cycles exist, deterministically selects the
 * youngest transaction in each cycle as victim, aborts it, releases locks, and wakes waiters.
 */
export function detectAndResolveDeadlocks(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG
): string[] {
  if (!snapshot.protocolFlags.enableDeadlockDetector || snapshot.waitForGraph.length === 0) {
    return [];
  }

  const abortedVictims: string[] = [];

  // Iteratively detect & abort youngest victim per cycle until Wait-For Graph is acyclic.
  while (true) {
    const adj = new Map<string, string[]>();
    const vertices = new Set<string>();

    for (const edge of snapshot.waitForGraph) {
      vertices.add(edge.waitingTxId);
      vertices.add(edge.holdingTxId);
      const list = adj.get(edge.waitingTxId) ?? [];
      if (!list.includes(edge.holdingTxId)) {
        list.push(edge.holdingTxId);
      }
      adj.set(edge.waitingTxId, list);
    }

    adj.forEach((list) => list.sort(compareStrings));
    const sortedVertices = Array.from(vertices).sort(compareStrings);

    const state = new Map<string, 0 | 1 | 2>(); // 0=unvisited, 1=visiting, 2=done
    const stack: string[] = [];
    let foundCycle: string[] | null = null;

    const dfs = (u: string): void => {
      if (foundCycle) return;
      state.set(u, 1);
      stack.push(u);

      const neighbors = adj.get(u) ?? [];
      for (const v of neighbors) {
        if (foundCycle) return;
        const vState = state.get(v) ?? 0;
        if (vState === 1) {
          const idx = stack.indexOf(v);
          foundCycle = stack.slice(idx);
          return;
        }
        if (vState === 0) {
          dfs(v);
        }
      }

      stack.pop();
      state.set(u, 2);
    };

    for (const node of sortedVertices) {
      if ((state.get(node) ?? 0) === 0) {
        dfs(node);
        if (foundCycle) break;
      }
    }

    if (!foundCycle || (foundCycle as string[]).length === 0) {
      break;
    }

    // Select youngest transaction (highest startedTick, tie-break highest txId).
    const cycleNodes = foundCycle as string[];
    const victimId = cycleNodes.slice().sort((a, b) => {
      const txA = snapshot.transactions[a];
      const txB = snapshot.transactions[b];
      const startA = txA?.startedTick ?? 0;
      const startB = txB?.startedTick ?? 0;
      if (startB !== startA) return startB - startA;
      return compareStrings(b, a);
    })[0]!;

    const victimTx = snapshot.transactions[victimId];
    abortedVictims.push(victimId);

    if (victimTx) {
      victimTx.status = 'aborted';
      victimTx.abortReason = `Aborted as youngest victim in Wait-For cycle [${cycleNodes.join(' -> ')}]`;
      victimTx.updatedTick = snapshot.tick;

      const participants: ShardId[] =
        victimTx.fromShard === victimTx.toShard
          ? [victimTx.fromShard]
          : [victimTx.fromShard, victimTx.toShard];

      for (const sId of participants) {
        const shard = snapshot.shards[sId];
        if (shard) {
          abortShardPreparation(snapshot, kernel, prng, shard, victimTx);
        }
        kernel.sendPacket(snapshot, prng, {
          protocol: '2pc',
          type: '2PC_ABORT',
          from: victimTx.coordinatorId,
          to: sId,
          payload: {
            kind: 'twopc_decision',
            txId: victimTx.txId,
            decision: 'abort',
            fencingToken: victimTx.fencingToken,
          },
        });
      }
    }

    const woken = removeWaitForEdgesForTx(snapshot, victimId);
    if (woken.length > 0) {
      wakeWaitingTransactions(snapshot, kernel, prng, woken);
    }
  }

  return abortedVictims;
}

/**
 * Applies a direct fenced command from a Raft leader (or stale Zombie Leader) onto a storage shard.
 * Rejects stale tokens when `disableFencingTokens` is false; accepts and exposes WAL regression
 * (and monetary corruption for stale transfers) when `disableFencingTokens` is true.
 */
export function applyDirectFencedCommand(
  snapshot: ClusterSnapshot,
  shardId: ShardId,
  command: RaftCommand,
  fencingToken: number
): { accepted: boolean; reason?: string } {
  const shard = snapshot.shards[shardId];
  if (!shard) {
    return { accepted: false, reason: `Shard ${shardId} not found` };
  }

  if (!snapshot.protocolFlags.disableFencingTokens && fencingToken < shard.highestFencingTokenSeen) {
    return {
      accepted: false,
      reason: `Rejected stale fencing token ${fencingToken} < shard highest ${shard.highestFencingTokenSeen}`,
    };
  }

  const isStaleZombieToken = fencingToken < shard.highestFencingTokenSeen;
  if (fencingToken > shard.highestFencingTokenSeen) {
    shard.highestFencingTokenSeen = fencingToken;
  }

  const accountKeys = Object.keys(shard.accounts).sort(compareStrings);
  const targetAccountId =
    command.fromAccount && shard.accounts[command.fromAccount]
      ? command.fromAccount
      : accountKeys[0];

  if (!targetAccountId) {
    return { accepted: false, reason: `Shard ${shardId} has no accounts` };
  }

  const acct = shard.accounts[targetAccountId]!;
  acct.lastFencingToken = fencingToken;
  acct.version += 1;

  if (command.kind === 'TRANSFER') {
    const amount = command.amount ?? 0;
    const toShardId = command.toAccount ? resolveAccountShard(snapshot, command.toAccount) : null;
    const toAcct =
      toShardId && command.toAccount ? snapshot.shards[toShardId]?.accounts[command.toAccount] : undefined;

    if (isStaleZombieToken || !toAcct) {
      // Zombie leader stale transfer overwrites/debits without atomic cross-shard coordination.
      const debit = Math.min(acct.balance, Math.max(0, amount));
      acct.balance -= debit;
      appendWalRecord(snapshot, shard, {
        txId: command.txId ?? command.id,
        operation: 'TX_COMMIT',
        accountId: acct.accountId,
        delta: -debit,
        fencingToken,
      });
    } else {
      const debit = Math.min(acct.balance, Math.max(0, amount));
      acct.balance -= debit;
      toAcct.balance += debit;
      toAcct.lastFencingToken = fencingToken;
      toAcct.version += 1;
      appendWalRecord(snapshot, shard, {
        txId: command.txId ?? command.id,
        operation: 'TX_COMMIT',
        accountId: acct.accountId,
        delta: -debit,
        fencingToken,
      });
    }
    return { accepted: true };
  }

  appendWalRecord(snapshot, shard, {
    txId: command.txId ?? command.id,
    operation: command.kind === 'LEASE_ACQUIRE' ? 'TX_COMMIT' : 'TX_PREPARE',
    accountId: acct.accountId,
    delta: 0,
    fencingToken,
  });

  return { accepted: true };
}

/**
 * Recovers WAL state and coordinator 2PC transactions when a node restarts after crash.
 * Demonstrates `disableWalRecovery` and `disable2PCDurableLog` failure modes when toggled.
 */
export function recoverShardsForNode(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  prng: DeterministicPRNG,
  nodeId: string
): void {
  const shardIds: ShardId[] = ['Shard-Alpha', 'Shard-Beta', 'Shard-Gamma'];
  for (const shardId of shardIds) {
    const shard = snapshot.shards[shardId];
    if (!shard || shard.leaderNodeId !== nodeId) continue;

    if (snapshot.protocolFlags.disableWalRecovery) {
      // Unpersisted WAL records and escrow state are lost across crash when WAL recovery is disabled.
      shard.wal = shard.wal.filter((rec) => rec.persisted);
      for (const txId of [...shard.preparedTxIds]) {
        const tx = snapshot.transactions[txId];
        for (const acct of Object.values(shard.accounts)) {
          if (acct.lockedByTxId === txId) {
            acct.escrowLocked = 0;
            acct.pendingDelta = 0;
            acct.lockedByTxId = null;
          }
        }
        delete shard.activeLocks[tx?.fromAccount ?? ''];
        delete shard.activeLocks[tx?.toAccount ?? ''];
        if (tx && tx.status !== 'committed') {
          tx.status = 'uncertain';
          tx.updatedTick = snapshot.tick;
        }
      }
      shard.escrowTotal = Object.values(shard.accounts).reduce(
        (acc, a) => acc + (a.escrowLocked ?? 0),
        0
      );
      shard.preparedTxIds = [];
    } else {
      // Durable WAL recovery safely rolls back hanging prepared transactions if not committed.
      for (const txId of [...shard.preparedTxIds]) {
        const tx = snapshot.transactions[txId];
        if (!tx || tx.status === 'preparing' || tx.status === 'aborting') {
          if (tx && tx.coordinatorId === nodeId) {
            // Defer to coordinator recovery below so 2PC_ABORT is broadcast to all participants.
            continue;
          }
          if (tx) {
            abortShardPreparation(snapshot, kernel, prng, shard, tx);
            if (tx.status === 'preparing') {
              triggerTransactionAbort(
                snapshot,
                kernel,
                prng,
                tx,
                `Participant ${shardId} aborted ${tx.txId} during durable WAL crash recovery`
              );
            } else {
              tx.status = 'aborted';
              tx.abortReason = 'Aborted during durable WAL crash recovery';
              tx.updatedTick = snapshot.tick;
            }
          }
        }
      }
    }
  }

  for (const tx of Object.values(snapshot.transactions)) {
    if (tx.coordinatorId !== nodeId) continue;
    if (tx.status === 'committed' || tx.status === 'aborted' || tx.status === 'uncertain') {
      continue;
    }

    if (snapshot.protocolFlags.disable2PCDurableLog) {
      tx.status = 'uncertain';
      tx.abortReason = `Coordinator ${nodeId} lost durable 2PC decision log across crash`;
      tx.updatedTick = snapshot.tick;
    } else if (tx.status === 'committing') {
      const participants: ShardId[] =
        tx.fromShard === tx.toShard ? [tx.fromShard] : [tx.fromShard, tx.toShard];
      for (const sId of participants) {
        if (!tx.participantAcks[sId]) {
          kernel.sendPacket(snapshot, prng, {
            protocol: '2pc',
            type: '2PC_COMMIT',
            from: nodeId,
            to: sId,
            payload: {
              kind: 'twopc_decision',
              txId: tx.txId,
              decision: 'commit',
              fencingToken: tx.fencingToken,
            },
          });
        }
      }
    } else {
      triggerTransactionAbort(
        snapshot,
        kernel,
        prng,
        tx,
        `Coordinator ${nodeId} aborted undecided ${tx.txId} on durable recovery`
      );
    }
  }
}

/**
 * Re-arms any coordinator 2PC timeout guards that expired while `nodeId` was SIGSTOP-paused.
 */
export function reschedulePendingCoordinatorTimeouts(
  snapshot: ClusterSnapshot,
  kernel: DESKernel,
  nodeId: string
): void {
  for (const tx of Object.values(snapshot.transactions)) {
    if (tx.coordinatorId !== nodeId) continue;
    if (tx.status === 'committed' || tx.status === 'aborted' || tx.status === 'uncertain') {
      continue;
    }
    const hasPending = snapshot.pendingEvents.some(
      (ev) =>
        ev.kind === 'TWOPC_TX_TIMEOUT' &&
        typeof ev.data === 'object' &&
        ev.data !== null &&
        !Array.isArray(ev.data) &&
        ev.data['txId'] === tx.txId &&
        ev.scheduledTick > snapshot.tick
    );
    if (!hasPending) {
      const nextTimeout = Math.max(snapshot.tick + 1, tx.timeoutTick);
      tx.timeoutTick = nextTimeout;
      kernel.scheduleEvent(snapshot, {
        scheduledTick: nextTimeout,
        kind: 'TWOPC_TX_TIMEOUT',
        targetNodeId: nodeId,
        description: `2PC timeout guard resumed for ${tx.txId}`,
        data: { txId: tx.txId },
      });
    }
  }
}
