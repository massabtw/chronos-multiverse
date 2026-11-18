import type { Metadata } from 'next';
import React from 'react';
import './globals.css';

export const metadata: Metadata = {
  title: 'Chronos Multiverse — Deterministic Distributed Systems Engine & TLA+ Prover',
  description:
    'Deterministic discrete-event distributed systems workbench combining Raft consensus, sharded 2PC ledger, CRDT anti-entropy gossip, Hybrid Logical Clocks, TLA+ invariant verification, multiverse time-travel branching, and SHA-256 Merkle proofs.',
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>): React.ReactElement {
  return (
    <html lang="en" className="dark">
      <body className="min-h-screen bg-obsidian text-slate-100 antialiased selection:bg-cyan-400/20 selection:text-cyan-100 chronos-grid-bg">
        {children}
      </body>
    </html>
  );
}
