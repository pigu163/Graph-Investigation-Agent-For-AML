"use client";

import { useEffect, useRef, useState } from "react";
import { MultiDirectedGraph } from "graphology";
import Sigma from "sigma";

type Row = { transaction_id: string; source_bank: string; source_account: string; destination_bank: string; destination_account: string; amount_paid: string; payment_currency: string; amount_received: string; receiving_currency: string; event_time: string };
type Snapshot = { result: { nodes: {bank_id: string; account_id: string}[]; transactions: Row[] }; scope: {truncated: boolean; truncation_reason?: string}; limitations: string[]; query: {start: string}; snapshot_id?: string; event_cutoff?: string };
const accountKey = (bank: string, account: string) => JSON.stringify([bank, account]);

export default function CaseGraph({ snapshot, selected, onSelect }: { snapshot: Snapshot; selected: string | null; onSelect: (id: string) => void }) {
  const container = useRef<HTMLDivElement>(null);
  const renderer = useRef<Sigma | null>(null);
  const [error, setError] = useState("");
  const [search, setSearch] = useState("");
  const [focusSelection, setFocusSelection] = useState(false);
  useEffect(() => {
    if (!container.current || !snapshot.result.nodes.length) return;
    const graph = new MultiDirectedGraph();
    snapshot.result.nodes.forEach((node, index) => {
      const angle = 2 * Math.PI * index / snapshot.result.nodes.length;
      graph.addNode(accountKey(node.bank_id, node.account_id), { x: Math.cos(angle), y: Math.sin(angle), label: `${node.bank_id} / ${node.account_id}`, size: snapshot.result.nodes.length > 30 ? 3 : 8, color: "#b3c7ff" });
    });
    snapshot.result.transactions.forEach((row) => graph.addDirectedEdgeWithKey(row.transaction_id, accountKey(row.source_bank, row.source_account), accountKey(row.destination_bank, row.destination_account), { size: 3, color: "#849abf", type: "arrow" }));
    try {
      const instance = new Sigma(graph, container.current, { enableEdgeEvents: true, labelColor: { color: "#eef2fa" } });
      renderer.current = instance;
      instance.on("clickEdge", ({ edge }) => onSelect(edge));
      return () => { instance.kill(); renderer.current = null; };
    } catch {
      queueMicrotask(() => setError("Graph rendering unavailable. Use the transaction list below."));
    }
  }, [snapshot, onSelect]);
  useEffect(() => {
    const instance = renderer.current;
    if (!instance) return;
    const selectedRow = snapshot.result.transactions.find((item) => item.transaction_id === selected);
    const endpoints = selectedRow ? [accountKey(selectedRow.source_bank, selectedRow.source_account), accountKey(selectedRow.destination_bank, selectedRow.destination_account)] : [];
    instance.setSetting("edgeReducer", (id, attrs) => ({...attrs, hidden: focusSelection && !!selectedRow && id !== selected, color: id === selected ? "#f2c786" : "#849abf", size: id === selected ? 5 : 1}));
    instance.setSetting("nodeReducer", (id, attrs) => ({...attrs, hidden: focusSelection && !!selectedRow && !endpoints.includes(id), forceLabel: endpoints.includes(id), label: snapshot.result.nodes.length > 30 && !endpoints.includes(id) ? "" : attrs.label, color: endpoints.includes(id) ? "#f2c786" : attrs.color}));
  }, [selected, snapshot, focusSelection]);
  const row = snapshot.result.transactions.find((item) => item.transaction_id === selected);
  const { nodes, transactions } = snapshot.result;
  const matchingTransactions = transactions.filter((item) => `${item.transaction_id} ${item.source_bank} ${item.source_account} ${item.destination_bank} ${item.destination_account}`.toLowerCase().includes(search.toLowerCase()));
  return <section className="rounded-xl border border-white/10 bg-black/15 p-4">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h2 className="text-base font-semibold">{snapshot.snapshot_id ? "Local transaction graph" : "Investigation graph"}</h2>
      <button type="button" className="rounded-lg border border-white/15 px-3 py-1.5 text-xs hover:bg-white/10" disabled={!!error || !nodes.length} onClick={() => renderer.current?.getCamera().setState({ x: 0.5, y: 0.5, ratio: 1, angle: 0 })}>Reset view</button>
    </div>
    <p className="mt-1 text-xs text-muted-foreground">{nodes.length} {nodes.length === 1 ? "account" : "accounts"} · {transactions.length} {transactions.length === 1 ? "transaction" : "transactions"}</p>
    {snapshot.event_cutoff && <p className="mt-1 text-xs text-muted-foreground">{snapshot.query.start.replace("T", " ")} to {snapshot.event_cutoff.replace("T", " ")} · source time</p>}
    {snapshot.scope.truncated && <p className="mt-2 text-xs text-amber-200">This graph is incomplete because the {snapshot.scope.truncation_reason === "max_nodes" ? "account limit" : "graph limit"} was reached. Other transactions may be omitted.</p>}
    <label className="mt-3 flex items-center gap-2 text-sm"><input type="checkbox" checked={focusSelection} onChange={(event) => setFocusSelection(event.target.checked)} disabled={!selected} /> Show selected transaction only</label>
    <div ref={container} className={`mt-3 h-[280px] rounded-lg bg-[#0a1020] ${error || !nodes.length ? "hidden" : ""}`} role="img" aria-label="Directed transaction graph. Use the transaction list to select an edge." />
    {error && <p className="mt-2 text-sm" role="status">{error}</p>}
    {!!nodes.length && !error && <p className="mt-2 text-xs text-muted-foreground">Drag to pan · scroll to zoom · amber marks the selected transaction</p>}
    {row && <div className="mt-3 space-y-1 rounded-lg border border-white/10 p-3 text-sm [overflow-wrap:anywhere]" aria-live="polite">
      <p className="font-medium">{row.transaction_id}</p>
      <p>{row.source_bank} / {row.source_account} → {row.destination_bank} / {row.destination_account}</p>
      <p className="tabular-nums">Paid {row.amount_paid} {row.payment_currency} · received {row.amount_received} {row.receiving_currency}</p>
      <p className="text-xs text-muted-foreground">{row.event_time.replace("T", " ")} · source time</p>
    </div>}
    <details className="mt-3 text-sm">
      <summary className="cursor-pointer">Transactions ({transactions.length})</summary>
      <label className="mt-2 block text-xs text-muted-foreground">Search transaction or account<input className="mt-1 block w-full rounded-md border border-white/15 bg-transparent p-2 text-foreground" value={search} onChange={(event) => setSearch(event.target.value)} /></label>
      <p className="mt-2 text-xs text-muted-foreground">{matchingTransactions.length} of {transactions.length} transactions</p>
      <ul className="mt-2 max-h-40 space-y-1 overflow-auto">
        {matchingTransactions.map((item) => <li key={item.transaction_id}><button className="rounded-md px-2 py-1 text-primary hover:bg-white/10 aria-pressed:bg-primary/15" onClick={() => onSelect(item.transaction_id)} aria-pressed={selected === item.transaction_id}>{item.transaction_id} · {item.source_account} → {item.destination_account}</button></li>)}
      </ul>
    </details>
    <details className="mt-2 text-xs text-muted-foreground">
      <summary className="cursor-pointer">Graph limitations</summary>
      <p className="mt-2">{snapshot.limitations.join(" ")}</p>
    </details>
  </section>;
}
