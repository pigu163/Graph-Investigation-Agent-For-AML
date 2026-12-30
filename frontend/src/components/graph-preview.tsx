"use client";

import Link from "next/link";
import dynamic from "next/dynamic";
import { useEffect, useState } from "react";
import { useSearchParams } from "next/navigation";
import { Button } from "@/components/ui/button";
import type { ComponentProps } from "react";

const CaseGraph = dynamic(() => import("@/components/case-graph"), { ssr: false });

const TransactionGraph = dynamic(() => import("@/components/transaction-graph"), {
  ssr: false,
  loading: () => <p className="p-6 text-sm text-muted-foreground" role="status">Loading graph renderer…</p>,
});

export function GraphPreview() {
  const params = useSearchParams();
  const alertId = params.get("alert_id");
  const caseId = params.get("case_id");
  const endpoint = alertId
    ? `/api/backend/alerts/${encodeURIComponent(alertId)}/graph-snapshot`
    : caseId ? `/api/backend/investigations/${encodeURIComponent(caseId)}/graph` : null;
  const [loaded, setLoaded] = useState<{ endpoint: string; snapshot?: ComponentProps<typeof CaseGraph>["snapshot"]; error?: string; missingTrigger?: boolean }>();
  const [selected, setSelected] = useState<string | null>(null);
  const [enabled, setEnabled] = useState(false);
  useEffect(() => {
    if (!endpoint) return;
    const controller = new AbortController();
    fetch(endpoint, { method: alertId ? "POST" : "GET", signal: controller.signal })
      .then(async (response) => {
        const data = await response.json();
        if (!response.ok) throw new Error(data.detail || "Graph unavailable");
        const trigger = data.trigger_transaction_id;
        const found = data.result.transactions.some((row: { transaction_id: string }) => row.transaction_id === trigger);
        setSelected(trigger ? (found ? trigger : null) : data.result.transactions[0]?.transaction_id || null);
        setLoaded({ endpoint, snapshot: data, missingTrigger: !!trigger && !found });
      })
      .catch((reason: Error) => { if (!controller.signal.aborted) setLoaded({ endpoint, error: reason.message }); });
    return () => controller.abort();
  }, [endpoint, alertId]);
  if (endpoint && loaded?.endpoint === endpoint && loaded.snapshot) return <>
    {loaded.missingTrigger && <p role="status" className="mb-3 text-sm text-amber-200">The alert trigger transaction is not included in this graph.</p>}
    <CaseGraph snapshot={loaded.snapshot} selected={selected} onSelect={setSelected} />
  </>;
  if (endpoint) return <section className="content-panel p-6"><p role="status" className="text-sm text-muted-foreground">{loaded?.endpoint === endpoint && loaded.error || "Loading transaction graph…"}</p></section>;
  return (
    <section className="content-panel overflow-hidden" aria-labelledby="graph-preview-title">
      <div className="flex flex-wrap items-center justify-between gap-4 border-b border-white/10 p-6">
        <div><h2 id="graph-preview-title" className="font-medium">Synthetic preview</h2><p className="mt-2 text-xs text-muted-foreground">Sample accounts and transactions for exploring the controls.</p></div>
        <Button variant="outline" onClick={() => setEnabled(!enabled)}>{enabled ? "Hide sample graph" : "Show sample graph"}</Button>
      </div>
      {enabled ? <TransactionGraph /> : <p className="p-8 text-sm text-muted-foreground">For actual transaction evidence, open a local graph from <Link href="/alerts" className="text-primary underline">Risk alerts</Link> or an existing report in <Link href="/investigator" className="text-primary underline">AI investigator</Link>.</p>}
    </section>
  );
}
