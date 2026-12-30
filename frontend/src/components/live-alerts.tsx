"use client";

import { useCallback, useEffect, useState } from "react";
import dynamic from "next/dynamic";
import Link from "next/link";
const CaseGraph = dynamic(() => import("@/components/case-graph"), { ssr: false });
import type { ComponentProps } from "react";
import { Activity, ArrowRight } from "lucide-react";
import { Button } from "@/components/ui/button";
import { GlassPanel } from "@/components/glass-panel";
import { HypothesisBatches } from "@/components/hypothesis-batches";

type Transaction = {
  transaction_id: string; source_bank: string; source_account: string;
  destination_bank: string; destination_account: string; event_time: string;
  amount_paid: string; payment_currency: string; amount_received: string; receiving_currency: string;
};
type Signal = { alert_id: string; alert_type: string; observed: string; threshold: string; rule_version: string; transaction_id: string };
type Alert = {
  group_id: string; priority: "high" | "medium" | "low"; strategies: string[]; priority_basis: { label: string; priority: string }[]; signals: Signal[]; party: "sender" | "recipient";
  alert_id: string; alert_type: string; rule_version: string; source_dataset: string;
  bank_id: string; account_id: string; currency: string; observed: string; threshold: string;
  event_time: string; detected_at: string; window_start?: string; window_end?: string;
  transaction_available: boolean; transaction: Transaction; investigation_status: string;
  score: { score: number; model_version: string; feature_cutoff: string; scored_at: string; limitation: string } | null;
};
type StreamSettings = { window_minutes: number; fan_in: number; fan_out: number; count: number; window_amount: string; net_inflow: string; turnover_min: string; turnover_percent: string; currency: string; large_amount: string; large_currency: string };
type Policy = { label: string; enabled: boolean; priority: "low" | "medium" | "high" };
type Report = {
  case: { case_id: string; dataset: string; bank: string; account: string; start: string; end: string; selected_party?: string };
  stop_reason: string; conclusion: string; run_status?: string; trigger_transaction_id?: string; summary: string; limitations: string[]; next_steps: string[]; coverage?: { status: string; unexamined_tools: string[] };
  hypotheses: { id?: string; hypothesis: string; status: string; batch?: number; stop_reason?: string; evidence_refs?: number[]; assessment?: string }[];
  batches?: { batch: number; hypotheses: { hypothesis_id: string; status: string; stop_reason: string; questions: string[]; evidence_refs: number[]; tool_output_refs?: number[] }[] }[];
  events: { action: string; status: string; time: string; error?: string; batch?: number; hypothesis_id?: string }[];
  findings: { tool: string; verified_transaction_ids: string[]; batch?: number; hypothesis_id?: string; evidence_index?: number }[];
  evidence: unknown[]; validation_errors: unknown[];
  model: { requests: number; model_id: string; provider?: string };
};

const readable = (value: string) => value.replaceAll("_", " ");
const sourceTime = (value: string) => value.replace("T", " ").replace(/\.\d+$/, "");

const label = (type: string) => ({ fan_in: "Fan-in threshold", fan_out: "Fan-out threshold", large_transaction: "Large transaction" }[type] || type);

function TransactionEvidence({ transaction }: { transaction: Transaction }) {
  return <div className="rounded-xl border border-primary/30 bg-primary/5 p-4 text-sm"><p className="font-medium">Transaction evidence · {transaction.transaction_id}</p><p className="mt-2">{transaction.source_bank} / {transaction.source_account} → {transaction.destination_bank} / {transaction.destination_account}</p><p className="mt-1 tabular-nums">Paid {transaction.amount_paid} {transaction.payment_currency} · received {transaction.amount_received} {transaction.receiving_currency}</p><p className="mt-1 text-xs text-muted-foreground">{transaction.event_time} · source time</p></div>;
}

function AlertTransaction({ alert }: { alert: Alert }) {
  const [transaction, setTransaction] = useState<Transaction>();
  const [error, setError] = useState("");

  async function openTransaction() {
    setError("");
    const response = await fetch(`/api/backend/transactions?dataset=${encodeURIComponent(alert.source_dataset)}&transaction_id=${encodeURIComponent(alert.transaction.transaction_id)}`);
    const data = await response.json();
    if (!response.ok) { setError(data.detail || "Transaction evidence unavailable"); return; }
    setTransaction(data.result);
  }

  return <>
    <button type="button" className="break-all text-left font-medium text-primary underline" onClick={() => void openTransaction()}>{alert.transaction.transaction_id}</button>
    {transaction && <TransactionEvidence transaction={transaction} />}
    {error && <p className="text-sm text-destructive" role="alert">{error}</p>}
  </>;
}

function AlertGraph({ alert }: { alert: Alert }) {
  const [snapshot, setSnapshot] = useState<ComponentProps<typeof CaseGraph>["snapshot"]>();
  const [selected, setSelected] = useState(alert.transaction.transaction_id);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  async function openGraph() {
    setLoading(true);
    setError("");
    try {
      const response = await fetch(`/api/backend/alerts/${encodeURIComponent(alert.alert_id)}/graph-snapshot`, { method: "POST" });
      const data = await response.json();
      if (!response.ok) {
        setError(data.detail || "Graph unavailable.");
        return;
      }
      setSnapshot(data);
    } catch {
      setError("Graph unavailable. Try again.");
    } finally {
      setLoading(false);
    }
  }

  return snapshot
    ? <CaseGraph snapshot={snapshot} selected={selected} onSelect={setSelected} />
    : <div>
      <Button size="sm" variant="outline" disabled={loading || !alert.transaction_available} onClick={() => void openGraph()}>
        {loading ? "Preparing graph…" : "View local graph"}
      </Button>
      {loading && <span className="sr-only" role="status">Preparing local graph</span>}
      {error && <p className="mt-2 text-sm text-destructive" role="alert">{error}</p>}
    </div>;
}

export function LiveAlerts({ mode }: { mode: "alerts" | "investigator" }) {
  const reviewingAlerts = mode === "alerts";
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [streamSettings, setStreamSettings] = useState<StreamSettings>();
  const [streamStatus, setStreamStatus] = useState("");
  const [policies, setPolicies] = useState<Record<string, Policy>>({});
  const [policyStatus, setPolicyStatus] = useState("");
  const [selectedId, setSelectedId] = useState<string>();
  const [search, setSearch] = useState("");
  const [priorityFilter, setPriorityFilter] = useState("");
  const [statusFilter, setStatusFilter] = useState("");
  const [ruleFilter, setRuleFilter] = useState("");
  const [page, setPage] = useState(1);
  const [totalAlerts, setTotalAlerts] = useState(0);
  const [connection, setConnection] = useState("Connecting to alert stream…");
  const [archiveStatus, setArchiveStatus] = useState("unknown");
  const [unarchivedAlerts, setUnarchivedAlerts] = useState<number | null>(null);
  const [flink, setFlink] = useState("unknown");
  const [running, setRunning] = useState(false);
  const [error, setError] = useState("");
  const [queueStatus, setQueueStatus] = useState("");
  const [queued, setQueued] = useState<{alert_id: string; party: string; status: string; error: string | null; case_id: string | null}[]>([]);
  const [report, setReport] = useState<Report>();
  const [cases, setCases] = useState<{case_id: string; case_data: {bank: string; account: string}; status: string}[]>([]);
  const [caseId, setCaseId] = useState<string>();
  const [caseStatus, setCaseStatus] = useState("");
  const [progress, setProgress] = useState<{ action: string; status: string; time: string; error?: string; batch?: number; hypothesis_id?: string }[]>([]);
  const [decision, setDecision] = useState("");
  const [note, setNote] = useState("");
  const [graph, setGraph] = useState<ComponentProps<typeof CaseGraph>["snapshot"]>();
  const [graphError, setGraphError] = useState("");
  const [transactionId, setTransactionId] = useState<string | null>(null);
  const [transactionEvidence, setTransactionEvidence] = useState<Transaction>();
  const [windowHours, setWindowHours] = useState(24);
  const selectTransaction = useCallback((id: string) => setTransactionId(id), []);
  const [request, setRequest] = useState({dataset: "", bank: "", account: "", start: "", end: "", question: ""});
  const selected = alerts.find((alert) => alert.group_id === selectedId) ?? alerts[0];

  useEffect(() => {
    const params = new URLSearchParams({ page: String(page), page_size: "50" });
    if (search.trim()) params.set("search", search.trim());
    if (priorityFilter) params.set("priority", priorityFilter);
    if (statusFilter) params.set("status", statusFilter);
    if (ruleFilter) params.set("rule", ruleFilter);
    const stream = reviewingAlerts ? new EventSource(`/api/backend/alerts/stream?${params}`) : null;
    stream?.addEventListener("snapshot", (event) => {
      try { const data = JSON.parse((event as MessageEvent).data) as { alerts: Alert[]; total: number }; setAlerts(data.alerts); setTotalAlerts(data.total); setConnection("Connected"); }
      catch { setConnection("Invalid response from alert service"); }
    });
    stream?.addEventListener("unavailable", () => setConnection("Alert database unavailable"));
    if (stream) stream.onerror = () => setConnection("Disconnected · retrying");
    return () => stream?.close();
  }, [reviewingAlerts, page, priorityFilter, ruleFilter, search, statusFilter]);

  useEffect(() => {
    const controller = new AbortController();
    async function checkStatus() {
      if (reviewingAlerts) {
        try {
          const response = await fetch("/api/backend/status", { cache: "no-store", signal: controller.signal });
          if (!response.ok) throw new Error();
          const data = await response.json() as { database: string; flink: string; archive: { status: string; unarchived_alerts: number | null } };
          setFlink(data.flink);
          setArchiveStatus(data.archive.status);
          setUnarchivedAlerts(data.archive.unarchived_alerts);
          if (data.database !== "ready") setConnection(data.database === "schema_missing" ? "Alert schema not initialized" : "Alert database unavailable");
          else if (data.archive.status === "lagging") setConnection(`Evidence archive lagging · ${data.archive.unarchived_alerts} trigger(s) waiting`);
          else if (["not_running", "unavailable"].includes(data.archive.status)) setConnection(`Evidence archive ${data.archive.status.replaceAll("_", " ")}`);
        } catch { if (!controller.signal.aborted) setFlink("unavailable"); }
      }
      try {
        const response = await fetch("/api/backend/investigation-queue", { cache: "no-store", signal: controller.signal });
        if (response.ok) setQueued((await response.json()).items);
      } catch { /* The service status above shows connectivity failures. */ }
    }
    if (reviewingAlerts) {
      void fetch("/api/backend/stream-alert-settings").then(async (response) => {
        if (!response.ok) throw new Error();
        const data = await response.json();
        setStreamSettings(data.settings);
        setStreamStatus(data.saved ? "Saved settings apply to the next submitted Flink job." : "Defaults shown; the current job may use environment settings.");
      }).catch(() => setStreamStatus("Alert settings unavailable"));
      void fetch("/api/backend/alert-policies").then(async (response) => {
        if (!response.ok) throw new Error();
        setPolicies(await response.json());
      }).catch(() => setPolicyStatus("Priority settings unavailable"));
    }
    void checkStatus();
    void fetch("/api/backend/investigations").then(async (response) => {
      if (!response.ok) throw new Error();
      setCases((await response.json()).cases);
    }).catch(() => setCaseStatus("Saved investigations unavailable"));
    const timer = setInterval(checkStatus, 5000);
    return () => { controller.abort(); clearInterval(timer); };
  }, [reviewingAlerts]);

  function resetCase() {
    setCaseId(undefined);
    setReport(undefined);
    setGraph(undefined);
    setGraphError("");
    setTransactionId(null);
    setTransactionEvidence(undefined);
    setDecision("");
    setNote("");
    setCaseStatus("");
    setProgress([]);
  }

  async function waitForCase(id: string) {
    for (let attempt = 0; attempt < 180; attempt += 1) {
      const response = await fetch(`/api/backend/investigations/${encodeURIComponent(id)}`, { cache: "no-store" });
      const data = await response.json();
      if (!response.ok) throw new Error(data.detail || "Could not read investigation progress");
      setCaseStatus(data.error || data.status);
      setProgress(data.case?.progress || []);
      if (["completed", "partial"].includes(data.status)) return data;
      if (data.status === "failed") throw new Error(data.error || "Investigation failed");
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
    throw new Error("Investigation timed out; open the saved case to inspect its progress");
  }

  async function saveStreamSettings(event: React.FormEvent) {
    event.preventDefault();
    try {
      const response = await fetch("/api/backend/stream-alert-settings", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(streamSettings)});
      if (!response.ok) throw new Error("Could not save alert settings; check the values.");
      const data = await response.json(); setStreamSettings(data.settings);
      setStreamStatus("Saved for the next submitted Flink job. The running job has not changed.");
    } catch (error) { setStreamStatus(error instanceof Error ? error.message : "Alert settings unavailable"); }
  }

  async function savePolicy(id: string, policy: Policy) {
    setPolicyStatus("");
    try {
      const response = await fetch(`/api/backend/alert-policies/${id}`, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled: policy.enabled, priority: policy.priority }),
      });
      if (!response.ok) throw new Error("Could not save priority settings");
      setPolicies(await response.json());
      setPolicyStatus("Priority settings saved");
    } catch (error) { setPolicyStatus(error instanceof Error ? error.message : "Settings unavailable"); }
  }

  async function investigate(party: "sender" | "recipient") {
    if (!selected) return;
    setSelectedId(selected.group_id); setRunning(true); setError("");
    resetCase();
    try {
      const response = await fetch("/api/backend/investigations", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ alert_id: selected.alert_id, party, window_hours: windowHours }) });
      const data = await response.json();
      if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Investigation failed");
      setCaseId(data.case.case_id);
      const finished = await waitForCase(data.case.case_id);
      setReport(finished.report as Report);
      const casesResponse = await fetch("/api/backend/investigations");
      if (casesResponse.ok) setCases((await casesResponse.json()).cases);
    } catch (err) { setError(err instanceof Error ? err.message : "Investigation failed"); }
    finally { setRunning(false); }
  }

  async function enqueue(party: "sender" | "recipient") {
    if (!selected) return;
    setQueueStatus("");
    try {
      const response = await fetch("/api/backend/investigation-queue", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ alert_id: selected.alert_id, group_id: selected.group_id, party, window_hours: windowHours, priority: { high: 10, medium: 5, low: 0 }[selected.priority] }),
      });
      const item = await response.json();
      if (!response.ok) throw new Error(item.detail || "Queue unavailable");
      setQueueStatus(`Investigation ${readable(item.status)} for the ${party}.`);
    } catch (err) {
      setQueueStatus(err instanceof Error ? err.message : "Queue unavailable");
    }
  }

  async function retryQueued(alertId: string, party: string) {
    try {
      const response = await fetch("/api/backend/investigation-queue/retry", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ alert_id: alertId, party }),
      });
      if (!response.ok) throw new Error("Unable to retry investigation");
      setQueued((items) => items.map((item) => item.alert_id === alertId && item.party === party
        ? { ...item, status: "queued", error: null, case_id: null } : item));
    } catch (err) {
      setQueueStatus(err instanceof Error ? err.message : "Queue unavailable");
    }
  }

  async function showTransaction(id: string, dataset: string) {
    if (!caseId) return;
    setTransactionId(id); setGraphError("");
    await openTransaction(id, dataset);
    try {
      const response = await fetch(`/api/backend/investigations/${encodeURIComponent(caseId)}/graph`);
      if (!response.ok) throw new Error("No saved graph is available for this investigation.");
      const snapshot = await response.json();
      setGraph(snapshot);
      if (!snapshot.result.transactions.some((row: { transaction_id: string }) => row.transaction_id === id))
        setGraphError("This transaction is outside the saved graph.");
    } catch (err) { setGraphError(err instanceof Error ? err.message : "Graph unavailable"); }
  }

  async function openTransaction(id: string, dataset: string) {
    setGraphError("");
    setTransactionEvidence(undefined);
    const response = await fetch(`/api/backend/transactions?dataset=${encodeURIComponent(dataset)}&transaction_id=${encodeURIComponent(id)}`);
    const data = await response.json();
    if (!response.ok) { setGraphError(data.detail || "Transaction evidence unavailable"); return; }
    setTransactionEvidence(data.result);
    setTransactionId(id);
  }

  async function openCase(id: string) {
    setCaseStatus(""); setReport(undefined); setCaseId(id); setGraph(undefined); setGraphError(""); setTransactionId(null); setTransactionEvidence(undefined);
    try {
      const response = await fetch(`/api/backend/investigations/${encodeURIComponent(id)}`);
      if (!response.ok) throw new Error("Could not open investigation");
      const data = await response.json();
      setCaseStatus(data.error || data.status);
      setProgress(data.case?.progress || []);
      const savedReport = data.report ? { ...data.report, run_status: data.report.run_status || (["completed", "partial"].includes(data.status) ? data.status : undefined) } : undefined;
      setReport(savedReport);
      setDecision(data.disposition?.decision || "");
      setNote(data.disposition?.note || "");
    } catch (err) { setCaseStatus(err instanceof Error ? err.message : "Could not open investigation"); }
  }

  async function investigateOnDemand(event: React.FormEvent) {
    event.preventDefault(); setRunning(true); setError("");
    resetCase();
    try {
      const response = await fetch("/api/backend/investigations/on-demand", {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(request),
      });
      const data = await response.json();
      if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Investigation failed");
      setCaseId(data.case.case_id);
      const finished = await waitForCase(data.case.case_id);
      setReport(finished.report as Report);
      const casesResponse = await fetch("/api/backend/investigations");
      if (casesResponse.ok) setCases((await casesResponse.json()).cases);
    } catch (err) { setError(err instanceof Error ? err.message : "Investigation failed"); }
    finally { setRunning(false); }
  }

  async function saveDisposition() {
    if (!caseId) return;
    try {
      const response = await fetch(`/api/backend/investigations/${encodeURIComponent(caseId)}/disposition`, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ decision, note }),
      });
      if (!response.ok) throw new Error("Could not save disposition");
      setCaseStatus("Disposition saved");
    } catch (err) { setCaseStatus(err instanceof Error ? err.message : "Could not save disposition"); }
  }

  const reportedCase = report?.case.case_id;
  useEffect(() => {
    if (!reportedCase) return;
    const heading = document.getElementById("report-heading");
    heading?.focus({ preventScroll: true });
    heading?.scrollIntoView({ block: "start" });
  }, [reportedCase]);

  const investigationForm = (
    <section className="content-panel p-5">
      <h2 className="text-lg font-medium">Investigate an account</h2>
      <form className="mt-4 grid gap-3 sm:grid-cols-2" onSubmit={(event) => void investigateOnDemand(event)}>
        {(["dataset", "bank", "account", "start", "end", "question"] as const).map((field) =>
          <label key={field} className="text-sm capitalize">{field}
            <input required type={field === "start" || field === "end" ? "datetime-local" : "text"} className="mt-1 block w-full rounded bg-slate-800 p-2"
              placeholder={field === "question" ? "What should the investigation check?" : undefined}
              value={request[field]} onChange={(event) => setRequest({...request, [field]: event.target.value})} />
          </label>)}
        <div className="sm:col-span-2"><Button disabled={running} type="submit">{running ? "Investigating…" : "Run investigation"}</Button></div>
        {running && <div role="status"><p>Investigation running…</p>{progress.length > 0 && <ul className="mt-2 space-y-1 text-xs text-muted-foreground">{progress.map((event, index) => <li key={`${event.action}-${index}`}>{readable(event.action)}{event.batch && ` · batch ${event.batch} / ${event.hypothesis_id}`} · {event.status}{event.error && ` (${event.error})`}</li>)}</ul>}</div>}
        {error && <p role="alert" className="text-destructive">{error}</p>}
      </form>
    </section>
  );

  return <div className="space-y-5">
    {reviewingAlerts && <>
    <GlassPanel className="flex flex-wrap items-center gap-x-6 gap-y-2 px-5 py-4 text-sm" aria-live="polite"><span className="flex items-center gap-2"><Activity className="size-4 text-primary" aria-hidden="true" />{connection}</span><span className={archiveStatus === "ready" ? "text-emerald-300" : "text-amber-200"}>Evidence archive: {archiveStatus.replaceAll("_", " ")}{unarchivedAlerts ? ` · ${unarchivedAlerts.toLocaleString()} waiting` : ""}</span><span className="text-muted-foreground">Flink job: {flink === "running" ? "running" : flink === "not_running" ? "not running" : flink === "unavailable" ? "unavailable" : "checking"}</span><span className="text-xs text-muted-foreground">Showing {alerts.length} of {totalAlerts} account windows</span></GlassPanel>
    {flink !== "running" && <p className="text-sm text-muted-foreground">Previously loaded alerts may still be visible.</p>}
    <div className="grid items-start gap-4 lg:grid-cols-[minmax(0,0.8fr)_minmax(0,1.2fr)]">
      <section className="content-panel min-w-0 p-5" aria-labelledby="alerts-heading"><div className="mb-3 flex items-baseline justify-between gap-2"><h2 id="alerts-heading" className="text-lg font-medium">Account windows</h2><span className="text-xs text-muted-foreground">Page {page}</span></div>
        <label className="block text-xs text-muted-foreground">Search loaded alerts
          <input type="search" disabled={running} value={search} onChange={(event) => { setSearch(event.target.value); setPage(1); setQueueStatus(""); }} placeholder="Account, bank, transaction or rule" className="mt-1 mb-3 w-full rounded-lg border border-white/10 bg-black/15 px-3 py-2 text-sm text-foreground" />
        </label>
        <div className="mb-3 grid gap-2 sm:grid-cols-3">
          <label className="text-xs text-muted-foreground">Priority<select value={priorityFilter} onChange={(event) => { setPriorityFilter(event.target.value); setPage(1); }} className="mt-1 block w-full rounded bg-slate-800 p-2 text-sm"><option value="">All</option><option value="high">High</option><option value="medium">Medium</option><option value="low">Low</option></select></label>
          <label className="text-xs text-muted-foreground">Status<select value={statusFilter} onChange={(event) => { setStatusFilter(event.target.value); setPage(1); }} className="mt-1 block w-full rounded bg-slate-800 p-2 text-sm"><option value="">All</option><option value="not_queued">Not queued</option><option value="queued">Queued</option><option value="running">Running</option><option value="completed">Completed</option><option value="partial">Partial</option><option value="failed">Failed</option></select></label>
          <label className="text-xs text-muted-foreground">Rule<select value={ruleFilter} onChange={(event) => { setRuleFilter(event.target.value); setPage(1); }} className="mt-1 block w-full rounded bg-slate-800 p-2 text-sm"><option value="">All rules</option><option value="fan_in">Fan-in</option><option value="fan_out">Fan-out</option><option value="large_transaction">Large transaction</option><option value="high_turnover">High turnover</option></select></label>
        </div>
        {alerts.length === 0 ? <p className="rounded-xl border border-white/10 bg-black/10 p-5 text-sm text-muted-foreground">{connection === "Connected" ? "No alerts match these filters." : "Waiting for alert data."}</p> :
        <ul className="max-h-[42rem] space-y-2 overflow-y-auto pr-1">{alerts.map((a) => <li key={a.group_id}><button type="button" disabled={running} onClick={() => { setSelectedId(a.group_id); setReport(undefined); setError(""); setCaseId(undefined); setGraph(undefined); setGraphError(""); setTransactionId(null); setTransactionEvidence(undefined); }} aria-pressed={selected?.group_id === a.group_id} className={`w-full rounded-2xl border p-4 text-left transition-colors disabled:cursor-wait ${selected?.group_id === a.group_id ? "border-primary/50 bg-primary/10" : "border-white/10 bg-black/10 hover:bg-white/5"}`}><span className="flex flex-wrap items-center justify-between gap-2"><span className={`text-sm font-medium ${a.priority === "high" ? "text-red-300" : a.priority === "medium" ? "text-amber-300" : "text-slate-300"}`}>{a.priority.toUpperCase()} · {a.strategies.at(-1) || label(a.alert_type)}</span><span className="text-xs text-muted-foreground">{sourceTime(a.event_time)}</span></span><span className="mt-2 block text-sm">{a.bank_id} / {a.account_id} <span className="text-muted-foreground">· {a.source_dataset}</span></span><span className="mt-2 block text-xs text-muted-foreground">{a.signals.length} {a.signals.length === 1 ? "signal" : "signals"} · {readable(a.investigation_status)}</span></button></li>)}</ul>}
        <div className="mt-3 flex items-center justify-between"><Button size="sm" variant="outline" disabled={page === 1} onClick={() => setPage(page - 1)}>Previous</Button><span className="text-xs text-muted-foreground">{totalAlerts ? `${(page - 1) * 50 + 1}–${Math.min(page * 50, totalAlerts)} of ${totalAlerts}` : "0 results"}</span><Button size="sm" variant="outline" disabled={page * 50 >= totalAlerts} onClick={() => setPage(page + 1)}>Next</Button></div>
      </section>
      <section className="content-panel min-w-0 p-5" aria-labelledby="details-heading"><h2 id="details-heading" className="text-lg font-medium">Alert evidence</h2>
        {!selected ? <p className="mt-5 text-sm text-muted-foreground">Select an alert to see the transaction and investigation options.</p> : <div className="mt-5 space-y-5"><div className="rounded-2xl border border-white/10 bg-black/15 p-4 text-sm"><p className="font-medium">{selected.priority.toUpperCase()} priority · {selected.strategies.at(-1) || label(selected.alert_type)}</p><p className="mt-2 text-xs text-muted-foreground">Priority basis: {selected.priority_basis.map((item) => `${item.label} (${item.priority})`).join("; ")}. Signal count explains evidence volume, not risk by itself.</p><p className="mt-2 text-xs text-muted-foreground">Rule signals indicate what to review. The window alone does not establish the order or source of funds.</p><details className="mt-3 text-sm"><summary className="cursor-pointer">Rule evidence ({selected.signals.length})</summary><ul className="mt-2 max-h-48 space-y-1 overflow-auto text-xs">{selected.signals.map((signal) => <li key={signal.alert_id}>{label(signal.alert_type)} · observed {signal.observed} · threshold {signal.threshold} · {signal.rule_version} · transaction {signal.transaction_id}</li>)}</ul></details></div><div className="rounded-2xl border border-white/10 bg-black/15 p-4 text-sm"><p className="text-xs text-muted-foreground">Trigger transaction</p><AlertTransaction key={`${selected.group_id}:${selected.alert_id}`} alert={selected} /><p className="mt-2 text-muted-foreground">{selected.transaction.event_time} · source local time, timezone unknown</p><div className="mt-4 grid gap-3 sm:grid-cols-2"><div><p className="text-xs text-muted-foreground">Sender</p><p className="mt-1 break-all">{selected.transaction.source_bank} / {selected.transaction.source_account}</p></div><div><p className="text-xs text-muted-foreground">Recipient</p><p className="mt-1 break-all">{selected.transaction.destination_bank} / {selected.transaction.destination_account}</p></div></div><p className="mt-4 tabular-nums">Paid {selected.transaction.amount_paid} {selected.transaction.payment_currency} <ArrowRight className="inline size-4" aria-hidden="true" /> received {selected.transaction.amount_received} {selected.transaction.receiving_currency}</p>{selected.window_start && <p className="mt-3 text-xs text-muted-foreground">Event-time window: {sourceTime(selected.window_start)} to {selected.window_end && sourceTime(selected.window_end)}</p>}</div>
          <div><p className="text-sm font-medium">Investigate flagged account</p><p className="mt-1 text-xs leading-5 text-muted-foreground">The trigger stays fixed; widen the source-time window when earlier evidence may matter.</p><label className="mt-3 block max-w-48 text-xs text-muted-foreground">Investigation window<select value={windowHours} onChange={(event) => setWindowHours(Number(event.target.value))} className="mt-1 block w-full rounded bg-slate-800 p-2 text-sm"><option value={24}>24 hours</option><option value={72}>3 days</option><option value={168}>7 days</option><option value={720}>30 days</option></select></label><div className="mt-3 flex flex-wrap gap-2"><Button size="sm" disabled={running || !selected.transaction_available} onClick={() => void investigate(selected.party)}>Run investigation</Button><Button size="sm" variant="outline" disabled={!selected.transaction_available} onClick={() => void enqueue(selected.party)}>Add to queue</Button></div>{queueStatus && <p className="mt-2 text-sm" role="status">{queueStatus}</p>}{!selected.transaction_available && <p className="mt-2 text-xs text-muted-foreground">Waiting for the trigger transaction to be archived; investigation and queue are disabled.</p>}{running && <div className="mt-3 text-sm text-primary" role="status"><p>Running investigation…</p>{progress.length > 0 && <ul className="mt-2 space-y-1 text-xs text-muted-foreground">{progress.map((event, index) => <li key={`${event.action}-${index}`}>{readable(event.action)}{event.batch && ` · batch ${event.batch} / ${event.hypothesis_id}`} · {event.status}</li>)}</ul>}</div>}{error && <p className="mt-3 text-sm text-destructive" role="alert">{error}</p>}</div>
          <div><AlertGraph key={selected.alert_id} alert={selected} /><Link className="mt-3 inline-block text-sm text-primary underline" href={`/graph?alert_id=${encodeURIComponent(selected.alert_id)}`}>Open this evidence in Graph explorer</Link></div>
        </div>}
      </section>
    </div>
    <div className="flex flex-wrap gap-4 text-sm"><Link className="text-primary underline" href="/investigator">Open investigation workspace</Link></div>
    <details className="content-panel p-4">
    <summary className="cursor-pointer font-medium">Alert configuration</summary>
    <section className="mt-4 border-t border-white/10 p-2" aria-labelledby="stream-settings-heading">
      <h2 id="stream-settings-heading" className="text-lg font-medium">Alert thresholds and window</h2>
      <p className="mt-2 text-sm text-muted-foreground">Settings take effect only when a new Flink job is submitted. Existing alerts remain unchanged. Hourly account statistics keep their separate one-hour window.</p>
      {streamSettings && <form onSubmit={(event) => void saveStreamSettings(event)} className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        {([ ["window_minutes", "Alert window (minutes)", 1], ["fan_in", "Distinct senders", 1], ["fan_out", "Distinct receivers", 1], ["count", "Transaction count (0 disables)", 0], ["window_amount", "Window amount (0 disables)", 0], ["net_inflow", "Net inflow (0 disables)", 0], ["turnover_min", "Turnover minimum (0 disables)", 0], ["turnover_percent", "Turnover max net percent", 0], ["large_amount", "Large transaction threshold", 0] ] as const).map(([field, title, min]) => <label key={field} className="text-sm">{title}<input required type="number" min={min} step={field === "window_minutes" || field === "fan_in" || field === "fan_out" || field === "count" ? "1" : "any"} max={field === "window_minutes" ? 1440 : field === "turnover_percent" ? 100 : undefined} value={streamSettings[field]} onChange={(event) => setStreamSettings({...streamSettings, [field]: event.target.value})} className="mt-1 block w-full rounded bg-slate-800 p-2" /></label>)}
        {([ ["currency", "Window amount currency"], ["large_currency", "Large transaction currency"] ] as const).map(([field, title]) => <label key={field} className="text-sm">{title}<input required value={streamSettings[field]} onChange={(event) => setStreamSettings({...streamSettings, [field]: event.target.value})} className="mt-1 block w-full rounded bg-slate-800 p-2" /></label>)}
        <div><Button type="submit" size="sm">Save for next job</Button></div>
      </form>}
      {streamStatus && <p className="mt-3 text-sm" role="status">{streamStatus}</p>}
    </section>
    <section className="mt-4 border-t border-white/10 p-2" aria-labelledby="policy-heading">
      <h2 id="policy-heading" className="text-lg font-medium">Priority templates</h2>
      <p className="mt-2 text-sm text-muted-foreground">Experimental priorities for review, not proof of crime. Amount and count thresholds are configured in the Flink job before submission.</p>
      <div className="mt-4 space-y-3">{Object.entries(policies).map(([id, policy]) => <div key={id} className="flex flex-wrap items-center gap-3 text-sm">
        <label className="flex min-w-64 items-center gap-2"><input type="checkbox" checked={policy.enabled} onChange={(event) => void savePolicy(id, {...policy, enabled: event.target.checked})} />{policy.label}</label>
        <label>Priority <select aria-label={`${policy.label} priority`} value={policy.priority} className="ml-2 rounded bg-slate-800 p-2" onChange={(event) => void savePolicy(id, {...policy, priority: event.target.value as Policy["priority"]})}>
          <option value="low">Low</option><option value="medium">Medium</option><option value="high">High</option>
        </select></label>
      </div>)}</div>{policyStatus && <p role="status" className="mt-3 text-sm">{policyStatus}</p>}
    </section>
    </details>
    </>}
    {!reviewingAlerts && !report && investigationForm}
    {!reviewingAlerts && <>
    <section className="content-panel p-5">
      <h2 className="text-lg font-medium">Investigation queue</h2>
      {queued.length === 0 ? <p className="mt-3 text-sm text-muted-foreground">No queued investigations.</p> :
        <ul className="mt-3 space-y-2">{queued.map((item) => <li className="text-sm" key={`${item.alert_id}-${item.party}`}>{item.alert_id} · {item.party} · {item.status}{item.error ? ` · ${item.error}` : ""}{item.case_id && <button type="button" className="ml-2 underline" onClick={() => void openCase(item.case_id!)}>Open case</button>}{["failed", "partial"].includes(item.status) && <button type="button" className="ml-2 underline" onClick={() => void retryQueued(item.alert_id, item.party)}>Retry</button>}</li>)}</ul>}
    </section>
    <section className="content-panel p-5">
      <h2 className="text-lg font-medium">Saved investigations</h2>
      {cases.length === 0 ? <p className="mt-3 text-sm text-muted-foreground">No saved investigations available.</p> :
        <ul className="mt-3 space-y-2">{cases.map((item) => <li key={item.case_id}>
          <button type="button" className="flex w-full flex-wrap items-center justify-between gap-2 rounded-lg border border-white/10 px-3 py-2 text-left text-sm hover:bg-white/5" aria-pressed={caseId === item.case_id} disabled={running} onClick={() => void openCase(item.case_id)}>
            <span>{item.case_data.bank} / {item.case_data.account}</span><span className="capitalize text-muted-foreground">{item.status}</span>
          </button>
        </li>)}</ul>}
    </section>
    </>}
    {caseStatus && (!report || !["completed", "partial"].includes(caseStatus)) && <p className="text-sm text-muted-foreground" role="status">{caseStatus}</p>}
    {report && (
      <section className="content-panel space-y-5 p-5 md:p-7" aria-labelledby="report-heading">
        <header>
          <p className="text-xs text-muted-foreground">Investigation report{report.case.selected_party && ` · ${report.case.selected_party}`}</p>
          <h2 id="report-heading" tabIndex={-1} className="mt-1 scroll-mt-6 text-xl font-semibold">{report.case.bank} / {report.case.account}</h2>
          <p className="mt-2 text-sm text-muted-foreground">{sourceTime(report.case.start)} to {sourceTime(report.case.end)} · source time</p>
        </header>
        <div className="rounded-xl border border-white/10 bg-black/15 p-4 text-sm">
          <div className="grid gap-3 sm:grid-cols-3"><div><p className="text-xs text-muted-foreground">Run status</p><p className="mt-1 font-semibold capitalize">{readable(report.run_status || "completed")}</p></div><div><p className="text-xs text-muted-foreground">Investigation conclusion</p><p className="mt-1 font-semibold capitalize">{readable(report.conclusion)}</p></div><div><p className="text-xs text-muted-foreground">Data coverage</p><p className="mt-1 font-semibold capitalize">{readable(report.coverage?.status || "partial")}</p></div></div>
          <p className="mt-3 text-muted-foreground">Stop reason: {readable(report.stop_reason)} · {report.model.requests} model {report.model.requests === 1 ? "request" : "requests"}</p>
          {report.model.provider === "scripted" && <p className="mt-2 text-amber-200">Offline scripted investigation · no AI model was called.</p>}
          <p className="mt-3 leading-6">{report.summary.replace(/([.!?]):\s+(supported|proposed|rejected|inconclusive)\./gi, " — $2.")}</p>
          {report.stop_reason === "tool_budget_exhausted" && <p className="mt-2 text-amber-200">The tool budget ended the run; unexamined tools: {report.coverage?.unexamined_tools.map(readable).join(", ") || "none reported"}.</p>}
        </div>
        {report.trigger_transaction_id && <p className="text-sm">Trigger evidence: <button type="button" className="font-mono text-primary underline" onClick={() => void openTransaction(report.trigger_transaction_id!, report.case.dataset)}>{report.trigger_transaction_id}</button> <Link className="ml-2 text-primary underline" href={`/graph?case_id=${encodeURIComponent(caseId || report.case.case_id)}`}>Open graph</Link></p>}
        {transactionEvidence && <TransactionEvidence transaction={transactionEvidence} />}
        <div>
          <h3 className="text-sm font-semibold">Verified transaction references</h3>
          {report.findings.length ? <ul className="mt-2 space-y-2 text-sm text-muted-foreground">{report.findings.map((finding) => (
            <li key={`${finding.tool}-${finding.batch ?? "legacy"}-${finding.hypothesis_id ?? ""}-${finding.evidence_index ?? ""}`}>
              <details className="rounded-lg border border-white/10 p-3">
                <summary className="cursor-pointer">{readable(finding.tool)}{finding.batch && ` · batch ${finding.batch} / ${finding.hypothesis_id}`} · {finding.verified_transaction_ids.length} transactions</summary>
                <div className="mt-2 flex max-h-40 flex-wrap gap-2 overflow-auto">{finding.verified_transaction_ids.map((id) => <Button key={id} size="sm" variant="outline" onClick={() => void showTransaction(id, report.case.dataset)}>{id}</Button>)}</div>
              </details>
            </li>
          ))}</ul> : <p className="mt-2 text-sm text-muted-foreground">No additional verified findings.</p>}
          {graphError && <p className="mt-3 text-sm text-destructive" role="status">{graphError}</p>}
          {graph && <div className="mt-4"><CaseGraph snapshot={graph} selected={transactionId} onSelect={selectTransaction} /></div>}
        </div>
        <div className="grid items-start gap-3 md:grid-cols-2">
          <details className="rounded-lg border border-white/10 p-3 text-sm">
            <summary className="cursor-pointer font-medium">Hypotheses ({report.hypotheses.length})</summary>
            <HypothesisBatches hypotheses={report.hypotheses} batches={report.batches} />
          </details>
          <details className="rounded-lg border border-white/10 p-3 text-sm">
            <summary className="cursor-pointer font-medium">Tool activity ({report.events.length})</summary>
            <ul className="mt-3 space-y-2 text-muted-foreground">{report.events.map((event, index) => <li key={`${event.action}-${index}`}>{readable(event.action)}{event.batch && ` · batch ${event.batch} / ${event.hypothesis_id}`} · {event.status}{event.error && ` (${event.error})`}</li>)}</ul>
          </details>
        </div>
        {report.next_steps.length > 0 && <div><h3 className="text-sm font-semibold">Next steps</h3><ul className="mt-2 list-disc space-y-1 pl-5 text-sm text-muted-foreground">{report.next_steps.map((step) => <li key={step}>{step}</li>)}</ul></div>}
        <details className="text-sm" open><summary className="cursor-pointer font-medium">Evidence and limitations</summary><p className="mt-2 text-muted-foreground">{report.limitations.join(" ")} {report.validation_errors.length > 0 && `${report.validation_errors.length} evidence validation errors.`}</p><div className="mt-3 space-y-2">{report.evidence.map((item, index) => <details id={`case-evidence-${index}`} key={index} className="scroll-mt-6 rounded-xl border border-white/10 p-3"><summary className="cursor-pointer">Evidence #{index}{typeof item === "object" && item && "tool" in item ? ` · ${String(item.tool)}` : ""}</summary><pre className="mt-2 max-h-72 overflow-auto rounded-xl bg-black/25 p-4 text-xs">{JSON.stringify(item, null, 2)}</pre></details>)}</div></details>
      </section>
    )}
      {caseId && <div className="content-panel space-y-3 p-5">
        <h2 className="text-lg font-medium">Analyst disposition</h2>
        <label className="block text-sm">Decision
          <select className="ml-3 rounded bg-slate-800 p-2" value={decision} onChange={(event) => setDecision(event.target.value)}>
            <option value="" disabled>Select a decision</option>
            <option value="accepted">Accept evidence</option><option value="further_review">Further review</option><option value="closed">Close case</option>
          </select>
        </label>
        <label className="block text-sm">Note
          <textarea className="mt-2 block w-full rounded bg-slate-800 p-2" value={note} maxLength={2000} onChange={(event) => setNote(event.target.value)} />
        </label>
        <Button size="sm" disabled={!decision} onClick={() => void saveDisposition()}>Save disposition</Button>
      </div>}
    {!reviewingAlerts && report && investigationForm}
  </div>;
}
