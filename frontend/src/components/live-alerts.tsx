"use client";

import { useCallback, useEffect, useState } from "react";
import dynamic from "next/dynamic";
const CaseGraph = dynamic(() => import("@/components/case-graph"), { ssr: false });
import type { ComponentProps } from "react";
import { Activity, AlertTriangle, ArrowRight, ShieldAlert } from "lucide-react";
import { Button } from "@/components/ui/button";
import { GlassPanel } from "@/components/glass-panel";
import { MonitoringSummary } from "@/components/monitoring-summary";

type Transaction = {
  transaction_id: string; source_bank: string; source_account: string;
  destination_bank: string; destination_account: string; event_time: string;
  amount_paid: string; payment_currency: string; amount_received: string; receiving_currency: string;
};
type Signal = { alert_id: string; alert_type: string; observed: string; threshold: string; rule_version: string; transaction_id: string };
type Alert = {
  group_id: string; priority: "high" | "medium" | "low"; strategies: string[]; signals: Signal[]; party: "sender" | "recipient";
  alert_id: string; alert_type: string; rule_version: string; source_dataset: string;
  bank_id: string; account_id: string; currency: string; observed: string; threshold: string;
  event_time: string; detected_at: string; window_start?: string; window_end?: string;
  transaction_available: boolean; transaction: Transaction;
  score: { score: number; model_version: string; feature_cutoff: string; scored_at: string; limitation: string } | null;
};
type StreamSettings = { window_minutes: number; fan_in: number; fan_out: number; count: number; window_amount: string; net_inflow: string; turnover_min: string; turnover_percent: string; currency: string; large_amount: string; large_currency: string };
type Policy = { label: string; enabled: boolean; priority: "low" | "medium" | "high" };
type Report = {
  case: { case_id: string; bank: string; account: string; start: string; end: string; selected_party?: string };
  stop_reason: string; summary: string; limitations: string[]; next_steps: string[];
  hypotheses: { hypothesis: string; status: string }[];
  events: { action: string; status: string; time: string; error?: string }[];
  findings: { tool: string; verified_transaction_ids: string[] }[];
  evidence: unknown[]; validation_errors: unknown[];
  model: { requests: number; model_id: string };
};

const label = (type: string) => ({ fan_in: "Fan-in threshold", fan_out: "Fan-out threshold", large_transaction: "Large transaction" }[type] || type);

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

export function LiveAlerts() {
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [streamSettings, setStreamSettings] = useState<StreamSettings>();
  const [streamStatus, setStreamStatus] = useState("");
  const [policies, setPolicies] = useState<Record<string, Policy>>({});
  const [policyStatus, setPolicyStatus] = useState("");
  const [selectedId, setSelectedId] = useState<string>();
  const [connection, setConnection] = useState("Connecting to alert stream…");
  const [flink, setFlink] = useState("unknown");
  const [running, setRunning] = useState(false);
  const [error, setError] = useState("");
  const [queueStatus, setQueueStatus] = useState("");
  const [queued, setQueued] = useState<{alert_id: string; party: string; status: string; error: string | null; case_id: string | null}[]>([]);
  const [report, setReport] = useState<Report>();
  const [cases, setCases] = useState<{case_id: string; case_data: {bank: string; account: string}; status: string}[]>([]);
  const [caseId, setCaseId] = useState<string>();
  const [caseStatus, setCaseStatus] = useState("");
  const [decision, setDecision] = useState("accepted");
  const [note, setNote] = useState("");
  const [graph, setGraph] = useState<ComponentProps<typeof CaseGraph>["snapshot"]>();
  const [graphError, setGraphError] = useState("");
  const [transactionId, setTransactionId] = useState<string | null>(null);
  const selectTransaction = useCallback((id: string) => setTransactionId(id), []);
  const [request, setRequest] = useState({dataset: "", bank: "", account: "", start: "", end: "", question: ""});
  const rankedAlerts = alerts;
  const selected = alerts.find((a) => a.group_id === selectedId) || alerts[0];

  useEffect(() => {
    const stream = new EventSource("/api/backend/alerts/stream");
    stream.addEventListener("snapshot", (event) => {
      try { setAlerts((JSON.parse((event as MessageEvent).data) as { alerts: Alert[] }).alerts); setConnection("Connected"); }
      catch { setConnection("Invalid response from alert service"); }
    });
    stream.addEventListener("unavailable", () => setConnection("Alert database unavailable"));
    stream.onerror = () => setConnection("Disconnected · retrying");
    const controller = new AbortController();
    async function checkStatus() {
      try {
        const response = await fetch("/api/backend/status", { cache: "no-store", signal: controller.signal });
        if (!response.ok) throw new Error();
        const data = await response.json() as { database: string; flink: string };
        setFlink(data.flink);
        if (data.database !== "ready") setConnection(data.database === "schema_missing" ? "Alert schema not initialized" : "Alert database unavailable");
      } catch { if (!controller.signal.aborted) setFlink("unavailable"); }
      try {
        const response = await fetch("/api/backend/investigation-queue", { cache: "no-store", signal: controller.signal });
        if (response.ok) setQueued((await response.json()).items);
      } catch { /* The service status above shows connectivity failures. */ }
    }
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
    void checkStatus();
    void fetch("/api/backend/investigations").then(async (response) => {
      if (!response.ok) throw new Error();
      setCases((await response.json()).cases);
    }).catch(() => setCaseStatus("Saved investigations unavailable"));
    const timer = setInterval(checkStatus, 5000);
    return () => { controller.abort(); clearInterval(timer); stream.close(); };
  }, []);

  function resetCase() {
    setCaseId(undefined);
    setReport(undefined);
    setGraph(undefined);
    setGraphError("");
    setTransactionId(null);
    setDecision("accepted");
    setNote("");
    setCaseStatus("");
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
      const response = await fetch("/api/backend/investigations", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ alert_id: selected.alert_id, party }) });
      const data = await response.json();
      if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Investigation failed");
      setReport(data as Report);
      setCaseId(data.case.case_id);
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
        body: JSON.stringify({ alert_id: selected.alert_id, group_id: selected.group_id, party, priority: { high: 10, medium: 5, low: 0 }[selected.priority] }),
      });
      const item = await response.json();
      if (!response.ok) throw new Error(item.detail || "Queue unavailable");
      setQueueStatus(`${party}: ${item.status}`);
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

  async function showTransaction(id: string) {
    if (!caseId) return;
    setTransactionId(id); setGraphError("");
    try {
      const response = await fetch(`/api/backend/investigations/${encodeURIComponent(caseId)}/graph`);
      if (!response.ok) throw new Error("No saved graph is available for this investigation.");
      const snapshot = await response.json();
      setGraph(snapshot);
      if (!snapshot.result.transactions.some((row: { transaction_id: string }) => row.transaction_id === id))
        setGraphError("This transaction is outside the saved graph.");
    } catch (err) { setGraphError(err instanceof Error ? err.message : "Graph unavailable"); }
  }

  async function openCase(id: string) {
    setCaseStatus(""); setReport(undefined); setCaseId(id); setGraph(undefined); setGraphError(""); setTransactionId(null);
    try {
      const response = await fetch(`/api/backend/investigations/${encodeURIComponent(id)}`);
      if (!response.ok) throw new Error("Could not open investigation");
      const data = await response.json();
      setCaseStatus(data.error || data.status);
      setReport(data.report || undefined);
      setDecision(data.disposition?.decision || "accepted");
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
      setReport(data as Report); setCaseId(data.case.case_id);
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

  return <div className="space-y-6">
    <header className="pt-3 md:pt-6"><p className="mb-3 text-xs tracking-[.2em] text-primary uppercase">Monitoring / live rules</p><h1 className="text-3xl font-semibold tracking-tight md:text-4xl">Transaction alerts</h1><p className="mt-3 max-w-2xl text-sm leading-6 text-muted-foreground">Rule crossings from the Flink transaction stream. Select an alert to inspect the triggering transaction and investigate either account.</p></header>
    <MonitoringSummary />
    <GlassPanel className="flex flex-wrap items-center gap-x-6 gap-y-2 px-5 py-4 text-sm" aria-live="polite"><span className="flex items-center gap-2"><Activity className="size-4 text-primary" aria-hidden="true" />{connection}</span><span className="text-muted-foreground">Flink job: {flink === "running" ? "running" : flink === "not_running" ? "not running" : flink === "unavailable" ? "unavailable" : "checking"}</span><span className="text-xs text-muted-foreground">Up to 100 account windows · experimental rule priorities</span></GlassPanel>
    {flink !== "running" && <p className="text-sm text-muted-foreground">Live monitoring is not confirmed. Previously saved alerts may still be shown.</p>}
    <div className="grid gap-5 xl:grid-cols-[minmax(0,1.1fr)_minmax(360px,0.9fr)]">
      <section className="content-panel min-w-0 p-5" aria-labelledby="alerts-heading"><div className="mb-5 flex items-center justify-between"><div><p className="text-xs tracking-[.16em] text-muted-foreground uppercase">Rule crossings</p><h2 id="alerts-heading" className="mt-1 text-lg font-medium">Prioritized account windows</h2></div><ShieldAlert className="size-5 text-primary" aria-hidden="true" /></div>
        {alerts.length === 0 ? <p className="rounded-xl border border-white/10 bg-black/10 p-5 text-sm text-muted-foreground">{connection === "Connected" ? "No alerts in the current result." : "No alert data available while the connection is unavailable."}</p> :
        <ul className="max-h-[42rem] space-y-2 overflow-y-auto pr-1">{rankedAlerts.map((a) => <li key={a.group_id}><button type="button" disabled={running} onClick={() => { setSelectedId(a.group_id); setReport(undefined); setError(""); setCaseId(undefined); setGraph(undefined); setGraphError(""); setTransactionId(null); }} aria-pressed={selected?.group_id === a.group_id} className={`w-full rounded-2xl border p-4 text-left transition-colors disabled:cursor-wait ${selected?.group_id === a.group_id ? "border-primary/50 bg-primary/10" : "border-white/10 bg-black/10 hover:bg-white/5"}`}><span className="flex flex-wrap items-center justify-between gap-2"><span className={`text-sm font-medium ${a.priority === "high" ? "text-red-300" : a.priority === "medium" ? "text-amber-300" : "text-slate-300"}`}>⚠ {a.priority.toUpperCase()} · {a.strategies.at(-1) || label(a.alert_type)}</span><span className="text-xs text-muted-foreground">{a.event_time} · source time</span></span><span className="mt-2 block text-sm">{a.bank_id} / {a.account_id} <span className="text-muted-foreground">· {a.source_dataset}</span></span><span className="mt-2 block text-xs text-muted-foreground">{a.signals.length} rule signals · {a.currency} · {a.window_start} to {a.window_end}</span></button></li>)}</ul>}
      </section>
      <section className="content-panel min-w-0 p-5" aria-labelledby="details-heading"><p className="text-xs tracking-[.16em] text-muted-foreground uppercase">Evidence</p><h2 id="details-heading" className="mt-1 text-lg font-medium">Priority and evidence</h2>
        {!selected ? <p className="mt-5 text-sm text-muted-foreground">Select an alert to see the transaction and investigation options.</p> : <div className="mt-5 space-y-5"><div className="rounded-2xl border border-white/10 bg-black/15 p-4 text-sm"><p className="font-medium">{selected.priority.toUpperCase()} priority · {selected.strategies.at(-1) || "Single rule signal"}</p><p className="mt-2 text-xs text-muted-foreground">Experimental investigation priority, not proof of wrongdoing. Same-window activity does not establish transaction order or common funds.</p><ul className="mt-3 space-y-1 text-xs">{selected.signals.map((signal) => <li key={signal.alert_id}>{label(signal.alert_type)} · observed {signal.observed} · threshold {signal.threshold} · {signal.rule_version} · transaction {signal.transaction_id}</li>)}</ul></div><div className="rounded-2xl border border-white/10 bg-black/15 p-4 text-sm"><p className="text-xs text-muted-foreground">Investigation anchor transaction</p><p className="break-all font-medium">{selected.transaction.transaction_id}</p><p className="mt-2 text-muted-foreground">{selected.transaction.event_time} · source local time, timezone unknown</p><div className="mt-4 grid gap-3 sm:grid-cols-2"><div><p className="text-xs text-muted-foreground">Sender</p><p className="mt-1 break-all">{selected.transaction.source_bank} / {selected.transaction.source_account}</p></div><div><p className="text-xs text-muted-foreground">Recipient</p><p className="mt-1 break-all">{selected.transaction.destination_bank} / {selected.transaction.destination_account}</p></div></div><p className="mt-4 tabular-nums">Paid {selected.transaction.amount_paid} {selected.transaction.payment_currency} <ArrowRight className="inline size-4" aria-hidden="true" /> received {selected.transaction.amount_received} {selected.transaction.receiving_currency}</p>{selected.window_start && <p className="mt-3 text-xs text-muted-foreground">Event-time window: {selected.window_start} to {selected.window_end}</p>}</div>
          <div><p className="text-sm font-medium">Choose how to review</p><p className="mt-1 text-xs leading-5 text-muted-foreground">Review the signals and transaction above yourself, or start an Agent investigation for the flagged account. The Agent uses the 24 hours ending at the anchor transaction and may return a partial report.</p><div className="mt-3 flex flex-wrap gap-2"><Button size="sm" disabled={running || !selected.transaction_available} onClick={() => void investigate(selected.party)}>Agent review</Button><Button size="sm" variant="outline" onClick={() => void enqueue(selected.party)}>Queue Agent review</Button></div>{queueStatus && <p className="mt-2 text-sm" role="status">{queueStatus}</p>}{!selected.transaction_available && <p className="mt-2 text-xs text-muted-foreground">Waiting for the trigger transaction to be archived.</p>}{running && <p className="mt-3 text-sm text-primary" role="status">Investigation running; waiting for the Agent report…</p>}{error && <p className="mt-3 text-sm text-destructive" role="alert">{error}</p>}</div>
          <AlertGraph key={selected.alert_id} alert={selected} />
        </div>}
      </section>
    </div>
    <section className="content-panel p-5" aria-labelledby="stream-settings-heading">
      <h2 id="stream-settings-heading" className="text-lg font-medium">Alert thresholds and window</h2>
      <p className="mt-2 text-sm text-muted-foreground">Settings take effect only when a new Flink job is submitted. Existing alerts remain unchanged. Hourly account statistics keep their separate one-hour window.</p>
      {streamSettings && <form onSubmit={(event) => void saveStreamSettings(event)} className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        {([ ["window_minutes", "Alert window (minutes)", 1], ["fan_in", "Distinct senders", 1], ["fan_out", "Distinct receivers", 1], ["count", "Transaction count (0 disables)", 0], ["window_amount", "Window amount (0 disables)", 0], ["net_inflow", "Net inflow (0 disables)", 0], ["turnover_min", "Turnover minimum (0 disables)", 0], ["turnover_percent", "Turnover max net percent", 0], ["large_amount", "Large transaction threshold", 0] ] as const).map(([field, title, min]) => <label key={field} className="text-sm">{title}<input required type="number" min={min} step={field === "window_minutes" || field === "fan_in" || field === "fan_out" || field === "count" ? "1" : "any"} max={field === "window_minutes" ? 1440 : field === "turnover_percent" ? 100 : undefined} value={streamSettings[field]} onChange={(event) => setStreamSettings({...streamSettings, [field]: event.target.value})} className="mt-1 block w-full rounded bg-slate-800 p-2" /></label>)}
        {([ ["currency", "Window amount currency"], ["large_currency", "Large transaction currency"] ] as const).map(([field, title]) => <label key={field} className="text-sm">{title}<input required value={streamSettings[field]} onChange={(event) => setStreamSettings({...streamSettings, [field]: event.target.value})} className="mt-1 block w-full rounded bg-slate-800 p-2" /></label>)}
        <div><Button type="submit" size="sm">Save for next job</Button></div>
      </form>}
      {streamStatus && <p className="mt-3 text-sm" role="status">{streamStatus}</p>}
    </section>
    <section className="content-panel p-5" aria-labelledby="policy-heading">
      <h2 id="policy-heading" className="text-lg font-medium">Priority templates</h2>
      <p className="mt-2 text-sm text-muted-foreground">Experimental priorities for review, not proof of crime. Amount and count thresholds are configured in the Flink job before submission.</p>
      <div className="mt-4 space-y-3">{Object.entries(policies).map(([id, policy]) => <div key={id} className="flex flex-wrap items-center gap-3 text-sm">
        <label className="flex min-w-64 items-center gap-2"><input type="checkbox" checked={policy.enabled} onChange={(event) => void savePolicy(id, {...policy, enabled: event.target.checked})} />{policy.label}</label>
        <label>Priority <select aria-label={`${policy.label} priority`} value={policy.priority} className="ml-2 rounded bg-slate-800 p-2" onChange={(event) => void savePolicy(id, {...policy, priority: event.target.value as Policy["priority"]})}>
          <option value="low">Low</option><option value="medium">Medium</option><option value="high">High</option>
        </select></label>
      </div>)}</div>{policyStatus && <p role="status" className="mt-3 text-sm">{policyStatus}</p>}
    </section>
    <section className="content-panel p-5">
      <h2 className="text-lg font-medium">Investigate an account</h2>
      <form className="mt-4 grid gap-3 sm:grid-cols-2" onSubmit={(event) => void investigateOnDemand(event)}>
        {(["dataset", "bank", "account", "start", "end", "question"] as const).map((field) =>
          <label key={field} className="text-sm capitalize">{field}
            <input required type={field === "start" || field === "end" ? "datetime-local" : "text"} className="mt-1 block w-full rounded bg-slate-800 p-2"
              value={request[field]} onChange={(event) => setRequest({...request, [field]: event.target.value})} />
          </label>)}
        <Button disabled={running} type="submit">Investigate</Button>
        {running && <p role="status">Investigation running…</p>}
        {error && <p role="alert" className="text-destructive">{error}</p>}
      </form>
    </section>
    <section className="content-panel p-5">
      <h2 className="text-lg font-medium">Investigation queue</h2>
      {queued.length === 0 ? <p className="mt-3 text-sm text-muted-foreground">No queued investigations.</p> :
        <ul className="mt-3 space-y-2">{queued.map((item) => <li className="text-sm" key={`${item.alert_id}-${item.party}`}>{item.alert_id} · {item.party} · {item.status}{item.error ? ` · ${item.error}` : ""}{item.case_id && <button type="button" className="ml-2 underline" onClick={() => void openCase(item.case_id!)}>Open case</button>}{["failed", "partial"].includes(item.status) && <button type="button" className="ml-2 underline" onClick={() => void retryQueued(item.alert_id, item.party)}>Retry</button>}</li>)}</ul>}
    </section>
    <section className="content-panel p-5">
      <h2 className="text-lg font-medium">Saved investigations</h2>
      {cases.length === 0 ? <p className="mt-3 text-sm text-muted-foreground">No saved investigations available.</p> :
        <ul className="mt-3 space-y-2">{cases.map((item) => <li key={item.case_id}>
          <button type="button" className="text-left text-sm underline" onClick={() => void openCase(item.case_id)}>
            {item.case_data.bank} / {item.case_data.account} · {item.status} · {item.case_id}
          </button>
        </li>)}</ul>}
      {caseStatus && <p className="mt-3 text-sm" role="status">{caseStatus}</p>}
      {caseId && <div className="mt-4 space-y-3">
        <label className="block text-sm">Decision
          <select className="ml-3 rounded bg-slate-800 p-2" value={decision} onChange={(event) => setDecision(event.target.value)}>
            <option value="accepted">Accept evidence</option><option value="further_review">Further review</option><option value="closed">Close case</option>
          </select>
        </label>
        <label className="block text-sm">Note
          <textarea className="mt-2 block w-full rounded bg-slate-800 p-2" value={note} maxLength={2000} onChange={(event) => setNote(event.target.value)} />
        </label>
        <Button size="sm" onClick={() => void saveDisposition()}>Save disposition</Button>
      </div>}
    </section>
    {report && <section className="content-panel p-5 md:p-7" aria-labelledby="report-heading"><div className="flex items-start gap-3"><AlertTriangle className="mt-1 size-5 shrink-0 text-chart-4" aria-hidden="true" /><div><p className="text-xs tracking-[.16em] text-muted-foreground uppercase">Investigation report · {report.case.selected_party}</p><h2 id="report-heading" className="mt-1 text-xl font-medium">{report.case.bank} / {report.case.account}</h2><p className="mt-2 text-sm text-muted-foreground">{report.case.start} to {report.case.end} · stop: {report.stop_reason} · {report.model.requests} model requests</p></div></div><p className="mt-5 text-sm leading-6">{report.summary}</p><div className="mt-5 grid gap-4 md:grid-cols-2"><div><h3 className="text-sm font-medium">Hypotheses</h3><ul className="mt-2 space-y-2 text-sm text-muted-foreground">{report.hypotheses.map((h) => <li key={h.hypothesis}>{h.hypothesis}: {h.status.replaceAll("_", " ")}</li>)}</ul></div><div><h3 className="text-sm font-medium">Actual tool events</h3><ul className="mt-2 space-y-2 text-sm text-muted-foreground">{report.events.map((e, i) => <li key={`${e.action}-${i}`}>{e.action}: {e.status}{e.error ? ` (${e.error})` : ""}</li>)}</ul></div></div><div className="mt-5"><h3 className="text-sm font-medium">Verified transaction references</h3>{report.findings.length ? <ul className="mt-2 space-y-2 break-all text-sm text-muted-foreground">{report.findings.map((f) => <li key={f.tool}>{f.tool}: {f.verified_transaction_ids.length ? f.verified_transaction_ids.map((id) => <button key={id} className="ml-2 text-primary underline" onClick={() => void showTransaction(id)}>{id}</button>) : "No transaction references"}</li>)}</ul> : <p className="mt-2 text-sm text-muted-foreground">No verified findings returned.</p>}</div><details className="mt-5 text-sm"><summary className="cursor-pointer font-medium">Inspect full tool evidence ({report.evidence.length})</summary><pre className="mt-3 max-h-96 overflow-auto rounded-xl bg-black/25 p-4 text-xs">{JSON.stringify(report.evidence, null, 2)}</pre></details><p className="mt-5 text-xs leading-5 text-muted-foreground">{report.limitations.join(" ")} {report.validation_errors.length > 0 ? `${report.validation_errors.length} evidence validation errors.` : ""}</p></section>}
    {graphError && <p role="status">{graphError}</p>}
    {graph && <CaseGraph snapshot={graph} selected={transactionId} onSelect={selectTransaction} />}
  </div>;
}
