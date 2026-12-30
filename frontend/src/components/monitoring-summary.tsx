"use client";

import { useEffect, useState } from "react";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

type Monitoring = {
  updated_at: string;
  totals: { transactions: number; alerts: number; latest_archive: string | null };
  archive: { status: string; unarchived_alerts: number | null };
  hourly_transactions: { hour: string; transactions: number }[];
};

const utcTime = (value: string) => value.slice(0, 16).replace("T", " ") + " UTC";
const eventHour = (value: string) => value.slice(5, 16).replace("T", " ");

export function MonitoringSummary() {
  const [data, setData] = useState<Monitoring>();
  const [error, setError] = useState("");

  useEffect(() => {
    const controller = new AbortController();
    async function refresh() {
      try {
        const response = await fetch("/api/backend/monitoring", { signal: controller.signal, cache: "no-store" });
        if (!response.ok) throw new Error();
        setData(await response.json());
        setError("");
      } catch {
        if (!controller.signal.aborted) setError("Monitoring data unavailable");
      }
    }
    void refresh();
    const timer = setInterval(refresh, 10000);
    return () => { controller.abort(); clearInterval(timer); };
  }, []);

  return <section className="content-panel p-5" aria-labelledby="monitoring-heading">
    <h2 id="monitoring-heading" className="text-lg font-medium">Monitoring overview</h2>
    {error && <p role="status" className="mt-3 text-sm text-destructive">{error}</p>}
    {!data && !error && <p className="mt-3 text-sm text-muted-foreground">Loading monitoring data…</p>}
    {data && <>
      <p className="mt-2 text-xs text-muted-foreground">{error ? "Last available update" : "Updated"} {utcTime(data.updated_at)}</p>
      <div className="mt-4 grid gap-4 sm:grid-cols-3">
        <p className="rounded-xl border border-white/10 p-4 text-sm text-muted-foreground">Archived transactions <strong className="mt-2 block text-2xl tabular-nums text-foreground">{data.totals.transactions.toLocaleString()}</strong></p>
        <p className="rounded-xl border border-white/10 p-4 text-sm text-muted-foreground">Rule alerts <strong className="mt-2 block text-2xl tabular-nums text-foreground">{data.totals.alerts.toLocaleString()}</strong></p>
        <p className="rounded-xl border border-white/10 p-4 text-sm text-muted-foreground">Latest archive <strong className="mt-2 block text-base tabular-nums text-foreground">{data.totals.latest_archive ? utcTime(data.totals.latest_archive) : "No transactions"}</strong></p>
      </div>
      <div className="mt-4 rounded-xl border border-white/10 p-4 text-sm">
        <p className="text-muted-foreground">Evidence archive <strong className={`ml-2 capitalize ${data.archive.status === "ready" ? "text-emerald-300" : "text-amber-200"}`}>{data.archive.status.replaceAll("_", " ")}</strong></p>
        {data.archive.status === "ready" ? <p className="mt-1 text-xs text-muted-foreground">Alert triggers and transaction evidence are caught up.</p> : data.archive.unarchived_alerts ? <p className="mt-1 text-xs text-amber-200">{data.archive.unarchived_alerts.toLocaleString()} alert trigger(s) are waiting for archived transactions.</p> : <p className="mt-1 text-xs text-amber-200">Archive catch-up is not verified while the archive is {data.archive.status.replaceAll("_", " ")}.</p>}
      </div>
      <h3 className="mt-6 text-sm font-medium">Transactions by event hour</h3>
      {data.hourly_transactions.length === 1 && <p className="mt-2 text-sm text-muted-foreground">All available transactions fall within one event hour; there is not enough history to show a trend.</p>}
      {data.hourly_transactions.length ? <div className="mt-3 h-56" role="img" aria-label="Transaction counts for the latest 24 recorded event hours">
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data.hourly_transactions}>
            <CartesianGrid stroke="#26334b" vertical={false} />
            <XAxis dataKey="hour" tickFormatter={eventHour} tick={{ fill: "#aab6cf", fontSize: 11 }} minTickGap={40} />
            <YAxis allowDecimals={false} width={50} tick={{ fill: "#aab6cf", fontSize: 11 }} />
            <Tooltip labelFormatter={(value) => eventHour(String(value))} contentStyle={{ background: "#131b2e", borderColor: "#39476a" }} itemStyle={{ color: "#c5d3ff" }} />
            <Bar dataKey="transactions" name="Transactions" fill="#8da9ff" maxBarSize={48} radius={[5, 5, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      </div> : <p className="mt-3 text-sm text-muted-foreground">No transaction history available.</p>}
      <p className="mt-2 text-xs text-muted-foreground">Latest 24 event hours with transactions. Source event time has no timezone.</p>
    </>}
  </section>;
}
