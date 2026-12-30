import Link from "next/link";
import { Suspense } from "react";
import { GraphPreview } from "@/components/graph-preview";
import { LiveAlerts } from "@/components/live-alerts";
import { Models } from "@/components/models";
import { MonitoringSummary } from "@/components/monitoring-summary";
import type { Workspace } from "@/lib/workspaces";

export function WorkspacePage({ workspace }: { workspace: Workspace }) {
  return (
    <div className="space-y-5">
      <header>
        <h1 className="text-3xl font-semibold tracking-tight">{workspace.title}</h1>
        <p className="mt-2 max-w-2xl text-sm leading-6 text-muted-foreground">{workspace.description}</p>
      </header>
      {workspace.slug === "" && <>
        <MonitoringSummary />
        <Link href="/alerts" className="inline-flex rounded-xl border border-white/15 bg-white/5 px-4 py-2 text-sm font-medium text-primary hover:bg-white/10">Review risk alerts →</Link>
      </>}
      {workspace.slug === "alerts" && <LiveAlerts mode="alerts" />}
      {workspace.slug === "investigator" && <LiveAlerts mode="investigator" />}
      {workspace.slug === "graph" && <Suspense fallback={<section className="content-panel p-6" role="status">Loading graph explorer…</section>}><GraphPreview /></Suspense>}
      {workspace.slug === "models" && <Models />}
    </div>
  );
}
