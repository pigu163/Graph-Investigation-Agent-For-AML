export const workspaces = [
  { slug: "", label: "Monitoring", title: "AML monitoring", description: "Archived transactions, rule alerts and data freshness.", icon: "activity" },
  { slug: "alerts", label: "Risk alerts", title: "Suspicious transaction alerts", description: "Review recent account windows and open their transaction evidence.", icon: "shield" },
  { slug: "graph", label: "Graph explorer", title: "Transaction graph explorer", description: "Open a transaction graph from an alert or investigation.", icon: "network" },
  { slug: "investigator", label: "AI investigator", title: "Investigation workspace", description: "Run an account investigation or reopen a saved report.", icon: "sparkles" },
  { slug: "models", label: "Model registry", title: "Model registry", description: "Registered model versions and experiment metrics from MLflow.", icon: "layers" },
] as const;

export type Workspace = (typeof workspaces)[number];
