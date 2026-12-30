"""Render validated investigation reports as Markdown."""


def _truncated(item):
    """Check whether graph expansion or pattern search was truncated.

    Args:
        item: Evidence or finding with optional truncation metadata.

    Returns:
        True if either the scope or search was truncated.

    Example:
        >>> _truncated({"search_truncated": True})
        True
    """
    return bool((item.get("scope") or {}).get("truncated") or item.get("search_truncated"))


def render_report(report):
    """Render a validated investigation report as Markdown.

    Args:
        report: Structured report returned by build_report.

    Returns:
        A Markdown string containing findings and limitations.

    Example:
        >>> text = render_report(report)  # doctest: +SKIP
    """
    case = report["case"]
    lines = ["# Investigation report", "",
             f"Target: {case.get('dataset', 'unknown')} / {case.get('bank', 'unknown')} / {case.get('account', 'unknown')}",
             f"Investigation window: [{case.get('start', 'unknown')}, {case.get('end', 'unknown')})",
             f"Database availability cutoff: {case.get('as_of') or 'not set'}",
             f"Stop reason: {report['stop_reason']}",
             f"Analyst disposition: {report.get('conclusion', 'insufficient_data')}", "", "## Hypotheses"]
    for hypothesis in report["hypotheses"]:
        index = hypothesis["evidence_index"]
        reference = f" (evidence[{index}])" if index is not None else ""
        lines.append(f"- {hypothesis['hypothesis']}: {hypothesis['status'].replace('_', ' ')}{reference}.")
        if hypothesis.get("assessment"):
            lines.append(f"  - Model interpretation: {hypothesis['assessment']}")
        if hypothesis.get("batch"):
            lines.append(f"  - Batch {hypothesis['batch']}; stop: {hypothesis.get('stop_reason', 'unknown')}.")
    lines.extend(["", "## Investigation steps"])
    for event in report["events"]:
        owner = f" (batch {event['batch']}, {event['hypothesis_id']})" if event.get("batch") else ""
        lines.append(f"- {event['time']}: {event['action']} — {event['status']}{owner}.")
    if not report["events"]:
        lines.append("- No tools were executed.")
    lines.extend(["", "## Account activity"])
    profile = next(((i, item) for i, item in enumerate(report["evidence"]) if item["tool"] == "get_account_profile"), None)
    if profile:
        index, item = profile
        lines.append(f"- Source: evidence[{index}]; counts cover the full selected window.")
        for row in item["result"]["directions"]:
            lines.append(f"- {row['direction']}: {row['transaction_count']} movements; {row['distinct_counterparty_count']} distinct external counterparties.")
        for row in item["result"]["currencies"]:
            lines.append(f"- {row['direction']} amount: {row['amount_sum']} {row['currency']}.")
    else:
        lines.append("- Account profile unavailable.")
    lines.extend(["", "## Findings"])
    for finding in report["findings"]:
        lines.append(f"- {finding['tool']} (evidence[{finding['evidence_index']}]): "
                     f"{len(finding['verified_transaction_ids'])} verified transaction references.")
        if finding["tool"] in ("detect_cycles", "trace_fund_flow"):
            for path in finding["result"][:5]:
                ids = " → ".join(row["transaction_id"] for row in path["transactions"])
                lines.append(f"  - {path['temporal_status']}: {ids}.")
            if len(finding["result"]) > 5:
                lines.append("  - Additional paths are available in JSON output.")
    if not report["findings"]:
        lines.append("- No verified pattern findings are available.")
    lines.extend(["", "## Verified transaction evidence"])
    graph = next((item for item in report["evidence"] if item["tool"] == "expand_transaction_graph"), None)
    rows = {row["transaction_id"]: row for row in graph["result"]["transactions"]} if graph else {}
    ids = report.get("selected_transaction_ids")
    if ids is None:
        ids = sorted({txid for finding in report["findings"] for txid in finding["verified_transaction_ids"]})
    # ponytail: keep reports readable by showing at most 20 details; JSON retains all evidence.
    for txid in ids[:20]:
        row = rows[txid]
        lines.append(f"- {txid}: {row.get('event_time', 'unknown')}; "
                     f"{row.get('source_bank', '?')}/{row.get('source_account', '?')} → "
                     f"{row.get('destination_bank', '?')}/{row.get('destination_account', '?')}; "
                     f"paid {row.get('amount_paid', '?')} {row.get('payment_currency', '?')}; "
                     f"received {row.get('amount_received', '?')} {row.get('receiving_currency', '?')}.")
    if not ids:
        lines.append("- No verified transaction references are available.")
    if len(ids) > 20:
        lines.append(f"- Showing 20 of {len(ids)} referenced transactions; use JSON output for the full structured evidence.")
    if comparison := report.get("comparison"):
        lines.extend(["", "## Fixed baseline comparison"])
        for label in ("agent", "baseline"):
            result = comparison[label]
            lines.append(f"- {label}: {result['tool_calls']} tool calls, {result['elapsed_seconds']} seconds, "
                         f"{result['validation_errors']} validation errors; stop: {result['stop_reason']}.")
            for hypothesis, status in result["hypotheses"].items():
                lines.append(f"  - {hypothesis}: {status.replace('_', ' ')}.")
        lines.extend(f"- {item}" for item in comparison["limitations"])
    if model := report.get("model"):
        lines.extend(["", "## Model usage",
                      (f"- Provider: {model['provider']}; model: {model.get('model_id', 'unknown')}; requests: {model['requests']}; "
                      f"reported input tokens: {model['usage']['prompt_tokens']}; "
                      f"reported output tokens: {model['usage']['completion_tokens']}." ),
                      f"- {model['usage_limitation']}"])
    lines.extend(["", "## Limitations and follow-up"])
    lines.extend(f"- {item}" for item in report["limitations"] + report["next_steps"])
    lines.append("- Possible legitimate explanations include routine business collections or treasury transfers; customer context is needed to assess them.")
    for finding in report["findings"]:
        if _truncated(finding):
            lines.append(f"- {finding['tool']} was truncated; absence of further results is inconclusive.")
    if report["validation_errors"]:
        lines.append("- Some findings failed transaction evidence validation and were excluded.")
    return "\n".join(lines) + "\n"
