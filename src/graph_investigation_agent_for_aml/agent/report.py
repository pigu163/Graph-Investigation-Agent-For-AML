"""Build a report from tool outputs and check embedded transaction evidence."""

from datetime import datetime
from decimal import Decimal

REQUIRED_TRANSACTION_FIELDS = {"transaction_id", "event_time", "source_bank", "source_account",
                               "destination_bank", "destination_account", "amount_paid",
                               "payment_currency", "amount_received", "receiving_currency"}

PATTERNS = ("detect_fan_in", "detect_fan_out", "detect_rapid_pass_through",
            "detect_reciprocal_flows", "detect_cycles", "trace_fund_flow")


def _observed(item):
    """Read whether a finding contains a pattern indicator.

    Args:
        item: Pattern evidence or a report finding.

    Returns:
        A boolean, or None for an inconclusive fan result.

    Example:
        >>> _observed({"tool": "detect_fan_in", "result": {"detected": False}})
        False
    """
    if item["tool"] in ("detect_fan_in", "detect_fan_out"):
        return item["result"].get("detected")
    return bool(item["result"])


def _transactions(value):
    """Find transaction-shaped dictionaries in nested pattern results.

    Args:
        value: A nested dictionary, list, or scalar tool result.

    Yields:
        Dictionaries containing a transaction_id key.

    Example:
        >>> list(_transactions({"row": {"transaction_id": "T1"}}))
        [{'transaction_id': 'T1'}]
    """
    if isinstance(value, dict):
        if "transaction_id" in value:
            yield value
        for child in value.values():
            yield from _transactions(child)
    elif isinstance(value, list):
        for child in value:
            yield from _transactions(child)


def build_report(state):
    """Validate available pattern evidence and build a structured report.

    Args:
        state: Investigation state containing case, stop_reason, and optional
            evidence, hypotheses, and events.

    Returns:
        A report with findings, verified transaction IDs, limitations, and status.

    Example:
        >>> build_report({"case": {}, "stop_reason": "agent_finished"})["conclusion"]
        'insufficient_data'
    """
    evidence = state.get("evidence", [])
    indexed = {item["tool"]: (index, item) for index, item in enumerate(evidence)}
    graph = indexed.get("expand_transaction_graph")
    source_rows = {row["transaction_id"]: row for row in graph[1]["result"]["transactions"]} if graph else {}
    findings, validation_errors = [], []
    for name in PATTERNS:
        if name not in indexed:
            continue
        index, item = indexed[name]
        # Every embedded transaction must match the exact database-backed graph
        # row. This verifies the evidence references, not the algorithm itself.
        checked_ids = []
        for row in _transactions(item["result"]):
            txid = row["transaction_id"]
            original = source_rows.get(txid)
            if (original is None or not REQUIRED_TRANSACTION_FIELDS <= row.keys()
                    or any(original.get(key) != value for key, value in row.items())):
                validation_errors.append({"tool": name, "transaction_id": txid})
            else:
                checked_ids.append(txid)
        # Recalculate pair comparisons from source rows. This checks consistency
        # of reported times and amounts, not whether an AML pattern proves crime.
        if name in ("detect_rapid_pass_through", "detect_reciprocal_flows"):
            for pair in item["result"]:
                incoming, outgoing = pair["incoming"], pair["outgoing"]
                if any(error["tool"] == name for error in validation_errors):
                    break
                comparable = incoming["receiving_currency"] == outgoing["payment_currency"]
                expected = {"currency_comparable": comparable,
                            "incoming_received": incoming["amount_received"], "outgoing_paid": outgoing["amount_paid"],
                            "incoming_currency": incoming["receiving_currency"], "outgoing_currency": outgoing["payment_currency"],
                            "outgoing_not_greater_than_incoming": (Decimal(outgoing["amount_paid"]) <= Decimal(incoming["amount_received"]) if comparable else None)}
                seconds = (datetime.fromisoformat(outgoing["event_time"]) - datetime.fromisoformat(incoming["event_time"])).total_seconds()
                if pair["amount_comparison"] != expected or pair["time_difference_seconds"] != seconds or pair["equal_timestamp_order_unknown"] != (seconds == 0):
                    validation_errors.append({"tool": name, "transaction_id": incoming["transaction_id"]})
        if any(error["tool"] == name for error in validation_errors):
            continue
        findings.append({"tool": name, "evidence_index": index, "result": item["result"],
                         "verified_transaction_ids": sorted(set(checked_ids)),
                         "scope": item.get("scope"), "search_truncated": item.get("search_truncated")})

    # Model hypotheses are retained, but references and conclusion states stay deterministic.
    invalid_refs = {indexed[error["tool"]][0] for error in validation_errors}
    incomplete_negatives = {finding["evidence_index"] for finding in findings
                            if _truncated(finding) and not _observed(finding)}
    hypotheses = []
    for item in state.get("hypotheses", []):
        refs = sorted({ref for ref in item.get("evidence_refs", [])
                       if isinstance(ref, int) and 0 <= ref < len(evidence) and ref not in invalid_refs})
        status = item.get("status", "proposed")
        if status in {"supported", "rejected"} and not refs:
            status = "inconclusive"
        if status == "rejected" and incomplete_negatives.intersection(refs):
            status = "inconclusive"
        requested_refs = item.get("evidence_refs", [])
        assessment = (item.get("assessment", "") if refs and all(ref in refs for ref in requested_refs)
                      and status == item.get("status", "proposed") else "")
        hypotheses.append({**item, "hypothesis": item.get("claim", item.get("hypothesis", "")),
                           "status": status, "evidence_refs": refs,
                           "evidence_index": refs[0] if refs else None, "assessment": assessment})
    if not hypotheses:
        for tool, label in (("detect_fan_in", "Concentrated incoming transfers"),
                            ("detect_rapid_pass_through", "Rapid onward transfers")):
            item = next((finding for finding in findings if finding["tool"] == tool), None)
            if item is None:
                hypotheses.append({"hypothesis": label, "status": "not_examined", "evidence_index": None})
                continue
            observed = _observed(item)
            if observed:
                status = "indicator_observed"
            elif _truncated(item) or observed is None:
                status = "inconclusive"
            else:
                status = "indicator_not_observed"
            hypotheses.append({"hypothesis": label, "status": status, "evidence_index": item["evidence_index"]})

    # Never turn a missing, truncated, or failed analysis into a negative finding.
    tested = {item["tool"] for item in findings}
    unexamined = [name for name in PATTERNS if name not in tested]
    narrative = [f"{item['hypothesis']}: {item['status'].replace('_', ' ')}."
                 for item in hypotheses]
    narrative.append("These indicators require review and do not establish criminal activity.")
    selected_ids = set()
    for finding in findings:
        if finding["tool"] in ("detect_fan_in", "detect_fan_out") and finding["result"].get("detected") is not True:
            continue
        selected_ids.update(finding["verified_transaction_ids"])
    trigger_id = state["case"].get("transaction_id")
    if trigger_id and trigger_id in source_rows:
        selected_ids.add(trigger_id)
    selected_ids = sorted(selected_ids)
    truncated = any(_truncated(finding) for finding in findings)
    failed = any(event.get("status") == "failed" for event in state.get("events", []))
    if selected_ids:
        conclusion = "review"
    elif not findings or validation_errors or truncated or failed or state["stop_reason"] != "agent_finished":
        conclusion = "insufficient_data"
    else:
        conclusion = "no_additional_signal"
    return {"case": state["case"], "summary": " ".join(narrative), "hypotheses": hypotheses, "findings": findings,
            "selected_transaction_ids": selected_ids, "trigger_transaction_id": trigger_id,
            "conclusion": conclusion, "unexamined_tools": unexamined,
            "coverage": {"status": "partial" if unexamined or validation_errors or truncated or failed
                         or state["stop_reason"] != "agent_finished" else "complete",
                         "unexamined_tools": unexamined},
            "validation_errors": validation_errors,
            "next_steps": ["Review referenced transactions and investigate unexamined hypotheses.",
                           "Seek customer and business context before drawing conclusions."],
            "stop_reason": state["stop_reason"], "events": state.get("events", []), "evidence": evidence,
            "limitations": ["Evidence checks compare transaction fields to the expanded graph, not to an independent data source.",
                            "Patterns are indicators, not proof of crime or transfer of the same funds.",
                            "Evidence is limited to stored transactions, the selected window and tool bounds.",
                            "Legitimate explanations require customer and business context."]}


# Keep the existing import path available to API and CLI consumers.
from .report_rendering import _truncated
from .report_rendering import render_report as render_report  # noqa: PLC0414
