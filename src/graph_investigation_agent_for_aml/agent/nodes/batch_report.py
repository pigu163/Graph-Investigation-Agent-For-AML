"""Merge independently validated hypothesis reports into a case report."""

from ..report import build_report
from ..report_rendering import _truncated


def merge_reports(state):
    """Combine local reports while preserving evidence and event ownership.

    Args:
        state: Parent state with baseline evidence and worker results.

    Returns:
        A report retaining the existing API fields plus batch information.
    """
    baseline = state.get("evidence", [])
    events = list(state.get("events", []))
    report = build_report({"case": state["case"], "evidence": baseline,
                           "events": events, "stop_reason": state["stop_reason"]})
    evidence = list(baseline)
    hypotheses, findings, errors, selected = [], [], [], set()
    batches = []
    results = sorted(state.get("worker_results", []), key=lambda item: (item["batch"], item["ordinal"]))
    for result in results:
        local = result["report"]
        batch, hypothesis_id = result["batch"], result["hypothesis_id"]
        mapping = {index: index for index in range(len(baseline))}
        for index, item in enumerate(local["evidence"][len(baseline):], start=len(baseline)):
            mapping[index] = len(evidence)
            evidence.append({**item, "batch": batch, "hypothesis_id": hypothesis_id})
        for item in local["hypotheses"]:
            refs = [mapping[index] for index in item["evidence_refs"] if index in mapping]
            hypotheses.append({**item, "evidence_refs": refs, "evidence_index": refs[0] if refs else None,
                               "batch": batch, "stop_reason": result["stop_reason"]})
        for item in local["findings"]:
            findings.append({**item, "evidence_index": mapping[item["evidence_index"]],
                             "batch": batch, "hypothesis_id": hypothesis_id})
        errors.extend({**item, "batch": batch, "hypothesis_id": hypothesis_id}
                      for item in local["validation_errors"])
        selected.update(local["selected_transaction_ids"])
        events.extend(local["events"])
        entry = {"hypothesis_id": hypothesis_id, "stop_reason": result["stop_reason"],
                 "questions": [item.get("purpose", "") for item in local["events"]],
                 "evidence_refs": [mapping[index] for index in local["hypotheses"][0]["evidence_refs"] if index in mapping],
                 "tool_output_refs": [mapping[index] for index in range(len(baseline), len(local["evidence"]))],
                 "status": local["hypotheses"][0]["status"]}
        if not batches or batches[-1]["batch"] != batch:
            batches.append({"batch": batch, "hypotheses": []})
        batches[-1]["hypotheses"].append(entry)
    unexamined = [name for name in report["unexamined_tools"] if not any(item["tool"] == name for item in findings)]
    incomplete = (state["stop_reason"] != "agent_finished" or errors or any(_truncated(item) for item in findings)
                  or any(item["stop_reason"] != "agent_finished" for item in results)
                  or any(item.get("status") == "failed" for item in events))
    conclusion = "review" if selected else ("insufficient_data" if incomplete or not findings else "no_additional_signal")
    if any(item["report"]["conclusion"] == "insufficient_data" for item in results) and not selected:
        conclusion = "insufficient_data"
    worker_incomplete = any(item["stop_reason"] != "agent_finished" for item in results)
    stop_reason = "hypothesis_incomplete" if state["stop_reason"] == "agent_finished" and worker_incomplete else state["stop_reason"]
    report.update(evidence=evidence, hypotheses=hypotheses, findings=findings, events=events,
                  validation_errors=errors, selected_transaction_ids=sorted(selected), batches=batches,
                  conclusion=conclusion, unexamined_tools=unexamined, stop_reason=stop_reason,
                  planner_stop_reason=state["stop_reason"],
                  coverage={"status": "partial" if incomplete or unexamined else "complete", "unexamined_tools": unexamined},
                  summary=(" ".join(f"{item['hypothesis']}: {item['status'].replace('_', ' ')}." for item in hypotheses)
                           or "No hypotheses were investigated.")
                  + " These indicators require review and do not establish criminal activity.")
    report["limitations"].append("Hypothesis statuses are model interpretations; evidence reference checks do not prove the interpretation.")
    return report
