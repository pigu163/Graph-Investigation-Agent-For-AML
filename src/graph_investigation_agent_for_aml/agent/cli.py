"""Run an on-demand case: python -m graph_investigation_agent_for_aml.agent.cli --help."""
import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import psycopg
from pydantic import ValidationError

from .agents.scripted import scripted_decision
from .evaluation import compare_reports, run_baseline
from .graph import build_graph
from .model_client import load_key, model_decision
from .model_client import normalize_model_payload as normalize_model_payload  # noqa: PLC0414
from .models import InvestigationRequest
from .report import render_report


def report_exit_code(report):
    """Translate a report outcome into a command exit code.

    Args:
        report: Structured report with stop reason, validation errors, and events.

    Returns:
        0 for completion, 1 for errors, or 2 for an incomplete budget stop.

    Example:
        >>> report_exit_code({"stop_reason": "agent_finished", "validation_errors": [], "events": []})
        0
    """
    if (report["stop_reason"].startswith("model_error:") or report["validation_errors"]
            or any(event["status"] == "failed" for event in report["events"])):
        return 1
    worker_stops = [item["stop_reason"] for batch in report.get("batches", []) for item in batch["hypotheses"]]
    if any(reason.startswith(("model_error:", "tool_error:")) for reason in worker_stops):
        return 1
    if report["stop_reason"] != "agent_finished" or any(reason != "agent_finished" for reason in worker_stops):
        return 2
    return 0


def main():
    """Parse arguments and execute one on-demand investigation.

    Returns:
        A process exit code describing completion, failure, or partial results.

    Example:
        Run ``python -m graph_investigation_agent_for_aml.agent.cli --help``.
    """
    parser = argparse.ArgumentParser(description="Investigate stored transactions with a bounded LangGraph agent.")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--bank", required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--start", required=True, help="Inclusive source-local timestamp, e.g. 2022-09-01T00:00:00")
    parser.add_argument("--end", required=True, help="Exclusive source-local timestamp")
    parser.add_argument("--question", required=True)
    parser.add_argument("--transaction-id", help="Optional alert transaction to carry into the analyst review set")
    parser.add_argument("--as-of", help="Only include records stored by this timezone-aware timestamp")
    parser.add_argument("--max-tools", type=int, default=15)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--max-batches", type=int, default=3)
    parser.add_argument("--max-hypotheses", type=int, default=3)
    parser.add_argument("--max-hypothesis-tools", type=int, default=3)
    parser.add_argument("--max-concurrency", type=int, default=2)
    parser.add_argument("--max-model-calls", type=int, default=20, help="Maximum model requests, up to 20")
    parser.add_argument("--model", help="Explicit model ID; check provider pricing before use")
    parser.add_argument("--scripted", action="store_true",
                        help="Use the offline deterministic adapter and send no data to a model provider")
    parser.add_argument("--compare-baseline", action="store_true", help="Also run a fixed tool sequence for comparison")
    parser.add_argument("--format", choices=("json", "markdown"), default="json")
    parser.add_argument("--output", default="output_report/investigation.json",
                        help="Write the selected report format to this path")
    args = parser.parse_args()
    # Validate user input before contacting the database or model provider.
    try:
        request = InvestigationRequest(dataset=args.dataset, bank=args.bank, account=args.account,
                                       start=args.start, end=args.end, as_of=args.as_of, question=args.question)
    except ValidationError as exc:
        parser.error(str(exc))
    case = {**request.model_dump(mode="json"), "case_id": str(uuid4()),
            "trigger": "on_demand", "created_at": datetime.now(UTC).isoformat()}
    if args.transaction_id:
        case["transaction_id"] = args.transaction_id
    with psycopg.connect(connect_timeout=10) as connection:
        # A consistent snapshot keeps account and graph evidence comparable.
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        decide = (scripted_decision if args.scripted
                  else model_decision(load_key(), max_calls=args.max_model_calls, model=args.model))
        started = time.monotonic()
        result = build_graph(connection, decide, max_tools=args.max_tools,
                             timeout_seconds=args.timeout, max_batches=args.max_batches,
                             max_hypotheses=args.max_hypotheses, max_hypothesis_tools=args.max_hypothesis_tools,
                             max_concurrency=args.max_concurrency).invoke(
                                 {"case": case, "evidence": [], "events": []},
                                 {"recursion_limit": 4 * args.max_batches + 8})
        elapsed = time.monotonic() - started
        if args.compare_baseline:
            baseline, baseline_elapsed = run_baseline(connection, case, max_tools=args.max_tools, timeout_seconds=args.timeout)
            result["report"]["comparison"] = compare_reports(result["report"], baseline, agent_seconds=elapsed, baseline_seconds=baseline_elapsed)
    result["report"]["model"] = ({"provider": "scripted", "model_id": "offline", "requests": 0,
                                   "usage": {"prompt_tokens": 0, "completion_tokens": 0},
                                   "usage_limitation": "Deterministic offline decisions. No model provider was contacted."}
                                  if args.scripted else
                                  {"provider": "deepseek", "model_id": decide.model, "requests": decide.calls, "usage": decide.usage,
                                   "usage_limitation": "Counts include only responses that supplied usage; monetary cost is not calculated."})
    output = (json.dumps(result["report"], ensure_ascii=False, indent=2)
              if args.format == "json" else render_report(result["report"]).rstrip())
    if args.output:
        output_path = Path(args.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(output + "\n", encoding="utf-8")
    else:
        print(output)
    # Reports are written even when the process signals a partial or failed run.
    return report_exit_code(result["report"])


if __name__ == "__main__":
    raise SystemExit(main())
