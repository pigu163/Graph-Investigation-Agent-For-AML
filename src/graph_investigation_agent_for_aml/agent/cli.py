"""Run an on-demand case: python -m graph_investigation_agent_for_aml.agent.cli --help."""
import argparse
import json
import os
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import psycopg
from pydantic import ValidationError

from .agents.scripted import scripted_decision
from .errors import ModelBudgetExceeded
from .evaluation import compare_reports, run_baseline
from .graph import build_graph
from .models import InvestigationRequest
from .report import render_report


def normalize_model_payload(payload):
    """Map common provider JSON variants to the strict decision schema."""
    def text_list(value):
        if isinstance(value, str):
            return [value]
        if isinstance(value, list):
            return [item for item in value if isinstance(item, str)]
        return []

    def int_list(value):
        if isinstance(value, int) and not isinstance(value, bool):
            return [value]
        if isinstance(value, list):
            return [item for item in value if isinstance(item, int) and not isinstance(item, bool)]
        return []

    if not isinstance(payload, dict):
        raise TypeError("Model response must be a JSON object")
    action = payload.get("action", payload.get("next_action", payload.get("tool")))
    if not isinstance(action, str) or not action.strip():
        raise ValueError("Model response requires an explicit action")
    purpose = payload.get("purpose", payload.get("reason", "Continue the bounded investigation."))
    raw_hypotheses = payload.get("hypotheses", [])
    if isinstance(raw_hypotheses, dict):
        raw_hypotheses = [raw_hypotheses]
    hypotheses = []
    for index, item in enumerate(raw_hypotheses if isinstance(raw_hypotheses, list) else []):
        if isinstance(item, str):
            item = {"claim": item}
        if not isinstance(item, dict):
            continue
        claim = item.get("claim", item.get("hypothesis", item.get("description")))
        if not isinstance(claim, str) or not claim.strip():
            continue
        kind = item.get("kind", "data_limit")
        if kind not in {"suspicious", "benign", "data_limit"}:
            kind = "data_limit"
        status = item.get("status", "proposed")
        if status not in {"proposed", "investigating", "supported", "rejected", "inconclusive", "unverifiable"}:
            status = "proposed"
        hypotheses.append({
            "id": str(item.get("id", f"model_hypothesis_{index + 1}")),
            "claim": claim,
            "kind": kind,
            "support_if": text_list(item.get("support_if", [])),
            "contradict_if": text_list(item.get("contradict_if", [])),
            "alternatives": text_list(item.get("alternatives", [])),
            "status": status,
            "evidence_refs": int_list(item.get("evidence_refs", [])),
        })
    return {"action": action, "purpose": str(purpose), "hypotheses": hypotheses[:3]}


def load_key(name="DS_key"):
    """Read only the requested key; never load or print unrelated credentials."""
    key = os.environ.get(name)
    if not key and Path(".env").exists():
        for line in Path(".env").read_text().splitlines():
            env_name, separator, value = line.removeprefix("export ").partition("=")
            if separator and env_name.strip() == name:
                key = value.strip().strip("\"'")
                break
    if not key:
        raise ValueError(f"Set {name} in .env or the environment")
    return key


def model_decision(key, max_calls=3, model=None):
    """Call the selected OpenAI-compatible endpoint using the standard library."""
    if not 1 <= max_calls <= 20:
        raise ValueError("Model call limit must be between 1 and 20")
    if model is None:
        model = "deepseek-flash"
    if not model.strip():
        raise ValueError("Model ID must not be empty")
    url = "https://api.deepseek.com/chat/completions"
    calls = 0
    def decide(system_prompt, context):
        nonlocal calls
        # Limit requests, including unsuccessful attempts, before contacting the provider.
        if calls >= max_calls:
            raise ModelBudgetExceeded("Model request limit reached")
        # Keep the full evidence in state and the report; send bounded summaries
        # to the model so a large subgraph cannot exhaust its context window.
        summarized = []
        for item in context["evidence"]:
            compact = dict(item)
            if item["tool"] == "expand_transaction_graph":
                compact["result"] = "Graph retained in state; scope contains its size and limits."
            else:
                encoded = json.dumps(compact.get("result"), ensure_ascii=False)
                if len(encoded) > 12000:
                    compact["result"] = {"preview": encoded[:12000], "preview_truncated": True}
            summarized.append(compact)
        context = {**context, "evidence": summarized}
        body = json.dumps({"model": model, "messages": [{"role": "system", "content": system_prompt},
                           {"role": "user", "content": json.dumps(context, ensure_ascii=False)}],
                           "temperature": 0, "max_tokens": 2048, "response_format": {"type": "json_object"},
                           "thinking": {"type": "disabled"}}).encode()
        request = urllib.request.Request(url, data=body,
                                        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
        calls += 1
        decide.calls = calls
        # A single request may not consume more than the remaining case budget.
        request_timeout = min(30, max(0.001, context.get("remaining_seconds", 30)))
        with urllib.request.urlopen(request, timeout=request_timeout) as response:
            data = json.load(response)
        usage = data.get("usage", {})
        for key_name in ("prompt_tokens", "completion_tokens"):
            if isinstance(usage.get(key_name), int):
                decide.usage[key_name] += usage[key_name]
        content = data["choices"][0]["message"]["content"]
        try:
            payload = json.loads(content)
        except json.JSONDecodeError:
            cleaned = content.strip()
            if cleaned.startswith("```"):
                cleaned = cleaned.split("\n", 1)[1] if "\n" in cleaned else cleaned
                cleaned = cleaned.rsplit("```", 1)[0].strip()
            start, end = cleaned.find("{"), cleaned.rfind("}")
            if start < 0 or end <= start:
                raise
            payload = json.loads(cleaned[start:end + 1])
        return normalize_model_payload(payload)
    decide.model = model
    decide.calls = 0
    decide.usage = {"prompt_tokens": 0, "completion_tokens": 0}
    return decide


def report_exit_code(report):
    """Keep partial evidence while signalling failures and incomplete budgets."""
    if (report["stop_reason"].startswith("model_error:") or report["validation_errors"]
            or any(event["status"] == "failed" for event in report["events"])):
        return 1
    if report["stop_reason"] != "agent_finished":
        return 2
    return 0


def main():
    parser = argparse.ArgumentParser(description="Investigate stored transactions with a bounded LangGraph agent.")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--bank", required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--start", required=True, help="Inclusive source-local timestamp, e.g. 2022-09-01T00:00:00")
    parser.add_argument("--end", required=True, help="Exclusive source-local timestamp")
    parser.add_argument("--question", required=True)
    parser.add_argument("--transaction-id", help="Optional alert transaction to carry into the analyst review set")
    parser.add_argument("--as-of", help="Only include records stored by this timezone-aware timestamp")
    parser.add_argument("--max-tools", type=int, default=8)
    parser.add_argument("--timeout", type=int, default=120)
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
                             timeout_seconds=args.timeout).invoke({"case": case, "evidence": [], "events": [], "graph_data": None},
                                                                   {"recursion_limit": 2 * args.max_tools + 5})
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
