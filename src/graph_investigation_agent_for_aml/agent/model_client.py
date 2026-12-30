"""Provider response normalization and bounded model requests."""

import json
import os
import threading
import urllib.request
from pathlib import Path

from .errors import ModelBudgetExceeded


def normalize_model_payload(payload, max_hypotheses=3):
    """Normalize supported provider response fields into a decision dictionary.

    Args:
        payload: JSON object returned by the model.
        max_hypotheses: Maximum number of returned hypothesis updates.

    Returns:
        A dictionary containing action, purpose, and the bounded hypotheses.

    Raises:
        TypeError: If payload is not a dictionary.
        ValueError: If no nonempty action is supplied.

    Example:
        >>> normalize_model_payload({"next_action": "finish"})["action"]
        'finish'
    """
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
            "assessment": item.get("assessment", "") if isinstance(item.get("assessment", ""), str) else "",
        })
    return {"action": action, "purpose": str(purpose), "hypotheses": hypotheses[:max_hypotheses]}


def load_key(name="DS_key"):
    """Read one model API key from the environment or local .env file.

    Args:
        name: Name of the requested environment variable.

    Returns:
        The configured key as a string.

    Raises:
        ValueError: If the requested key is missing.

    Example:
        >>> key = load_key("DS_key")  # doctest: +SKIP
    """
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
    """Create a bounded DeepSeek decision adapter.

    Args:
        key: API credential used for requests.
        max_calls: Maximum attempted requests, between 1 and 20.
        model: Optional model ID; defaults to deepseek-flash.

    Returns:
        A callable accepting a system prompt and investigation context. Its
        model, calls, and usage attributes describe the requests made.

    Raises:
        ValueError: If max_calls or model is invalid.

    Example:
        >>> decide = model_decision(key, max_calls=3)  # doctest: +SKIP
    """
    if not 1 <= max_calls <= 20:
        raise ValueError("Model call limit must be between 1 and 20")
    if model is None:
        model = "deepseek-flash"
    if not model.strip():
        raise ValueError("Model ID must not be empty")
    url = "https://api.deepseek.com/chat/completions"
    calls = 0
    lock = threading.Lock()
    def decide(system_prompt, context):
        nonlocal calls
        # Limit requests, including unsuccessful attempts, before contacting the provider.
        with lock:
            if calls >= max_calls:
                raise ModelBudgetExceeded("Model request limit reached")
            calls += 1
            decide.calls = calls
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
        # A single request may not consume more than the remaining case budget.
        request_timeout = min(30, max(0.001, context.get("remaining_seconds", 30)))
        with urllib.request.urlopen(request, timeout=request_timeout) as response:
            data = json.load(response)
        usage = data.get("usage", {})
        with lock:
            for key_name in ("prompt_tokens", "completion_tokens"):
                if isinstance(usage.get(key_name), int):
                    decide.usage[key_name] += usage[key_name]
        content = data["choices"][0]["message"]["content"]
        try:
            payload = json.loads(content)
        except json.JSONDecodeError:
            # Some responses wrap the JSON object in Markdown.
            start, end = content.find("{"), content.rfind("}")
            if start < 0 or end <= start:
                raise
            payload = json.loads(content[start:end + 1])
        return normalize_model_payload(payload, context.get("max_hypotheses", 3))
    decide.model = model
    decide.calls = 0
    decide.usage = {"prompt_tokens": 0, "completion_tokens": 0}
    return decide
