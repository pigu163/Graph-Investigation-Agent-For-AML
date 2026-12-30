"""Deterministic decision adapter for offline demos and pipeline checks."""

from .investigator import BENIGN_HYPOTHESIS


def scripted_decision(_system_prompt, context):
    """Select an offline action and update the rapid pass-through hypothesis.

    Args:
        _system_prompt: Unused prompt, accepted for the model adapter interface.
        context: Mapping containing available_actions and optional evidence.

    Returns:
        A decision dictionary with action, purpose, and hypotheses.

    Example:
        >>> scripted_decision("", {"available_actions": ["finish"]})["action"]
        'finish'
    """
    if context.get("phase") == "batch":
        if context["batch"] > 1:
            return {"action": "finish", "purpose": "No additional scripted hypotheses.", "hypotheses": []}
        return {"action": "investigate", "purpose": "Test alternative explanations.", "hypotheses": [
            {"id": "rapid", "claim": "Incoming value is moved onward soon after receipt.", "kind": "suspicious"},
            dict(BENIGN_HYPOTHESIS),
        ][:context["max_hypotheses"]]}
    if context.get("phase") == "hypothesis":
        hypothesis = dict(context["hypothesis"])
        preferred = (("compare_account_history", "get_counterparties") if hypothesis["kind"] == "benign"
                     else ("expand_transaction_graph", "detect_fan_in", "detect_rapid_pass_through"))
        action = next((name for name in preferred if name in context["available_actions"]), "finish")
        hypothesis["status"] = "inconclusive" if action == "finish" else "investigating"
        hypothesis["assessment"] = "Offline scripted mode does not infer a conclusion from the evidence."
        if context["events"]:
            hypothesis["evidence_refs"] = [len(context["evidence"]) - 1]
        return {"action": action, "purpose": "Examine this hypothesis using the available evidence.",
                "hypotheses": [hypothesis]}
    preferred = ("expand_transaction_graph", "detect_fan_in", "detect_fan_out",
                 "detect_rapid_pass_through", "detect_cycles")
    action = next((name for name in preferred if name in context["available_actions"]), "finish")
    evidence = context.get("evidence", [])
    rapid = next((index for index, item in enumerate(evidence)
                  if item.get("tool") == "detect_rapid_pass_through"), None)
    rapid_item = evidence[rapid] if rapid is not None else None
    rapid_status = "investigating"
    if rapid_item is not None:
        if rapid_item.get("result"):
            rapid_status = "supported"
        else:
            truncated = rapid_item.get("search_truncated") or (rapid_item.get("scope") or {}).get("truncated")
            rapid_status = "inconclusive" if truncated else "rejected"
    hypotheses = [
        {"id": "rapid_pass_through", "claim": "Incoming value is moved onward soon after receipt.",
         "kind": "suspicious", "status": rapid_status,
         "evidence_refs": [rapid] if rapid is not None else [],
         "support_if": ["A chronological outgoing transfer follows an incoming transfer."],
         "contradict_if": ["No eligible outgoing transfer exists in the complete window."],
         "alternatives": ["Routine settlement can produce the same timing pattern."]},
        dict(BENIGN_HYPOTHESIS),
    ]
    return {"action": action, "purpose": "Test the next bounded transaction-graph question.",
            "hypotheses": hypotheses}
