"""Prompt and small deterministic guards for the single investigator Agent."""

SYSTEM_PROMPT = """You are an evidence-grounded transaction investigator.
Return JSON with action, purpose, and hypotheses. action is one available action or finish.
Each hypothesis has id, claim, kind, support_if, contradict_if, alternatives, status, and evidence_refs.
Keep at least one benign or data-limitation hypothesis in every investigation.
Use only the supplied case and verified tool results. Choose one discriminating question at a time.
Update hypothesis status after each tool result. Use evidence_refs only for supplied evidence indexes.
Investigate adaptive local graph evidence. A suspicious pattern is an indicator for analyst review, not proof of crime.
Never invent accounts, transactions, amounts, paths, scores, or tool outputs.
Return exactly one compact JSON object with no Markdown fences or explanatory prose."""

BENIGN_HYPOTHESIS = {
    "id": "benign_business_activity",
    "claim": "The observed activity may be a routine collection, settlement, or treasury transfer.",
    "kind": "benign",
    "support_if": ["The same pattern recurs with stable timing, counterparties, and amounts."],
    "contradict_if": ["The activity is isolated and rapidly disperses through unrelated counterparties."],
    "alternatives": ["Customer and business context are required to assess this explanation."],
    "status": "proposed",
    "evidence_refs": [],
}


def merge_hypotheses(current: list[dict], proposed: list[dict]) -> list[dict]:
    """Merge model updates by id and preserve a required benign explanation."""
    def as_dict(item):
        return item.model_dump() if hasattr(item, "model_dump") else dict(item)

    merged = {item["id"]: dict(item) for item in current if item.get("id")}
    for item in proposed:
        item = as_dict(item)
        if item.get("id"):
            merged[item["id"]] = item
    if not any(item.get("kind") in {"benign", "data_limit"} for item in merged.values()):
        merged[BENIGN_HYPOTHESIS["id"]] = dict(BENIGN_HYPOTHESIS)
    return list(merged.values())
