"""Prompt and small deterministic guards for the single investigator Agent."""

from ...prompts import SYSTEM_PROMPT as SYSTEM_PROMPT  # noqa: PLC0414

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
    """Merge hypothesis updates and retain a benign or data-limitation explanation.

    Args:
        current: Existing hypothesis dictionaries.
        proposed: New dictionaries or Pydantic hypothesis models.

    Returns:
        Merged hypotheses keyed by ID, including a benign default when needed.

    Example:
        >>> any(h["kind"] == "benign" for h in merge_hypotheses([], []))
        True
    """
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
