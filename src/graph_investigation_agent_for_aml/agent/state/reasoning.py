"""Hypotheses and the next question selected by the investigator."""

from typing import TypedDict


class ReasoningState(TypedDict, total=False):
    hypotheses: list[dict]
    active_hypothesis_id: str
    next_question: str
    decision: dict
    next_action: str
    purpose: str
