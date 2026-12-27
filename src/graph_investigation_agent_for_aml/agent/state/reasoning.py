"""Hypotheses and the next question selected by the investigator."""

from typing import TypedDict


class ReasoningState(TypedDict, total=False):
    """Hypotheses and decisions made during investigation.

    Attributes:
        hypotheses: Explanations updated by the planner and checked in reports.
        next_action: Planner's selected action, used for routing and tool execution.
        purpose: Reason for the action, recorded in the tool event.
        next_question: Copy of purpose stored for a model-selected tool; currently
            has no downstream consumer.
        decision: Validated model decision stored for a model-selected tool;
            currently has no downstream consumer.
        active_hypothesis_id: Declared but unused by the current graph.

    Example:
        >>> state: ReasoningState = {"next_action": "finish"}
    """

    hypotheses: list[dict]
    active_hypothesis_id: str
    next_question: str
    decision: dict
    next_action: str
    purpose: str
