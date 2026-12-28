"""Budget and lifecycle fields for one investigation."""

from typing import TypedDict


class ControlState(TypedDict, total=False):
    """Investigation stop information and declared control fields.

    Attributes:
        stop_reason: Planner's finish, budget, or model-error reason, included in reports.
        step: Declared but unused by the current graph.
        max_calls: Declared but unused; model call limits live in the adapter.
        retry_count: Declared but unused by the current graph.
        stale_rounds: Declared but unused by the current graph.

    Example:
        >>> state: ControlState = {"stop_reason": "agent_finished"}
    """

    step: int
    max_calls: int
    retry_count: int
    stale_rounds: int
    stop_reason: str
