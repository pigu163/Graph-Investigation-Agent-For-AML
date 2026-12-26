"""Budget and lifecycle fields for one investigation."""

from typing import TypedDict


class ControlState(TypedDict, total=False):
    step: int
    max_calls: int
    retry_count: int
    stale_rounds: int
    stop_reason: str
