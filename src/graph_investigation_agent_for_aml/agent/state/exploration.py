"""Local graph exploration fields."""

from operator import add
from typing import Annotated, TypedDict


class ExplorationState(TypedDict, total=False):
    """Graph data and tool history for a case.

    Attributes:
        graph_data: Bounded expanded graph reused by graph tools and the planner.
        events: Tool actions and their status, purpose, and time. The planner
            uses these to determine the tool budget and available actions.
        frontier: Declared but unused by the current graph state.
        visited: Declared but unused by the current graph state.
        call_fingerprints: Declared but unused by the current graph state.

    Example:
        >>> state: ExplorationState = {"graph_data": None, "events": []}
    """

    graph_data: dict | None
    frontier: list[str]
    visited: list[str]
    call_fingerprints: list[str]
    events: Annotated[list[dict], add]
