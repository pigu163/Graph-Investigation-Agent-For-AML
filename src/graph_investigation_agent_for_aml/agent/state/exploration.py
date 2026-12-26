"""Local graph exploration fields."""

from typing import TypedDict


class ExplorationState(TypedDict, total=False):
    graph_data: dict | None
    frontier: list[str]
    visited: list[str]
    call_fingerprints: list[str]
    events: list[dict]
