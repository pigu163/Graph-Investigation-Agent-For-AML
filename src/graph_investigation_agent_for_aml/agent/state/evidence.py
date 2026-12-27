"""Validated observations collected from analytical tools."""

from typing import TypedDict


class EvidenceState(TypedDict, total=False):
    """Observations collected from analytical tools.

    Attributes:
        evidence: Successful tool outputs, appended by the tool node and read by
            the planner and report builder.
        verified_ids: Declared but unused by the current graph.
        counter_ids: Declared but unused by the current graph.
        pending_claims: Declared but unused by the current graph.
        rejected_claims: Declared but unused by the current graph. The report
            builder validates references using local variables.

    Example:
        >>> state: EvidenceState = {"evidence": []}
    """

    evidence: list[dict]
    verified_ids: list[str]
    counter_ids: list[str]
    pending_claims: list[dict]
    rejected_claims: list[dict]
