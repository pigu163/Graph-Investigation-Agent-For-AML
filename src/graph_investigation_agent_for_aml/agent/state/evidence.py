"""Validated observations collected from analytical tools."""

from typing import TypedDict


class EvidenceState(TypedDict, total=False):
    evidence: list[dict]
    verified_ids: list[str]
    counter_ids: list[str]
    pending_claims: list[dict]
    rejected_claims: list[dict]
