"""Small state groups used by the investigation graph."""

from .case import CaseState
from .control import ControlState
from .evidence import EvidenceState
from .exploration import ExplorationState
from .reasoning import ReasoningState


class InvestigationState(CaseState, ReasoningState, ExplorationState, EvidenceState, ControlState, total=False):
    """Shared case fields used by the parent investigation graph.

        The parent graph extends these fields with batch and worker results.
        Each hypothesis worker uses its own state and returns a validated report.
        Some inherited fields also support the sequential comparison baseline.

    Attributes:
        report: Structured result written by the report node and read by the
            CLI or API after graph completion.

    Example:
        >>> state: InvestigationState = {"case": {}, "evidence": [], "events": []}
    """

    report: dict


__all__ = ["CaseState", "ControlState", "EvidenceState", "ExplorationState", "InvestigationState", "ReasoningState"]
