"""Small state groups used by the investigation graph."""

from .case import CaseState
from .control import ControlState
from .evidence import EvidenceState
from .exploration import ExplorationState
from .reasoning import ReasoningState


class InvestigationState(CaseState, ReasoningState, ExplorationState, EvidenceState, ControlState, total=False):
    """Shared LangGraph state with unrelated concerns kept in separate groups."""

    report: dict


__all__ = ["CaseState", "ControlState", "EvidenceState", "ExplorationState", "InvestigationState", "ReasoningState"]
