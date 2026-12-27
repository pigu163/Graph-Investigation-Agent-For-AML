"""Small state groups used by the investigation graph."""

from .case import CaseState
from .control import ControlState
from .evidence import EvidenceState
from .exploration import ExplorationState
from .reasoning import ReasoningState


class InvestigationState(CaseState, ReasoningState, ExplorationState, EvidenceState, ControlState, total=False):
    """Shared state passed between the plan, tool, and report nodes.

        build_graph uses this combined TypedDict as its StateGraph schema. The
        inherited groups define case, reasoning, exploration, evidence, and
        control fields. Keys are optional in the schema, though nodes still
        require the inputs they use.

    Attributes:
        report: Structured result written by the report node and read by the
            CLI or API after graph completion.

    Example:
        >>> state: InvestigationState = {"case": {}, "evidence": [], "events": []}
    """

    report: dict


__all__ = ["CaseState", "ControlState", "EvidenceState", "ExplorationState", "InvestigationState", "ReasoningState"]
