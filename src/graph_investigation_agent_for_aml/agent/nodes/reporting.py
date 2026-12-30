"""Final report node."""

from ..report import build_report
from ..state import InvestigationState


def report_node(state: InvestigationState) -> dict:
    """Build the final report and return its state update."""
    return {"report": build_report(state)}
