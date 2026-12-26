"""Final report node."""

from ..report import build_report


def build_report_node():
    """Return the pure finalization node."""
    return lambda state: {"report": build_report(state)}
