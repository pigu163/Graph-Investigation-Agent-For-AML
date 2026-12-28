"""Final report node."""

from ..report import build_report


def build_report_node():
    """Create the node that places the final report in state.

    Returns:
        A callable that accepts a state and returns its report update.

    Example:
        >>> node = build_report_node()
    """
    return lambda state: {"report": build_report(state)}
