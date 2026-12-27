"""Case identity and immutable investigation scope."""

from typing import TypedDict


class CaseState(TypedDict, total=False):
    """Case information shared by the planner, tools, and report builder.

    Attributes:
        case: Target, dataset, time window, question, and optional trigger.
            Supplied when the graph is invoked and passed to each tool.

    Example:
        >>> state: CaseState = {"case": {"account": "A1"}}
    """

    case: dict
