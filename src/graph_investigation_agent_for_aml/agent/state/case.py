"""Case identity and immutable investigation scope."""

from typing import TypedDict


class CaseState(TypedDict, total=False):
    case: dict
