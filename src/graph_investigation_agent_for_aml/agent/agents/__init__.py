"""Agent-facing contracts and prompts."""

from .investigator import BENIGN_HYPOTHESIS, SYSTEM_PROMPT, merge_hypotheses
from .scripted import scripted_decision

__all__ = ["BENIGN_HYPOTHESIS", "SYSTEM_PROMPT", "merge_hypotheses", "scripted_decision"]
