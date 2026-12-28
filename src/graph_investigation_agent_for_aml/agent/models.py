"""Validate external investigation requests and model decisions."""
from datetime import datetime
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Account identifiers remain strings: leading zeroes are meaningful.
NonEmptyText = Annotated[str, Field(min_length=1)]


class InvestigationRequest(BaseModel):
    """Validate an account investigation request.

    Attributes:
        dataset: Source dataset identifier.
        bank: Bank identifier, preserved as a string.
        account: Account identifier, preserved as a string.
        question: Investigation request.
        start: Inclusive timezone-naive source event time.
        end: Exclusive timezone-naive source event time after start.
        as_of: Optional timezone-aware storage cutoff.

    Example:
        >>> request = InvestigationRequest(dataset="d", bank="1", account="01", question="Review", start="2024-01-01T00:00:00", end="2024-01-02T00:00:00")
    """
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    dataset: NonEmptyText
    bank: NonEmptyText
    account: NonEmptyText
    question: NonEmptyText
    start: datetime
    end: datetime
    as_of: datetime | None = None

    @field_validator("start", "end")
    @classmethod
    def event_time_is_naive(cls, value: datetime) -> datetime:
        if value.utcoffset() is not None:
            raise ValueError("Source event time must not include a timezone")
        return value

    @field_validator("as_of")
    @classmethod
    def cutoff_is_aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.utcoffset() is None:
            raise ValueError("Storage cutoff must include a timezone")
        return value

    @model_validator(mode="after")
    def ordered_window(self) -> Self:
        if self.start >= self.end:
            raise ValueError("Start must precede end")
        return self


class ModelDecision(BaseModel):
    """Validate a model-selected action and hypothesis updates.

    Attributes:
        action: Nonempty action name; the planner checks availability.
        purpose: Short explanation of the action.
        hypotheses: Up to three hypothesis updates.

    Example:
        >>> ModelDecision(action="finish", purpose="Evidence reviewed").action
        'finish'
    """
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, strict=True)

    action: NonEmptyText
    purpose: Annotated[str, Field(min_length=1, max_length=500)]
    hypotheses: list["HypothesisDecision"] = Field(default_factory=list, max_length=3)


class HypothesisDecision(BaseModel):
    """Represent a falsifiable explanation and its evidence references.

    Attributes:
        id: Stable hypothesis identifier.
        claim: The explanation being investigated.
        kind: Suspicious, benign, or data-limitation explanation.
        support_if: Conditions that would support the claim.
        contradict_if: Conditions that would contradict the claim.
        alternatives: Other explanations to consider.
        status: Current investigation status.
        evidence_refs: Indexes into the case evidence list.

    Example:
        >>> HypothesisDecision(id="h1", claim="Routine settlement", kind="benign").status
        'proposed'
    """
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, strict=True)

    id: NonEmptyText
    claim: Annotated[str, Field(min_length=1, max_length=500)]
    kind: Literal["suspicious", "benign", "data_limit"]
    support_if: list[NonEmptyText] = Field(default_factory=list, max_length=3)
    contradict_if: list[NonEmptyText] = Field(default_factory=list, max_length=3)
    alternatives: list[NonEmptyText] = Field(default_factory=list, max_length=3)
    status: Literal["proposed", "investigating", "supported", "rejected", "inconclusive", "unverifiable"] = "proposed"
    evidence_refs: list[int] = Field(default_factory=list, max_length=10)
