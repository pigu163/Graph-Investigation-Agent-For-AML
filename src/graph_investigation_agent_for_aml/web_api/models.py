"""HTTP request schemas."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class StartInvestigation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    alert_id: str = Field(min_length=1, max_length=128)
    party: Literal["sender", "recipient"]
    window_hours: int = Field(default=24, ge=1, le=720)


class Disposition(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["accepted", "further_review", "closed"]
    note: str = Field(default="", max_length=2000)


class QueueInvestigation(StartInvestigation):
    group_id: str | None = Field(default=None, max_length=1024)
    priority: int = Field(default=0, ge=0, le=10)
