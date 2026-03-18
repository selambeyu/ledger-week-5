from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, ClassVar
from uuid import UUID

from pydantic import BaseModel, Field


class OptimisticConcurrencyError(Exception):
    """Raised when expected and actual stream versions do not match."""


class Event(BaseModel):
    event_type: ClassVar[str] = "Event"

    event_id: UUID
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def to_payload(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


class ApplicationSubmitted(Event):
    event_type: ClassVar[str] = "ApplicationSubmitted"

    application_id: UUID
    applicant_name: str


class ApplicationApproved(Event):
    event_type: ClassVar[str] = "ApplicationApproved"

    application_id: UUID
    approved_by: str
