from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class AgentContext(BaseModel):
    context_text: str
    last_event_position: int
    pending_work: list[str] = Field(default_factory=list)
    session_health_status: str
    needs_reconciliation: bool = False
    verbatim_recent_events: list[dict[str, Any]] = Field(default_factory=list)
    token_budget: int = 8000
    token_estimate_used: int = 0
