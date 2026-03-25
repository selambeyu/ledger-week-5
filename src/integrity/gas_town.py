from __future__ import annotations

from typing import Any

from src.models.agent_context import AgentContext
from src.models.events import StoredEvent

_ERROR_TYPES = frozenset({"AgentSessionFailed", "AgentInputValidationFailed"})
_TERMINAL = frozenset({"AgentSessionCompleted", "AgentSessionFailed"})


def _estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4)


def _payload_digest(ev: StoredEvent) -> str:
    key_bits = []
    if ev.event_type == "AgentNodeExecuted":
        key_bits.append(f"node={ev.payload.get('node_name')}")
    if ev.event_type == "AgentToolCalled":
        key_bits.append(f"tool={ev.payload.get('tool_name')}")
    if ev.event_type == "AgentContextLoaded":
        key_bits.append(f"ctx={ev.payload.get('context_source')}")
    tail = ", ".join(key_bits) if key_bits else ""
    return f"- [{ev.stream_position}] {ev.event_type}" + (f" ({tail})" if tail else "")


def _pending_from_last(ev: StoredEvent | None) -> list[str]:
    if ev is None:
        return []
    et = ev.event_type
    if et == "AgentNodeExecuted":
        return [f"Complete or abandon node {ev.payload.get('node_name')!r} (sequence {ev.payload.get('node_sequence')})"]
    if et == "AgentToolCalled":
        return [f"Reconcile tool call {ev.payload.get('tool_name')!r} — confirm output persisted"]
    if et == "AgentOutputWritten":
        return ["Confirm downstream aggregate consumed AgentOutputWritten"]
    if et == "AgentInputValidated":
        return ["Proceed to next execution step after validated input"]
    if et == "AgentSessionStarted":
        return ["Load context (AgentContextLoaded) if missing"]
    return [f"Reconcile open session state after {et}"]


async def reconstruct_agent_context(
    store: Any,
    *,
    agent_id: str,
    session_id: str,
    token_budget: int = 8000,
) -> AgentContext:
    stream = f"agent-{agent_id}-{session_id}"
    events = await store.load_stream(stream, apply_upcast=True)
    last_pos = events[-1].stream_position if events else 0
    last = events[-1] if events else None

    verbatim_positions: set[int] = set()
    if events:
        for e in events[-3:]:
            verbatim_positions.add(e.stream_position)
    for e in events:
        if e.event_type in _ERROR_TYPES:
            verbatim_positions.add(e.stream_position)

    verbatim_recent_events = [
        {
            "event_type": e.event_type,
            "stream_position": e.stream_position,
            "payload": dict(e.payload),
        }
        for e in sorted(
            [ev for ev in events if ev.stream_position in verbatim_positions],
            key=lambda x: x.stream_position,
        )
    ]

    summary_lines: list[str] = []
    for e in events:
        if e.stream_position in verbatim_positions:
            continue
        summary_lines.append(_payload_digest(e))

    summary_text = "Earlier session (summary):\n" + "\n".join(summary_lines) if summary_lines else ""
    verbatim_hdr = "\nVerbatim (last 3 positions + ERROR states):\n"
    verbatim_body = "\n".join(str(x) for x in verbatim_recent_events)
    context_text = (summary_text + verbatim_hdr + verbatim_body).strip()

    used = _estimate_tokens(context_text)
    degraded = used > token_budget
    if degraded:
        context_text = (
            summary_text[: max(0, token_budget * 4 - 400)]
            + "\n[... summary truncated for token budget ...]\n"
            + verbatim_hdr
            + verbatim_body
        )
        used = _estimate_tokens(context_text)

    only_context_boot = bool(events) and len(events) == 1 and events[0].event_type == "AgentContextLoaded"
    if not events:
        health = "HEALTHY"
        needs_reconciliation = False
    elif only_context_boot:
        health = "HEALTHY"
        needs_reconciliation = False
    elif last and last.event_type in _TERMINAL:
        health = "HEALTHY"
        needs_reconciliation = False
    else:
        health = "NEEDS_RECONCILIATION"
        needs_reconciliation = True

    if degraded:
        health = "DEGRADED" if health == "HEALTHY" else health

    return AgentContext(
        context_text=context_text,
        last_event_position=last_pos,
        pending_work=_pending_from_last(last) if needs_reconciliation else [],
        session_health_status=health,
        needs_reconciliation=needs_reconciliation,
        verbatim_recent_events=verbatim_recent_events,
        token_budget=token_budget,
        token_estimate_used=used,
    )
