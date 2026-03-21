from __future__ import annotations

from src.models.events import StoredEvent


class AuditLedgerAggregate:
    def __init__(self, entity_type: str, entity_id: str) -> None:
        self.entity_type = entity_type
        self.entity_id = entity_id
        self.version: int = -1

    @classmethod
    async def load(cls, store, entity_type: str, entity_id: str) -> AuditLedgerAggregate:
        stream_id = f"audit-{entity_type}-{entity_id}"
        events = await store.load_stream(stream_id)
        agg = cls(entity_type, entity_id)
        for ev in events:
            agg._apply(ev)
        return agg

    def _apply(self, event: StoredEvent) -> None:
        self.version = event.stream_position
