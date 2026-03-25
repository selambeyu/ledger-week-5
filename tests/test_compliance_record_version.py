from __future__ import annotations

from decimal import Decimal

import pytest

from src.commands.handlers import ComplianceCheckCommand, handle_compliance_check_requested
from src.event_store import InMemoryEventStore
from src.models.events import DomainError


@pytest.mark.asyncio
async def test_compliance_record_rejects_midflight_regulation_version_change() -> None:
    store = InMemoryEventStore()
    app_id = "comp-reg-1"

    await handle_compliance_check_requested(
        ComplianceCheckCommand(
            application_id=app_id,
            regulation_set_version="REG-A",
            checks_required=["REG-001", "REG-002"],
        ),
        store,
    )

    with pytest.raises(DomainError) as excinfo:
        await handle_compliance_check_requested(
            ComplianceCheckCommand(
                application_id=app_id,
                regulation_set_version="REG-B",
                checks_required=["REG-001", "REG-002"],
            ),
            store,
        )

    assert excinfo.value.code == "COMPLIANCE_SET_VERSION_CHANGED"

