from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class CompanyProfile:
    company_id: str
    jurisdiction: str
    legal_type: str
    founded_year: int


class ApplicantRegistryClient:
    """
    Lightweight read-only registry client placeholder.
    In production this would query applicant_registry.* tables.
    """

    async def get_company_profile(self, company_id: str) -> CompanyProfile:
        jurisdiction = "MT" if company_id.endswith("MT") or "montana" in company_id.lower() else "CA"
        legal_type = "LLC"
        founded_year = 2018
        return CompanyProfile(
            company_id=company_id,
            jurisdiction=jurisdiction,
            legal_type=legal_type,
            founded_year=founded_year,
        )

    async def get_financial_history(self, company_id: str) -> list[dict[str, Any]]:
        base = sum(ord(c) for c in company_id) % 1000
        return [
            {"year": 2023, "revenue": 900_000 + base * 10, "net_income": 80_000},
            {"year": 2024, "revenue": 1_050_000 + base * 10, "net_income": 95_000},
            {"year": 2025, "revenue": 1_100_000 + base * 10, "net_income": 100_000},
        ]

    async def get_compliance_flags(self, company_id: str) -> list[dict[str, Any]]:
        flags: list[dict[str, Any]] = []
        if "sanction" in company_id.lower():
            flags.append({"flag_type": "SANCTIONS_REVIEW", "is_active": True})
        return flags
