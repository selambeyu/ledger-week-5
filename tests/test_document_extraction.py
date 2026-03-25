from __future__ import annotations

from pathlib import Path

from src.documents.extraction import _extract_pairs_from_text, extract_financial_facts


def test_extract_pairs_from_text_parses_accounting_lines() -> None:
    text = """
    Total Revenue ............ 6,376,031.96
    Net Income ............... 120,142.37
    Total Assets ............. 14,965,437.04
    Total Liabilities ........ 10,463,719.89
    EBITDA ................... 514,335.41
    """
    out = _extract_pairs_from_text(text)
    assert out["total_revenue"] == "6,376,031.96"
    assert out["net_income"] == "120,142.37"
    assert out["total_assets"] == "14,965,437.04"
    assert out["total_liabilities"] == "10,463,719.89"
    assert out["ebitda"] == "514,335.41"


def test_extract_financial_facts_from_csv_fixture() -> None:
    csv_path = (
        Path(__file__).resolve().parents[1]
        / "starter"
        / "documents"
        / "COMP-001"
        / "financial_summary.csv"
    )
    facts = extract_financial_facts(csv_path)
    assert facts["total_revenue"] is not None
    assert facts["net_income"] is not None
    assert facts["total_assets"] is not None
    assert facts["total_liabilities"] is not None
