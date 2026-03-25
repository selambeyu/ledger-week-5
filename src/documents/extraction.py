from __future__ import annotations

import csv
import re
from pathlib import Path
from typing import Any

from openpyxl import load_workbook
from pypdf import PdfReader

_ALIASES: dict[str, str] = {
    "total_revenue": "total_revenue",
    "revenue": "total_revenue",
    "net_income": "net_income",
    "net income": "net_income",
    "total_assets": "total_assets",
    "total assets": "total_assets",
    "total_liabilities": "total_liabilities",
    "total liabilities": "total_liabilities",
    "ebitda": "ebitda",
    "cogs": "cogs",
    "cost_of_goods_sold": "cogs",
    "gross_profit": "gross_profit",
    "gross profit": "gross_profit",
}

_TARGET_KEYS: tuple[str, ...] = (
    "total_revenue",
    "net_income",
    "total_assets",
    "total_liabilities",
    "ebitda",
    "cogs",
    "gross_profit",
)


def extract_financial_facts(document_path: Path) -> dict[str, Any]:
    ext = document_path.suffix.lower()
    if ext == ".csv":
        facts = _from_csv(document_path)
    elif ext == ".xlsx":
        facts = _from_xlsx(document_path)
    elif ext == ".pdf":
        facts = _from_pdf(document_path)
    else:
        facts = {}
    out = _normalize_facts(facts)
    out["source_format"] = ext.lstrip(".")
    return out


def _normalize_facts(raw: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {k: None for k in _TARGET_KEYS}
    for k, v in raw.items():
        canonical = _ALIASES.get(str(k).strip().lower().replace(" ", "_"))
        if canonical is None:
            continue
        out[canonical] = _to_number(v)
    return out


def _from_csv(path: Path) -> dict[str, Any]:
    values: dict[str, Any] = {}
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            key = (
                row.get("field")
                or row.get("metric")
                or row.get("name")
                or row.get("label")
                or ""
            )
            value = row.get("value") or row.get("2024") or row.get("amount")
            if key:
                values[key] = value
    return values


def _from_xlsx(path: Path) -> dict[str, Any]:
    wb = load_workbook(path, read_only=True, data_only=True)
    values: dict[str, Any] = {}
    for ws in wb.worksheets:
        for row in ws.iter_rows(min_row=1, max_col=6, values_only=True):
            if not row:
                continue
            non_empty = [c for c in row if c is not None and str(c).strip() != ""]
            if len(non_empty) < 2:
                continue
            key_cell = None
            for c in non_empty:
                lowered = str(c).strip().lower().replace(" ", "_")
                if lowered in _ALIASES:
                    key_cell = c
                    break
            if key_cell is None:
                key_cell = non_empty[0]
            value_cell = non_empty[-1]
            values[str(key_cell).strip()] = value_cell
    return values


def _from_pdf(path: Path) -> dict[str, Any]:
    reader = PdfReader(str(path))
    text = "\n".join((p.extract_text() or "") for p in reader.pages)
    out = _extract_pairs_from_text(text)
    if all(v is None for v in _normalize_facts(out).values()):
        out = _extract_with_regex(text)
    return out


def _extract_pairs_from_text(text: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    for line in lines:
        lowered = line.lower()
        for alias, canonical in _ALIASES.items():
            alias_text = alias.replace("_", " ")
            if alias_text not in lowered:
                continue
            value = _find_numeric_token(line)
            if value is not None:
                out[canonical] = value
    return out


def _extract_with_regex(text: str) -> dict[str, Any]:
    patterns = {
        "total_revenue": r"(?:total\s+revenue|revenue)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        "net_income": r"(?:net\s+income)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        "total_assets": r"(?:total\s+assets)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        "total_liabilities": r"(?:total\s+liabilities)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        "ebitda": r"(?:ebitda)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        "cogs": r"(?:cogs|cost of goods sold)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
        "gross_profit": r"(?:gross\s+profit)\s*[:\-]?\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)",
    }
    out: dict[str, Any] = {}
    for key, pat in patterns.items():
        m = re.search(pat, text, flags=re.IGNORECASE)
        if m:
            out[key] = m.group(1)
    return out


def _find_numeric_token(line: str) -> str | None:
    # Accepts values like 1,234,567.89 and accounting negatives "(12,345.67)".
    matches = re.findall(r"\(?\$?[0-9][0-9,]*(?:\.[0-9]+)?\)?", line)
    if not matches:
        return None
    candidate = matches[-1].replace("$", "")
    if candidate.startswith("(") and candidate.endswith(")"):
        return f"-{candidate[1:-1]}"
    return candidate


def _to_number(value: Any) -> float | None:
    if value is None:
        return None
    txt = str(value).strip().replace(",", "")
    if txt == "":
        return None
    try:
        return float(txt)
    except ValueError:
        return None
