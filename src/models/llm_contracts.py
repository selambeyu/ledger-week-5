from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, Field


class DocumentQualityLLMOutput(BaseModel):
    overall_confidence: float
    is_coherent: bool
    anomalies: list[str] = Field(default_factory=list)
    critical_missing_fields: list[str] = Field(default_factory=list)
    reextraction_recommended: bool = False
    auditor_notes: str = ""


class CreditRiskLLMOutput(BaseModel):
    risk_tier: str
    confidence_score: float
    recommended_limit_usd: Decimal
    rationale: str
    data_quality_caveats: list[str] = Field(default_factory=list)


class FraudAnomalyLLMOutput(BaseModel):
    anomaly_type: str
    description: str
    severity: str
    evidence: str


class FraudPatternLLMOutput(BaseModel):
    anomalies: list[FraudAnomalyLLMOutput] = Field(default_factory=list)
    analyst_summary: str = ""


class OrchestratorDecisionLLMOutput(BaseModel):
    recommendation: str
    confidence_score: float
    executive_summary: str
    key_risks: list[str] = Field(default_factory=list)


class ComplianceNarrativeLLMOutput(BaseModel):
    evidence_summary: str
    regulator_notes: list[str] = Field(default_factory=list)
