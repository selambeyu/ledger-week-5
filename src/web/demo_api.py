from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from src.agents.compliance_agent import ComplianceAgent
from src.agents.credit_analysis_agent import CreditAnalysisAgent
from src.agents.decision_orchestrator_agent import DecisionOrchestratorAgent
from src.agents.document_processing_agent import DocumentDescriptor, DocumentProcessingAgent
from src.agents.fraud_detection_agent import FraudDetectionAgent
from src.commands.handlers import (
    HumanReviewCompletedCommand,
    SubmitApplicationCommand,
    handle_human_review_completed,
    handle_submit_application,
)
from src.db import Pool, create_pool
from src.event_store import EventStore
from src.integrity.audit_chain import run_integrity_check
from src.integrity.gas_town import reconstruct_agent_context
from src.mcp.resources import MCPResources
from src.projections import (
    ApplicationSummaryProjection,
    AgentPerformanceLedgerProjection,
    ComplianceAuditView,
    ProjectionDaemon,
)
from src.models.events import (
    AgentNodeExecuted,
    AgentToolCalled,
    CreditAnalysisCompleted,
    DomainError,
    OptimisticConcurrencyError,
)
from src.upcasting.upcasters import build_default_registry
from src.what_if.projector import WhatIfScenario, run_what_if


def _data_root() -> Path:
    # src/web/demo_api.py -> src/web -> src -> (src/data)
    return Path(__file__).resolve().parents[1] / "data"


def _default_documents_for_company(company_id: str) -> list[DocumentDescriptor]:
    """
    Build a minimal, robust document set for the DocumentProcessingAgent.
    Uses files under src/data/{company_id}/ (application_proposal.pdf, income_statement_2024.pdf, etc).
    """

    base = _data_root() / company_id
    if not base.exists():
        raise HTTPException(status_code=404, detail=f"Unknown company_id: {company_id!r} (no folder {base})")

    # Keep document_type values stable, but the downstream logic mostly relies on extracted numeric facts.
    out: list[DocumentDescriptor] = []
    candidates: list[tuple[str, str]] = [
        ("INCOME_STATEMENT", "income_statement_2024.pdf"),
        ("BALANCE_SHEET", "balance_sheet_2024.pdf"),
        ("FINANCIAL_SUMMARY", "financial_summary.csv"),
        ("FINANCIAL_STATEMENTS_XLSX", "financial_statements.xlsx"),
    ]

    for doc_type, filename in candidates:
        p = base / filename
        if p.exists():
            out.append(DocumentDescriptor(doc_type, str(p)))

    # Ensure we always have at least one parseable doc.
    if not out:
        raise HTTPException(
            status_code=400,
            detail=f"No supported documents found for {company_id!r} in {base}.",
        )
    return out


@dataclass
class Runtime:
    pool: Pool
    store: EventStore
    daemon: ProjectionDaemon
    resources: MCPResources


async def create_runtime() -> Runtime:
    dsn = _require_env("DATABASE_URL")
    poll_interval_ms = int(_env_default("PROJECTION_POLL_INTERVAL_MS", "5000"))

    pool = await create_pool(dsn)
    store = EventStore(pool)  # default upcaster registry is applied on load
    daemon = ProjectionDaemon(
        store,
        [ApplicationSummaryProjection(), AgentPerformanceLedgerProjection(), ComplianceAuditView()],
        poll_interval_ms=poll_interval_ms,
    )
    resources = MCPResources(pool, daemon=daemon)
    return Runtime(pool=pool, store=store, daemon=daemon, resources=resources)


def _require_env(name: str) -> str:
    import os

    v = os.environ.get(name)
    if not v:
        raise RuntimeError(f"Missing required env var: {name}")
    return v


def _env_default(name: str, default: str) -> str:
    import os

    return os.environ.get(name, default)


class RunPipelineRequest(BaseModel):
    application_id: str = Field(..., description="loan-{application_id} stream id suffix")
    company_id: str
    requested_amount_usd: Decimal = Field(..., gt=0)
    loan_purpose: str
    submission_channel: str = "api"

    human_review: bool = True
    # If you want a true override scenario, set override=True.
    reviewer_id: str = "LO-Demo"
    override: bool = False
    final_decision: str = "APPROVE"  # accepted: APPROVE/DECLINE/APPROVED/DECLINED
    override_reason: str | None = None


class OCCDemoResponse(BaseModel):
    stream_id: str
    initial_version: int
    collision_expected_version: int
    attempts: list[dict[str, Any]]
    final_version: int
    final_event_count: int


class DemoPipelineResponse(BaseModel):
    application_id: str
    orchestrator_recommendation: str
    orchestrator_confidence: float
    human_review_written: bool
    agent_sessions: dict[str, str]


class SubmitApplicationStepRequest(BaseModel):
    application_id: str
    company_id: str
    requested_amount_usd: Decimal
    loan_purpose: str
    submission_channel: str = "api"


class ProcessDocumentsStepRequest(BaseModel):
    application_id: str
    company_id: str


class CreditStepRequest(BaseModel):
    application_id: str
    agent_id: str = "credit-analysis"


class FraudStepRequest(BaseModel):
    application_id: str
    company_id: str
    agent_id: str = "fraud-detection"


class ComplianceStepRequest(BaseModel):
    application_id: str
    company_id: str
    agent_id: str = "compliance"


class DecisionStepRequest(BaseModel):
    application_id: str
    credit_session_id: str
    fraud_session_id: str
    orchestrator_agent_id: str = "orchestrator"


class HumanReviewStepRequest(BaseModel):
    application_id: str
    reviewer_id: str = "LO-Demo"
    override: bool = False
    final_decision: str = "APPROVE"
    override_reason: str | None = None


class UpcastingDemoResponse(BaseModel):
    stream_id: str
    raw_event_version: int
    loaded_event_version: int
    payload_before: dict[str, Any]
    payload_loaded: dict[str, Any]


class GasTownDemoResponse(BaseModel):
    application_id: str | None = None
    agent_id: str
    session_id: str
    context_health_status: str
    needs_reconciliation: bool
    pending_work: list[str]
    token_estimate_used: int


class WhatIfDemoResponse(BaseModel):
    application_id: str
    projected_recommendation: str | None
    divergence_events: list[dict[str, Any]]


class Step1DecisionHistoryRequest(BaseModel):
    application_id: str
    max_events_per_stream: int = Field(200, ge=1, le=2000)
    payload_char_limit: int = Field(4000, ge=200, le=200000)


class Step1DecisionHistoryResponse(BaseModel):
    application_id: str
    loan_stream_id: str
    compliance_stream_id: str
    contributing_agent_sessions: list[str]
    loan_events: list[dict[str, Any]]
    compliance_events: list[dict[str, Any]]
    agent_events: dict[str, list[dict[str, Any]]]
    integrity_check: dict[str, Any]


async def _wait_for_projection_catchup(runtime: Runtime, *, timeout_s: float = 10.0) -> None:
    """
    For demo UX: wait until projection checkpoints catch up to the event store head.
    """
    deadline = asyncio.get_event_loop().time() + timeout_s
    while True:
        h = await runtime.resources.get_health()
        lags: dict[str, Any] = h.get("projection_lag") or {}
        worst_lag = max((float(v) for v in lags.values()), default=0.0)
        if worst_lag <= 0.0:
            return
        if asyncio.get_event_loop().time() >= deadline:
            return
        await asyncio.sleep(0.25)


def create_demo_api(runtime: Runtime) -> FastAPI:
    app = FastAPI(title="The Ledger Demo API", version="1.0")
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    async def _catch_domain_errors(fn):
        try:
            return await fn()
        except (DomainError, OptimisticConcurrencyError) as exc:
            return HTTPException(status_code=400, detail=exc.to_error_dict())
        except HTTPException:
            raise
        except Exception as exc:
            return HTTPException(status_code=500, detail=str(exc))

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        return await runtime.resources.get_health()

    @app.get("/api/application/{application_id}")
    async def application(application_id: str) -> dict[str, Any] | None:
        return await runtime.resources.get_application(application_id)

    @app.get("/api/application/{application_id}/compliance")
    async def compliance(application_id: str, as_of: str | None = None) -> dict[str, Any] | None:
        ts = None
        if as_of:
            try:
                ts = datetime.fromisoformat(as_of.replace("Z", "+00:00"))
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=f"Invalid as_of timestamp: {as_of!r}") from exc
        return await runtime.resources.get_application_compliance(application_id, as_of=ts)

    @app.get("/api/application/{application_id}/audit-trail")
    async def audit_trail(application_id: str) -> list[dict[str, Any]]:
        return await runtime.resources.get_application_audit_trail(application_id)

    @app.get("/api/application/{application_id}/decision-history")
    async def decision_history(application_id: str) -> list[dict[str, Any]]:
        return await runtime.resources.get_application_decision_history(application_id)

    def _event_to_ui_row(
        ev: Any, *, payload_char_limit: int, include_payload: bool
    ) -> dict[str, Any]:
        meta = dict(getattr(ev, "metadata", {}) or {})
        payload: dict[str, Any] = dict(getattr(ev, "payload", {}) or {})
        payload_out: dict[str, Any] | None = None
        if include_payload:
            payload_json = json.dumps(payload, default=str, ensure_ascii=True)
            if len(payload_json) > payload_char_limit:
                payload_out = {
                    "_truncated": True,
                    "preview": payload_json[:payload_char_limit],
                    "full_length": len(payload_json),
                }
            else:
                payload_out = payload

        return {
            "stream_position": int(ev.stream_position),
            "global_position": int(getattr(ev, "global_position", -1)),
            "event_type": ev.event_type,
            "event_version": int(ev.event_version),
            "recorded_at": ev.recorded_at.isoformat() if getattr(ev, "recorded_at", None) else None,
            "correlation_id": meta.get("correlation_id"),
            "causation_id": meta.get("causation_id"),
            "payload": payload_out if include_payload else None,
        }

    async def _catch_up_after_write() -> None:
        # If the daemon thread isn't running, process at least one batch.
        try:
            if not getattr(runtime.daemon, "_running", False):
                while await runtime.daemon._process_batch():  # noqa: SLF001
                    pass
        except Exception:
            # Demo should still work with daemon running normally.
            pass
        await _wait_for_projection_catchup(runtime, timeout_s=8.0)

    @app.post("/api/demo/step-submit-application", response_model=dict[str, Any])
    async def step_submit_application(req: SubmitApplicationStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            await handle_submit_application(
                SubmitApplicationCommand(
                    application_id=req.application_id,
                    applicant_id=req.company_id,
                    requested_amount_usd=req.requested_amount_usd,
                    loan_purpose=req.loan_purpose,
                    submission_channel=req.submission_channel,
                ),
                runtime.store,
            )
            await _catch_up_after_write()
            return {
                "application_id": req.application_id,
                "loan_stream_id": f"loan-{req.application_id}",
            }

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-process-documents", response_model=dict[str, Any])
    async def step_process_documents(req: ProcessDocumentsStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            docs = _default_documents_for_company(req.company_id)
            out = await DocumentProcessingAgent(runtime.store).process_application(
                application_id=req.application_id,
                documents=docs,
            )
            await _catch_up_after_write()
            return {"application_id": req.application_id, "document_processing": out}

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-credit-analysis", response_model=dict[str, Any])
    async def step_credit_analysis(req: CreditStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            credit = await CreditAnalysisAgent(runtime.store, model_version="credit-v1").run(
                application_id=req.application_id,
                agent_id=req.agent_id,
            )
            await _catch_up_after_write()
            return {
                "application_id": req.application_id,
                "credit_session_id": credit.session_id,
                "confidence_score": credit.confidence_score,
                "risk_tier": credit.risk_tier,
            }

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-fraud-detection", response_model=dict[str, Any])
    async def step_fraud_detection(req: FraudStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            fraud = await FraudDetectionAgent(runtime.store).run(
                application_id=req.application_id,
                company_id=req.company_id,
                agent_id=req.agent_id,
            )
            await _catch_up_after_write()
            return {
                "application_id": req.application_id,
                "fraud_session_id": fraud.session_id,
                "fraud_score": fraud.fraud_score,
                "anomaly_flags": fraud.anomaly_flags,
            }

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-compliance", response_model=dict[str, Any])
    async def step_compliance(req: ComplianceStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            compliance = await ComplianceAgent(runtime.store).run(
                application_id=req.application_id,
                company_id=req.company_id,
                agent_id=req.agent_id,
            )
            await _catch_up_after_write()
            return {
                "application_id": req.application_id,
                "compliance_session_id": compliance.session_id,
                "hard_block": compliance.hard_block,
                "decline_reasons": compliance.decline_reasons,
            }

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-decision", response_model=dict[str, Any])
    async def step_decision(req: DecisionStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            out = await DecisionOrchestratorAgent(runtime.store).run(
                application_id=req.application_id,
                contributing=[
                    ("credit-analysis", req.credit_session_id),
                    ("fraud-detection", req.fraud_session_id),
                ],
                agent_id=req.orchestrator_agent_id,
            )
            await _catch_up_after_write()
            return {
                "application_id": req.application_id,
                "orchestrator_session_id": out.session_id,
                "recommendation": out.recommendation,
                "confidence": out.confidence,
            }

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-human-review", response_model=dict[str, Any])
    async def step_human_review(req: HumanReviewStepRequest) -> dict[str, Any]:
        async def _impl() -> dict[str, Any]:
            final = req.final_decision.strip().upper()
            if final in ("DECLINED", "DECLINE"):
                final_norm = "DECLINE"
            else:
                final_norm = "APPROVE"
            await handle_human_review_completed(
                HumanReviewCompletedCommand(
                    application_id=req.application_id,
                    reviewer_id=req.reviewer_id,
                    override=req.override,
                    final_decision=final_norm,
                    override_reason=req.override_reason,
                ),
                runtime.store,
            )
            await _catch_up_after_write()
            return {"application_id": req.application_id, "human_review_written": True}

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/step-1-decision-history", response_model=Step1DecisionHistoryResponse)
    async def step_1_decision_history(req: Step1DecisionHistoryRequest) -> Step1DecisionHistoryResponse:
        async def _impl() -> Step1DecisionHistoryResponse:
            loan_stream_id = f"loan-{req.application_id}"
            compliance_stream_id = f"compliance-{req.application_id}"

            loan_events = await runtime.store.load_stream(loan_stream_id, apply_upcast=True)
            compliance_events = await runtime.store.load_stream(compliance_stream_id, apply_upcast=True)

            last_decision = None
            for e in reversed(loan_events):
                if e.event_type == "DecisionGenerated":
                    last_decision = e
                    break
            contributing = list((last_decision.payload.get("contributing_agent_sessions") if last_decision else []) or [])

            agent_events: dict[str, list[dict[str, Any]]] = {}
            include_payload = True
            max_n = int(req.max_events_per_stream)
            for agent_stream_id in contributing:
                evs = await runtime.store.load_stream(agent_stream_id, apply_upcast=True)
                agent_events[agent_stream_id] = [
                    _event_to_ui_row(
                        x, payload_char_limit=req.payload_char_limit, include_payload=include_payload
                    )
                    for x in evs[:max_n]
                ]

            return Step1DecisionHistoryResponse(
                application_id=req.application_id,
                loan_stream_id=loan_stream_id,
                compliance_stream_id=compliance_stream_id,
                contributing_agent_sessions=contributing,
                loan_events=[
                    _event_to_ui_row(x, payload_char_limit=req.payload_char_limit, include_payload=include_payload)
                    for x in loan_events[:max_n]
                ],
                compliance_events=[
                    _event_to_ui_row(x, payload_char_limit=req.payload_char_limit, include_payload=include_payload)
                    for x in compliance_events[:max_n]
                ],
                agent_events=agent_events,
                integrity_check=await run_integrity_check(
                    runtime.store,
                    stream_id=loan_stream_id,
                    append_checkpoint=False,
                ),
            )

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/run-pipeline", response_model=DemoPipelineResponse)
    async def run_pipeline(req: RunPipelineRequest) -> DemoPipelineResponse:
        async def _impl() -> DemoPipelineResponse:
            # 1) Submit loan
            await handle_submit_application(
                SubmitApplicationCommand(
                    application_id=req.application_id,
                    applicant_id=req.company_id,
                    requested_amount_usd=req.requested_amount_usd,
                    loan_purpose=req.loan_purpose,
                    submission_channel=req.submission_channel,
                ),
                runtime.store,
            )

            # 2) Document processing
            docs = _default_documents_for_company(req.company_id)
            await DocumentProcessingAgent(runtime.store).process_application(
                application_id=req.application_id,
                documents=docs,
            )

            # 3) Credit -> Fraud -> Compliance
            credit = await CreditAnalysisAgent(runtime.store).run(application_id=req.application_id)
            fraud = await FraudDetectionAgent(runtime.store).run(
                application_id=req.application_id, company_id=req.company_id
            )
            compliance = await ComplianceAgent(runtime.store).run(
                application_id=req.application_id, company_id=req.company_id
            )

            # 4) Orchestrate decision
            out = await DecisionOrchestratorAgent(runtime.store).run(
                application_id=req.application_id,
                contributing=[
                    ("credit-analysis", credit.session_id),
                    ("fraud-detection", fraud.session_id),
                ],
            )

            # 5) Human review (always write a decision event for UI clarity)
            human_written = False
            if req.human_review:
                final = req.final_decision.strip().upper()
                if final in ("DECLINED", "DECLINE"):
                    final_norm = "DECLINE"
                else:
                    final_norm = "APPROVE"

                if req.override and not req.override_reason:
                    raise DomainError(
                        "override_reason required when override is true",
                        code="OVERRIDE_REASON_REQUIRED",
                        field="override_reason",
                        details={},
                    )

                await handle_human_review_completed(
                    HumanReviewCompletedCommand(
                        application_id=req.application_id,
                        reviewer_id=req.reviewer_id,
                        override=req.override,
                        final_decision=final_norm,
                        override_reason=req.override_reason,
                    ),
                    runtime.store,
                )
                human_written = True

            # Wait so UI reads fresh projections (deterministic demo UX).
            await _wait_for_projection_catchup(runtime, timeout_s=12.0)

            return DemoPipelineResponse(
                application_id=req.application_id,
                orchestrator_recommendation=out.recommendation,
                orchestrator_confidence=out.confidence,
                human_review_written=human_written,
                agent_sessions={
                    "credit": credit.session_id,
                    "fraud": fraud.session_id,
                    "compliance": getattr(compliance, "session_id", "unknown"),
                    "orchestrator": getattr(out, "session_id", "unknown"),
                },
            )

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/occ-double-append", response_model=OCCDemoResponse)
    async def occ_double_append(application_id: str | None = None) -> OCCDemoResponse:
        async def _impl() -> OCCDemoResponse:
            demo_app_id = application_id or "occ-app"
            stream = f"loan-{demo_app_id}-occ-demo"

            # Ensure stream has version 3 (append 3 events at once).
            v = await runtime.store.stream_version(stream)
            if v < 0:
                await runtime.store.append(
                    stream,
                    [
                        CreditAnalysisCompleted(
                            application_id=demo_app_id,
                            agent_id="a1",
                            session_id="s1",
                            model_version="m1",
                            confidence_score=0.9,
                            risk_tier="LOW",
                            recommended_limit_usd=Decimal("1000"),
                            analysis_duration_ms=1,
                            input_data_hash="h1",
                        ),
                        CreditAnalysisCompleted(
                            application_id=demo_app_id,
                            agent_id="a1",
                            session_id="s1",
                            model_version="m1",
                            confidence_score=0.8,
                            risk_tier="LOW",
                            recommended_limit_usd=Decimal("1000"),
                            analysis_duration_ms=1,
                            input_data_hash="h1b",
                        ),
                        CreditAnalysisCompleted(
                            application_id=demo_app_id,
                            agent_id="a1",
                            session_id="s1",
                            model_version="m1",
                            confidence_score=0.85,
                            risk_tier="MEDIUM",
                            recommended_limit_usd=Decimal("900"),
                            analysis_duration_ms=1,
                            input_data_hash="h1c",
                        ),
                    ],
                    expected_version=-1,
                )

            initial_v = await runtime.store.stream_version(stream)
            if initial_v != 3:
                raise DomainError(
                    "OCC demo requires stream version 3",
                    code="OCC_DEMO_BAD_VERSION",
                    details={"initial_version": initial_v},
                )

            async def attempt(agent_suffix: str) -> dict[str, Any]:
                # Phase 1: collide on expected_version=3
                try:
                    await runtime.store.append(
                        stream,
                        [
                            CreditAnalysisCompleted(
                                application_id=demo_app_id,
                                agent_id=f"a-{agent_suffix}",
                                session_id=f"s-{agent_suffix}",
                                model_version="m1",
                                confidence_score=0.83,
                                risk_tier="MEDIUM",
                                recommended_limit_usd=Decimal("800"),
                                analysis_duration_ms=2,
                                input_data_hash=f"h-{agent_suffix}",
                            )
                        ],
                        expected_version=3,
                    )
                    return {
                        "agent_suffix": agent_suffix,
                        "phase1": "ok",
                        "phase2": None,
                        "error_type": None,
                        "status_text": "first_write_succeeded",
                    }
                except OptimisticConcurrencyError:
                    # Phase 2: reload version and retry once.
                    v = await runtime.store.stream_version(stream)
                    try:
                        await runtime.store.append(
                            stream,
                            [
                                CreditAnalysisCompleted(
                                    application_id=demo_app_id,
                                    agent_id=f"a-{agent_suffix}",
                                    session_id=f"s-{agent_suffix}",
                                    model_version="m1",
                                    confidence_score=0.83,
                                    risk_tier="MEDIUM",
                                    recommended_limit_usd=Decimal("800"),
                                    analysis_duration_ms=2,
                                    input_data_hash=f"h-retry-{agent_suffix}",
                                )
                            ],
                            expected_version=v,
                        )
                        return {
                            "agent_suffix": agent_suffix,
                            "phase1": "occ",
                            "phase2": "retry_ok",
                            "retry_expected_version": v,
                            "error_type": "OptimisticConcurrencyError",
                            "status_text": "occ_then_retry_succeeded",
                        }
                    except OptimisticConcurrencyError:
                        return {
                            "agent_suffix": agent_suffix,
                            "phase1": "occ",
                            "phase2": "retry_occ",
                            "retry_expected_version": v,
                            "error_type": "OptimisticConcurrencyError",
                            "status_text": "occ_then_retry_failed",
                        }

            res = await asyncio.gather(attempt("1"), attempt("2"))
            final_v = await runtime.store.stream_version(stream)
            events = await runtime.store.load_stream(stream, apply_upcast=False)
            return OCCDemoResponse(
                stream_id=stream,
                initial_version=3,
                collision_expected_version=3,
                attempts=list(res),
                final_version=final_v,
                final_event_count=len(events),
            )

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/upcasting-demo", response_model=UpcastingDemoResponse)
    async def upcasting_demo(application_id: str | None = None) -> UpcastingDemoResponse:
        async def _impl() -> UpcastingDemoResponse:
            demo_app_id = application_id or f"up-{uuid4().hex[:6]}"
            stream = f"loan-{demo_app_id}-upcast-demo"

            # Insert a legacy CreditAnalysisCompleted (event_version=1).
            v1_payload = {
                "application_id": demo_app_id,
                "agent_id": "ag1",
                "session_id": "s1",
                "risk_tier": "LOW",
                "recommended_limit_usd": "1000",
                "analysis_duration_ms": 10,
                "input_data_hash": "h",
            }

            async with runtime.pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO event_streams (stream_id, aggregate_type, current_version)
                    VALUES ($1, 'LoanApplication', 1)
                    """,
                    stream,
                )
                await conn.execute(
                    """
                    INSERT INTO events (
                        event_id, stream_id, stream_position, event_type, event_version, payload, metadata
                    ) VALUES (
                        gen_random_uuid(), $1, 1, 'CreditAnalysisCompleted', 1, $2::jsonb, '{}'::jsonb
                    )
                    """,
                    stream,
                    json.dumps(v1_payload),
                )

            # Load applies upcaster chain (v1 -> v2) automatically.
            loaded = await runtime.store.load_stream(stream)
            loaded_event = [e for e in loaded if e.event_type == "CreditAnalysisCompleted"][0]

            # Raw DB row: prove stored payload & event_version are unchanged.
            async with runtime.pool.acquire() as conn:
                row = await conn.fetchrow(
                    """
                    SELECT payload, event_version FROM events
                    WHERE stream_id = $1 AND stream_position = 1
                    """,
                    stream,
                )
            raw_event_version = int(row["event_version"])
            payload_before = dict(row["payload"])

            return UpcastingDemoResponse(
                stream_id=stream,
                raw_event_version=raw_event_version,
                loaded_event_version=loaded_event.event_version,
                payload_before=payload_before,
                payload_loaded=dict(loaded_event.payload),
            )

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/gas-town", response_model=GasTownDemoResponse)
    async def gas_town_demo(application_id: str | None = None, token_budget: int = 8000) -> GasTownDemoResponse:
        async def _impl() -> GasTownDemoResponse:
            agent_id = "credit-analysis"
            suffix = uuid4().hex[:6]
            if application_id:
                session_id = f"{application_id[:8]}-{suffix}"
            else:
                session_id = uuid4().hex[:12]
            stream = f"agent-{agent_id}-{session_id}"

            # Start a session (writes AgentContextLoaded). This must be the first event.
            from src.commands.handlers import StartAgentSessionCommand, handle_start_agent_session

            await handle_start_agent_session(
                StartAgentSessionCommand(
                    agent_id=agent_id,
                    session_id=session_id,
                    context_source="fresh",
                    event_replay_from_position=0,
                    context_token_count=0,
                    model_version="ctx-demo",
                ),
                runtime.store,
            )

            v = await runtime.store.stream_version(stream)
            # Append a non-terminal node execution event to simulate crash mid-flight.
            await runtime.store.append(
                stream,
                [
                    AgentNodeExecuted(
                        session_id=session_id,
                        agent_type=agent_id,
                        node_name="load_external_data",
                        node_sequence=1,
                        input_keys=["application_id"],
                        output_keys=["input_data"],
                        llm_called=False,
                        duration_ms=5,
                    )
                ],
                expected_version=v,
            )

            ctx = await reconstruct_agent_context(
                runtime.store,
                agent_id=agent_id,
                session_id=session_id,
                token_budget=token_budget,
            )
            return GasTownDemoResponse(
                application_id=application_id,
                agent_id=agent_id,
                session_id=session_id,
                context_health_status=ctx.session_health_status,
                needs_reconciliation=bool(ctx.needs_reconciliation),
                pending_work=list(ctx.pending_work),
                token_estimate_used=ctx.token_estimate_used,
            )

        # Gas Town demo is intentionally a bit “low level”; if it fails, fall back to a clearer error.
        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    @app.post("/api/demo/what-if", response_model=WhatIfDemoResponse)
    async def what_if_demo(application_id: str, substitute_credit_risk_tier: str = "HIGH") -> WhatIfDemoResponse:
        async def _impl() -> WhatIfDemoResponse:
            out = await run_what_if(
                runtime.store,
                WhatIfScenario(
                    application_id=application_id,
                    substitute_credit_risk_tier=substitute_credit_risk_tier,
                ),
            )
            return WhatIfDemoResponse(
                application_id=application_id,
                projected_recommendation=out.get("projected_recommendation"),
                divergence_events=list(out.get("divergence_events") or []),
            )

        result = await _catch_domain_errors(_impl)
        if isinstance(result, HTTPException):
            raise result
        return result

    return app

