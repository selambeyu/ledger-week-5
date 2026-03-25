from __future__ import annotations

import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, TypedDict
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from src.commands.handlers import (
    CreditAnalysisCompletedCommand,
    StartAgentSessionCommand,
    handle_credit_analysis_completed,
    handle_start_agent_session,
)
from src.agents.llm_runtime import LLMRuntime
from src.event_store import EventStore
from src.models.llm_contracts import CreditRiskLLMOutput
from src.models.events import (
    AgentNodeExecuted,
    AgentOutputWritten,
    AgentSessionCompleted,
    AgentSessionFailed,
    AgentToolCalled,
    DomainError,
)


class CreditState(TypedDict, total=False):
    application_id: str
    agent_id: str
    session_id: str
    model_version: str
    confidence_score: float
    risk_tier: str
    recommended_limit_usd: Decimal
    input_data: dict[str, Any]
    basis: str
    data_quality_caveats: list[str]
    node_seq: int
    agent_stream: str
    agent_version: int
    loan_version: int


@dataclass(frozen=True)
class CreditAnalysisResult:
    application_id: str
    session_id: str
    confidence_score: float
    risk_tier: str
    recommended_limit_usd: Decimal


class CreditAnalysisAgent:
    def __init__(self, store: EventStore, *, model_version: str = "credit-v1") -> None:
        self._store = store
        self._model_version = model_version
        self._llm = LLMRuntime()
        self._graph = self._build_graph().compile()

    async def run(
        self,
        *,
        application_id: str,
        agent_id: str = "credit-analysis",
        session_id: str | None = None,
    ) -> CreditAnalysisResult:
        sid = session_id or uuid4().hex[:12]
        await handle_start_agent_session(
            StartAgentSessionCommand(
                agent_id=agent_id,
                session_id=sid,
                context_source="fresh",
                event_replay_from_position=0,
                context_token_count=0,
                model_version=self._model_version,
            ),
            self._store,
        )
        agent_stream = f"agent-{agent_id}-{sid}"
        av = await self._store.stream_version(agent_stream)
        state: CreditState = {
            "application_id": application_id,
            "agent_id": agent_id,
            "session_id": sid,
            "model_version": self._model_version,
            "node_seq": 0,
            "agent_stream": agent_stream,
            "agent_version": av,
        }
        try:
            final = await self._graph.ainvoke(state)
            final["agent_version"] = await self._store.stream_version(agent_stream)
            completed = AgentSessionCompleted(
                session_id=sid,
                agent_type="credit-analysis",
                total_nodes_executed=final["node_seq"],
                next_agent_triggered="fraud-detection",
            )
            final["agent_version"] = await self._store.append(
                agent_stream, [completed], expected_version=final["agent_version"]
            )
            return CreditAnalysisResult(
                application_id=application_id,
                session_id=sid,
                confidence_score=final["confidence_score"],
                risk_tier=final["risk_tier"],
                recommended_limit_usd=final["recommended_limit_usd"],
            )
        except Exception as exc:
            current = await self._store.stream_version(agent_stream)
            failed = AgentSessionFailed(
                session_id=sid,
                agent_type="credit-analysis",
                error_type=type(exc).__name__,
                error_message=str(exc),
                last_successful_node=None,
                recoverable=True,
            )
            await self._store.append(agent_stream, [failed], expected_version=current)
            raise

    def _build_graph(self) -> StateGraph:
        graph: StateGraph = StateGraph(CreditState)
        graph.add_node("validate_inputs", self._node_validate_inputs)
        graph.add_node("load_external_data", self._node_load_external_data)
        graph.add_node("analyze_credit_risk", self._node_analyze_credit_risk)
        graph.add_node("write_output", self._node_write_output)
        graph.add_edge(START, "validate_inputs")
        graph.add_edge("validate_inputs", "load_external_data")
        graph.add_edge("load_external_data", "analyze_credit_risk")
        graph.add_edge("analyze_credit_risk", "write_output")
        graph.add_edge("write_output", END)
        return graph

    async def _record_node(
        self,
        state: CreditState,
        *,
        node_name: str,
        input_keys: list[str],
        output_keys: list[str],
        t0: float,
        llm_called: bool = False,
        llm_tokens_input: int | None = None,
        llm_tokens_output: int | None = None,
        llm_cost_usd: float | None = None,
    ) -> CreditState:
        state["node_seq"] += 1
        ev = AgentNodeExecuted(
            session_id=state["session_id"],
            agent_type="credit-analysis",
            node_name=node_name,
            node_sequence=state["node_seq"],
            input_keys=input_keys,
            output_keys=output_keys,
            llm_called=llm_called,
            llm_tokens_input=llm_tokens_input,
            llm_tokens_output=llm_tokens_output,
            llm_cost_usd=llm_cost_usd,
            duration_ms=int((time.time() - t0) * 1000),
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [ev], expected_version=state["agent_version"]
        )
        return state

    async def _tool_call(self, state: CreditState, *, tool: str, inp: str, out: str, t0: float) -> CreditState:
        ev = AgentToolCalled(
            session_id=state["session_id"],
            agent_type="credit-analysis",
            tool_name=tool,
            tool_input_summary=inp,
            tool_output_summary=out,
            tool_duration_ms=int((time.time() - t0) * 1000),
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [ev], expected_version=state["agent_version"]
        )
        return state

    async def _node_validate_inputs(self, state: CreditState) -> CreditState:
        t0 = time.time()
        if await self._store.stream_version(f"loan-{state['application_id']}") < 0:
            raise DomainError("Application does not exist", code="APPLICATION_NOT_FOUND")
        state = await self._record_node(
            state, node_name="validate_inputs", input_keys=["application_id"], output_keys=["validated"], t0=t0
        )
        return state

    async def _node_load_external_data(self, state: CreditState) -> CreditState:
        t0 = time.time()
        tc0 = time.time()
        doc_events = await self._store.load_stream(f"docpkg-{state['application_id']}")
        state = await self._tool_call(
            state,
            tool="load_docpkg_extractions",
            inp=f"docpkg-{state['application_id']}",
            out=f"{len(doc_events)} events",
            t0=tc0,
        )
        extracted = [e for e in doc_events if e.event_type == "ExtractionCompleted"]
        if not extracted:
            raise DomainError("No extraction events available", code="NO_EXTRACTIONS")
        quality_events = [e for e in doc_events if e.event_type == "QualityAssessmentCompleted"]
        merged: dict[str, Any] = {}
        for ev in extracted:
            merged.update(ev.payload.get("facts", {}))
        if quality_events:
            latest_quality = quality_events[-1].payload
            merged["quality_critical_missing_fields"] = latest_quality.get("critical_missing_fields", [])
        state["input_data"] = merged
        state = await self._record_node(
            state, node_name="load_external_data", input_keys=["application_id"], output_keys=["input_data"], t0=t0
        )
        return state

    async def _node_analyze_credit_risk(self, state: CreditState) -> CreditState:
        t0 = time.time()
        facts = state["input_data"]
        rev = float(facts.get("total_revenue") or 0.0)
        net = float(facts.get("net_income") or 0.0)
        liabilities = float(facts.get("total_liabilities") or 0.0)
        assets = float(facts.get("total_assets") or 0.0)
        margin = (net / rev) if rev > 0 else 0.0
        leverage = (liabilities / assets) if assets > 0 else 1.0

        fallback = self._fallback_credit_result(facts)
        llm = await self._llm.complete_json(
            system_prompt=(
                "You are a commercial credit analysis assistant. "
                "Return strict JSON with fields: risk_tier, confidence_score, "
                "recommended_limit_usd, rationale, data_quality_caveats."
            ),
            user_prompt=self._credit_prompt(state["application_id"], facts),
            response_model=CreditRiskLLMOutput,
            fallback_factory=lambda: fallback,
        )
        constrained = self._apply_policy_constraints(
            llm.data,
            annual_revenue=rev,
            prior_default=bool(facts.get("prior_default", False)),
            active_high_compliance_flag=bool(facts.get("active_high_compliance_flag", False)),
        )
        if facts.get("quality_critical_missing_fields"):
            constrained.confidence_score = min(constrained.confidence_score, 0.75)
            constrained.data_quality_caveats = sorted(
                {
                    *constrained.data_quality_caveats,
                    *[str(x) for x in facts.get("quality_critical_missing_fields", [])],
                }
            )

        state["confidence_score"] = round(constrained.confidence_score, 2)
        state["risk_tier"] = constrained.risk_tier
        state["recommended_limit_usd"] = constrained.recommended_limit_usd
        state["basis"] = constrained.rationale
        state["data_quality_caveats"] = list(constrained.data_quality_caveats)
        state = await self._record_node(
            state,
            node_name="analyze_credit_risk",
            input_keys=["input_data"],
            output_keys=["confidence_score", "risk_tier", "recommended_limit_usd"],
            t0=t0,
            llm_called=True,
            llm_tokens_input=llm.usage.tokens_input,
            llm_tokens_output=llm.usage.tokens_output,
            llm_cost_usd=llm.usage.cost_usd,
        )
        return state

    async def _node_write_output(self, state: CreditState) -> CreditState:
        t0 = time.time()
        # Record output summary first, then append the domain output event via command handler.
        # The command writes CreditAnalysisCompleted into the same agent stream.
        out = AgentOutputWritten(
            session_id=state["session_id"],
            agent_type="credit-analysis",
            events_written=[],
            output_summary=f"risk={state['risk_tier']} confidence={state['confidence_score']}",
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [out], expected_version=state["agent_version"]
        )
        state = await self._record_node(
            state, node_name="write_output", input_keys=["risk_tier"], output_keys=["persisted"], t0=t0
        )
        pos = await handle_credit_analysis_completed(
            CreditAnalysisCompletedCommand(
                application_id=state["application_id"],
                agent_id=state["agent_id"],
                session_id=state["session_id"],
                model_version=state["model_version"],
                confidence_score=state["confidence_score"],
                risk_tier=state["risk_tier"],
                recommended_limit_usd=state["recommended_limit_usd"],
                duration_ms=1,
                input_data=dict(state["input_data"]),
            ),
            self._store,
        )
        _ = pos
        return state

    @staticmethod
    def _fallback_credit_result(facts: dict[str, Any]) -> CreditRiskLLMOutput:
        rev = float(facts.get("total_revenue") or 0.0)
        net = float(facts.get("net_income") or 0.0)
        liabilities = float(facts.get("total_liabilities") or 0.0)
        assets = float(facts.get("total_assets") or 0.0)
        margin = (net / rev) if rev > 0 else 0.0
        leverage = (liabilities / assets) if assets > 0 else 1.0
        confidence = 0.82
        risk = "MEDIUM"
        if margin < 0.03 or leverage > 0.8:
            risk = "HIGH"
            confidence = 0.65
        elif margin > 0.1 and leverage < 0.7:
            risk = "LOW"
            confidence = 0.88
        limit = max(1000.0, rev * 0.15)
        return CreditRiskLLMOutput(
            risk_tier=risk,
            confidence_score=round(confidence, 2),
            recommended_limit_usd=Decimal(str(round(limit, 2))),
            rationale=f"margin={margin:.3f}, leverage={leverage:.3f}",
            data_quality_caveats=[],
        )

    @staticmethod
    def _apply_policy_constraints(
        candidate: CreditRiskLLMOutput,
        *,
        annual_revenue: float,
        prior_default: bool,
        active_high_compliance_flag: bool,
    ) -> CreditRiskLLMOutput:
        limit = candidate.recommended_limit_usd
        if annual_revenue > 0:
            cap = Decimal(str(round(annual_revenue * 0.35, 2)))
            if limit > cap:
                limit = cap
        risk = candidate.risk_tier.upper()
        confidence = candidate.confidence_score
        if prior_default:
            risk = "HIGH"
        if active_high_compliance_flag:
            confidence = min(confidence, 0.50)
        return CreditRiskLLMOutput(
            risk_tier=risk,
            confidence_score=confidence,
            recommended_limit_usd=limit,
            rationale=candidate.rationale,
            data_quality_caveats=list(candidate.data_quality_caveats),
        )

    @staticmethod
    def _credit_prompt(application_id: str, facts: dict[str, Any]) -> str:
        return f"application_id={application_id}\nfinancial_facts={facts}"
