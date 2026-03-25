from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, TypedDict
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from src.commands.handlers import (
    FraudScreeningCompletedCommand,
    StartAgentSessionCommand,
    handle_fraud_screening_completed,
    handle_start_agent_session,
)
from src.agents.llm_runtime import LLMRuntime
from src.event_store import EventStore
from src.models.llm_contracts import FraudPatternLLMOutput
from src.models.events import (
    AgentInputValidated,
    AgentNodeExecuted,
    AgentOutputWritten,
    AgentSessionCompleted,
    AgentSessionFailed,
    AgentToolCalled,
    DomainError,
)
from src.registry.client import ApplicantRegistryClient


class FraudState(TypedDict, total=False):
    application_id: str
    company_id: str
    agent_id: str
    session_id: str
    model_version: str
    agent_stream: str
    agent_version: int
    node_seq: int
    facts: dict[str, Any]
    history: list[dict[str, Any]]
    fraud_score: float
    anomaly_flags: list[str]


@dataclass(frozen=True)
class FraudDetectionResult:
    application_id: str
    session_id: str
    fraud_score: float
    anomaly_flags: list[str]


class FraudDetectionAgent:
    def __init__(
        self,
        store: EventStore,
        *,
        registry: ApplicantRegistryClient | None = None,
        model_version: str = "fraud-v1",
    ) -> None:
        self._store = store
        self._registry = registry or ApplicantRegistryClient()
        self._model_version = model_version
        self._llm = LLMRuntime()
        self._graph = self._build_graph().compile()

    async def run(
        self,
        *,
        application_id: str,
        company_id: str,
        agent_id: str = "fraud-detection",
        session_id: str | None = None,
    ) -> FraudDetectionResult:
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
        stream = f"agent-{agent_id}-{sid}"
        v = await self._store.stream_version(stream)
        state: FraudState = {
            "application_id": application_id,
            "company_id": company_id,
            "agent_id": agent_id,
            "session_id": sid,
            "model_version": self._model_version,
            "agent_stream": stream,
            "agent_version": v,
            "node_seq": 0,
        }
        try:
            final = await self._graph.ainvoke(state)
            final["agent_version"] = await self._store.stream_version(stream)
            final["agent_version"] = await self._store.append(
                stream,
                [
                    AgentSessionCompleted(
                        session_id=sid,
                        agent_type="fraud-detection",
                        total_nodes_executed=final["node_seq"],
                        next_agent_triggered="compliance",
                    )
                ],
                expected_version=final["agent_version"],
            )
            return FraudDetectionResult(
                application_id=application_id,
                session_id=sid,
                fraud_score=final["fraud_score"],
                anomaly_flags=list(final["anomaly_flags"]),
            )
        except Exception as exc:
            cur = await self._store.stream_version(stream)
            await self._store.append(
                stream,
                [
                    AgentSessionFailed(
                        session_id=sid,
                        agent_type="fraud-detection",
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                        recoverable=True,
                    )
                ],
                expected_version=cur,
            )
            raise

    def _build_graph(self) -> StateGraph:
        g: StateGraph = StateGraph(FraudState)
        g.add_node("validate_inputs", self._node_validate_inputs)
        g.add_node("load_facts", self._node_load_facts)
        g.add_node("cross_reference_registry", self._node_cross_reference_registry)
        g.add_node("analyze_fraud_patterns", self._node_analyze_fraud_patterns)
        g.add_node("write_output", self._node_write_output)
        g.add_edge(START, "validate_inputs")
        g.add_edge("validate_inputs", "load_facts")
        g.add_edge("load_facts", "cross_reference_registry")
        g.add_edge("cross_reference_registry", "analyze_fraud_patterns")
        g.add_edge("analyze_fraud_patterns", "write_output")
        g.add_edge("write_output", END)
        return g

    async def _node(
        self,
        state: FraudState,
        node_name: str,
        t0: float,
        *,
        llm_called: bool = False,
        llm_tokens_input: int | None = None,
        llm_tokens_output: int | None = None,
        llm_cost_usd: float | None = None,
    ) -> FraudState:
        state["node_seq"] += 1
        ev = AgentNodeExecuted(
            session_id=state["session_id"],
            agent_type="fraud-detection",
            node_name=node_name,
            node_sequence=state["node_seq"],
            duration_ms=int((time.time() - t0) * 1000),
            input_keys=[],
            output_keys=[],
            llm_called=llm_called,
            llm_tokens_input=llm_tokens_input,
            llm_tokens_output=llm_tokens_output,
            llm_cost_usd=llm_cost_usd,
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [ev], expected_version=state["agent_version"]
        )
        return state

    async def _tool(self, state: FraudState, name: str, inp: str, out: str, t0: float) -> FraudState:
        ev = AgentToolCalled(
            session_id=state["session_id"],
            agent_type="fraud-detection",
            tool_name=name,
            tool_input_summary=inp,
            tool_output_summary=out,
            tool_duration_ms=int((time.time() - t0) * 1000),
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [ev], expected_version=state["agent_version"]
        )
        return state

    async def _node_validate_inputs(self, state: FraudState) -> FraudState:
        t0 = time.time()
        if not state["application_id"]:
            raise DomainError("application_id required")
        state["agent_version"] = await self._store.append(
            state["agent_stream"],
            [
                AgentInputValidated(
                    session_id=state["session_id"],
                    agent_type="fraud-detection",
                    inputs_validated=["application_id", "company_id"],
                    validation_duration_ms=int((time.time() - t0) * 1000),
                )
            ],
            expected_version=state["agent_version"],
        )
        return await self._node(state, "validate_inputs", t0)

    async def _node_load_facts(self, state: FraudState) -> FraudState:
        t0 = time.time()
        tc0 = time.time()
        doc_events = await self._store.load_stream(f"docpkg-{state['application_id']}")
        state = await self._tool(state, "load_docpkg_events", state["application_id"], str(len(doc_events)), tc0)
        extracted = [e for e in doc_events if e.event_type == "ExtractionCompleted"]
        if not extracted:
            raise DomainError("No extraction events found for fraud detection")
        facts: dict[str, Any] = {}
        for ev in extracted:
            facts.update(ev.payload.get("facts", {}))
        state["facts"] = facts
        return await self._node(state, "load_facts", t0)

    async def _node_cross_reference_registry(self, state: FraudState) -> FraudState:
        t0 = time.time()
        tc0 = time.time()
        hist = await self._registry.get_financial_history(state["company_id"])
        state = await self._tool(state, "query_applicant_registry", state["company_id"], f"{len(hist)} years", tc0)
        state["history"] = hist
        return await self._node(state, "cross_reference_registry", t0)

    async def _node_analyze_fraud_patterns(self, state: FraudState) -> FraudState:
        t0 = time.time()
        fallback = self._fallback_fraud_result(state["facts"], state["history"])
        llm = await self._llm.complete_json(
            system_prompt=(
                "You are a fraud pattern analyst. Return strict JSON with fields: "
                "anomalies[{anomaly_type,description,severity,evidence}], analyst_summary."
            ),
            user_prompt=self._fraud_prompt(state["application_id"], state["facts"], state["history"]),
            response_model=FraudPatternLLMOutput,
            fallback_factory=lambda: fallback,
        )
        severity_weights = {"LOW": 0.1, "MEDIUM": 0.25, "HIGH": 0.45}
        score = 0.05
        flags: list[str] = []
        for anomaly in llm.data.anomalies:
            flags.append(anomaly.anomaly_type)
            score += severity_weights.get(anomaly.severity.upper(), 0.1)
        state["fraud_score"] = round(min(1.0, score), 2)
        state["anomaly_flags"] = sorted(set(flags))
        return await self._node(
            state,
            "analyze_fraud_patterns",
            t0,
            llm_called=True,
            llm_tokens_input=llm.usage.tokens_input,
            llm_tokens_output=llm.usage.tokens_output,
            llm_cost_usd=llm.usage.cost_usd,
        )

    async def _node_write_output(self, state: FraudState) -> FraudState:
        t0 = time.time()
        v = await handle_fraud_screening_completed(
            FraudScreeningCompletedCommand(
                application_id=state["application_id"],
                agent_id=state["agent_id"],
                session_id=state["session_id"],
                fraud_score=state["fraud_score"],
                anomaly_flags=state["anomaly_flags"],
                screening_model_version=state["model_version"],
                input_data={"facts": state["facts"], "history": state["history"]},
            ),
            self._store,
        )
        state["agent_version"] = await self._store.stream_version(state["agent_stream"])
        state["agent_version"] = await self._store.append(
            state["agent_stream"],
            [
                AgentOutputWritten(
                    session_id=state["session_id"],
                    agent_type="fraud-detection",
                    events_written=[
                        {
                            "stream_id": f"loan-{state['application_id']}",
                            "event_type": "FraudScreeningCompleted",
                            "stream_position": v,
                        }
                    ],
                    output_summary=f"fraud_score={state['fraud_score']}",
                )
            ],
            expected_version=state["agent_version"],
        )
        return await self._node(state, "write_output", t0)

    @staticmethod
    def _fallback_fraud_result(facts: dict[str, Any], history: list[dict[str, Any]]) -> FraudPatternLLMOutput:
        anomalies: list[dict[str, str]] = []
        rev = float(facts.get("total_revenue") or 0.0)
        prev = float((history[-1].get("revenue") if history else 0.0) or 0.0)
        if prev > 0:
            delta = abs(rev - prev) / prev
            if delta > 0.8:
                anomalies.append(
                    {
                        "anomaly_type": "revenue_delta_gt_80pct",
                        "description": "Revenue changed >80% from prior year.",
                        "severity": "HIGH",
                        "evidence": f"current={rev}, prior={prev}",
                    }
                )
            elif delta > 0.4:
                anomalies.append(
                    {
                        "anomaly_type": "revenue_delta_gt_40pct",
                        "description": "Revenue changed >40% from prior year.",
                        "severity": "MEDIUM",
                        "evidence": f"current={rev}, prior={prev}",
                    }
                )
        if float(facts.get("total_liabilities") or 0) > float(facts.get("total_assets") or 0):
            anomalies.append(
                {
                    "anomaly_type": "liabilities_exceed_assets",
                    "description": "Liabilities exceed assets in submitted facts.",
                    "severity": "HIGH",
                    "evidence": "total_liabilities > total_assets",
                }
            )
        return FraudPatternLLMOutput.model_validate(
            {
                "anomalies": anomalies,
                "analyst_summary": "Fallback deterministic anomaly analysis",
            }
        )

    @staticmethod
    def _fraud_prompt(application_id: str, facts: dict[str, Any], history: list[dict[str, Any]]) -> str:
        return (
            f"application_id={application_id}\n"
            f"current_year_facts={facts}\n"
            f"historical_financials={history}"
        )
