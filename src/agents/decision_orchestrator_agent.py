from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TypedDict
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from src.commands.handlers import (
    GenerateDecisionCommand,
    StartAgentSessionCommand,
    handle_generate_decision,
    handle_start_agent_session,
)
from src.agents.llm_runtime import LLMRuntime
from src.event_store import EventStore
from src.models.llm_contracts import OrchestratorDecisionLLMOutput
from src.models.events import AgentNodeExecuted, AgentSessionCompleted, AgentSessionFailed, DomainError
from src.models.events import AgentInputValidated, AgentOutputWritten, AgentToolCalled


class OrchestratorState(TypedDict, total=False):
    application_id: str
    agent_id: str
    session_id: str
    stream: str
    version: int
    node_seq: int
    contributing: list[tuple[str, str]]
    recommendation: str
    confidence: float
    basis: str
    fraud_score: float
    compliance_blocked: bool


@dataclass(frozen=True)
class OrchestratorResult:
    application_id: str
    session_id: str
    recommendation: str
    confidence: float


class DecisionOrchestratorAgent:
    def __init__(self, store: EventStore) -> None:
        self._store = store
        self._llm = LLMRuntime()
        self._graph = self._build_graph().compile()

    async def run(
        self,
        *,
        application_id: str,
        contributing: list[tuple[str, str]],
        agent_id: str = "orchestrator",
        session_id: str | None = None,
    ) -> OrchestratorResult:
        sid = session_id or uuid4().hex[:12]
        await handle_start_agent_session(
            StartAgentSessionCommand(
                agent_id=agent_id,
                session_id=sid,
                context_source="fresh",
                event_replay_from_position=0,
                context_token_count=0,
                model_version="orchestrator-v1",
            ),
            self._store,
        )
        stream = f"agent-{agent_id}-{sid}"
        v = await self._store.stream_version(stream)
        state: OrchestratorState = {
            "application_id": application_id,
            "agent_id": agent_id,
            "session_id": sid,
            "stream": stream,
            "version": v,
            "node_seq": 0,
            "contributing": contributing,
            "recommendation": "APPROVE",
            "confidence": 0.68,
            "basis": "synthesized from contributing sessions",
            "fraud_score": 0.0,
            "compliance_blocked": False,
        }
        try:
            final = await self._graph.ainvoke(state)
            final["version"] = await self._store.stream_version(stream)
            final["version"] = await self._store.append(
                stream,
                [
                    AgentSessionCompleted(
                        session_id=sid,
                        agent_type="decision-orchestrator",
                        total_nodes_executed=final["node_seq"],
                        next_agent_triggered="human-review",
                    )
                ],
                expected_version=final["version"],
            )
            return OrchestratorResult(
                application_id=application_id,
                session_id=sid,
                recommendation=final["recommendation"],
                confidence=final["confidence"],
            )
        except Exception as exc:
            cur = await self._store.stream_version(stream)
            await self._store.append(
                stream,
                [AgentSessionFailed(session_id=sid, agent_type="decision-orchestrator", error_type=type(exc).__name__, error_message=str(exc))],
                expected_version=cur,
            )
            raise

    def _build_graph(self) -> StateGraph:
        g: StateGraph = StateGraph(OrchestratorState)
        g.add_node("validate_inputs", self._node_validate_inputs)
        g.add_node("load_external_data", self._node_load_external_data)
        g.add_node("synthesize_decision", self._node_synthesize_decision)
        g.add_node("write_output", self._node_write_output)
        g.add_edge(START, "validate_inputs")
        g.add_edge("validate_inputs", "load_external_data")
        g.add_edge("load_external_data", "synthesize_decision")
        g.add_edge("synthesize_decision", "write_output")
        g.add_edge("write_output", END)
        return g

    async def _node_event(
        self,
        state: OrchestratorState,
        name: str,
        t0: float,
        *,
        llm_called: bool = False,
        llm_tokens_input: int | None = None,
        llm_tokens_output: int | None = None,
        llm_cost_usd: float | None = None,
    ) -> OrchestratorState:
        state["node_seq"] += 1
        ev = AgentNodeExecuted(
            session_id=state["session_id"],
            agent_type="decision-orchestrator",
            node_name=name,
            node_sequence=state["node_seq"],
            input_keys=[],
            output_keys=[],
            duration_ms=int((time.time() - t0) * 1000),
            llm_called=llm_called,
            llm_tokens_input=llm_tokens_input,
            llm_tokens_output=llm_tokens_output,
            llm_cost_usd=llm_cost_usd,
        )
        state["version"] = await self._store.append(state["stream"], [ev], expected_version=state["version"])
        return state

    async def _node_validate_inputs(self, state: OrchestratorState) -> OrchestratorState:
        t0 = time.time()
        if not state["contributing"]:
            raise DomainError("contributing sessions required")
        state["version"] = await self._store.append(
            state["stream"],
            [
                AgentInputValidated(
                    session_id=state["session_id"],
                    agent_type="decision-orchestrator",
                    inputs_validated=["application_id", "contributing"],
                    validation_duration_ms=int((time.time() - t0) * 1000),
                )
            ],
            expected_version=state["version"],
        )
        return await self._node_event(state, "validate_inputs", t0)

    async def _node_load_external_data(self, state: OrchestratorState) -> OrchestratorState:
        t0 = time.time()
        tc0 = time.time()
        loan_events = await self._store.load_stream(f"loan-{state['application_id']}")
        state["version"] = await self._store.append(
            state["stream"],
            [
                AgentToolCalled(
                    session_id=state["session_id"],
                    agent_type="decision-orchestrator",
                    tool_name="load_loan_events",
                    tool_input_summary=state["application_id"],
                    tool_output_summary=f"{len(loan_events)} events",
                    tool_duration_ms=int((time.time() - tc0) * 1000),
                )
            ],
            expected_version=state["version"],
        )
        fraud = [e for e in loan_events if e.event_type == "FraudScreeningCompleted"]
        state["fraud_score"] = float((fraud[-1].payload.get("fraud_score") if fraud else 0.0) or 0.0)
        compliance_events = await self._store.load_stream(f"compliance-{state['application_id']}")
        state["compliance_blocked"] = any(e.event_type == "ComplianceRuleFailed" for e in compliance_events)
        return await self._node_event(state, "load_external_data", t0)

    async def _node_synthesize_decision(self, state: OrchestratorState) -> OrchestratorState:
        t0 = time.time()
        fallback = OrchestratorDecisionLLMOutput(
            recommendation=state["recommendation"],
            confidence_score=state["confidence"],
            executive_summary=state["basis"],
            key_risks=[],
        )
        llm = await self._llm.complete_json(
            system_prompt=(
                "You are a loan decision orchestrator assistant. Return strict JSON with fields: "
                "recommendation, confidence_score, executive_summary, key_risks."
            ),
            user_prompt=self._orchestrator_prompt(state),
            response_model=OrchestratorDecisionLLMOutput,
            fallback_factory=lambda: fallback,
        )

        recommendation = llm.data.recommendation.upper()
        confidence = float(llm.data.confidence_score)
        if state["compliance_blocked"]:
            recommendation = "DECLINE"
            confidence = min(confidence, 0.55)
        elif state["fraud_score"] > 0.60:
            recommendation = "REFER"
            confidence = min(confidence, 0.59)
        elif confidence < 0.60:
            recommendation = "REFER"

        state["recommendation"] = recommendation
        state["confidence"] = round(confidence, 2)
        risks = ", ".join(llm.data.key_risks[:4]) if llm.data.key_risks else "none"
        state["basis"] = f"{llm.data.executive_summary} | key_risks={risks}"
        return await self._node_event(
            state,
            "synthesize_decision",
            t0,
            llm_called=True,
            llm_tokens_input=llm.usage.tokens_input,
            llm_tokens_output=llm.usage.tokens_output,
            llm_cost_usd=llm.usage.cost_usd,
        )

    async def _node_write_output(self, state: OrchestratorState) -> OrchestratorState:
        t0 = time.time()
        pos = await handle_generate_decision(
            GenerateDecisionCommand(
                application_id=state["application_id"],
                orchestrator_agent_id=state["agent_id"],
                recommendation=state["recommendation"],
                confidence_score=state["confidence"],
                contributing=state["contributing"],
                decision_basis_summary=state["basis"],
                model_versions={"orchestrator": "orchestrator-v1"},
            ),
            self._store,
        )
        state["version"] = await self._store.stream_version(state["stream"])
        state["version"] = await self._store.append(
            state["stream"],
            [
                AgentOutputWritten(
                    session_id=state["session_id"],
                    agent_type="decision-orchestrator",
                    events_written=[
                        {
                            "stream_id": f"loan-{state['application_id']}",
                            "event_type": "DecisionGenerated",
                            "stream_position": pos,
                        }
                    ],
                    output_summary=f"recommendation={state['recommendation']} confidence={state['confidence']}",
                )
            ],
            expected_version=state["version"],
        )
        return await self._node_event(state, "write_output", t0)

    @staticmethod
    def _orchestrator_prompt(state: OrchestratorState) -> str:
        return (
            f"application_id={state['application_id']}\n"
            f"fraud_score={state['fraud_score']}\n"
            f"compliance_blocked={state['compliance_blocked']}\n"
            f"contributing_sessions={state['contributing']}"
        )
