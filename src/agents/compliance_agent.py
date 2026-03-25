from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TypedDict
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from src.commands.handlers import (
    ComplianceCheckCommand,
    ComplianceRuleResultCommand,
    StartAgentSessionCommand,
    handle_compliance_check_requested,
    handle_compliance_rule_result,
    handle_start_agent_session,
)
from src.agents.llm_runtime import LLMRuntime
from src.event_store import EventStore
from src.models.llm_contracts import ComplianceNarrativeLLMOutput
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


class ComplianceState(TypedDict, total=False):
    application_id: str
    company_id: str
    agent_id: str
    session_id: str
    stream: str
    version: int
    node_seq: int
    checks: list[str]
    profile_jurisdiction: str
    rules_evaluated: int
    hard_block: bool
    decline_reasons: list[str]


@dataclass(frozen=True)
class ComplianceResult:
    application_id: str
    session_id: str
    hard_block: bool
    decline_reasons: list[str]


class ComplianceAgent:
    def __init__(self, store: EventStore, *, registry: ApplicantRegistryClient | None = None) -> None:
        self._store = store
        self._registry = registry or ApplicantRegistryClient()
        self._llm = LLMRuntime()
        self._graph = self._build_graph().compile()

    async def run(
        self, *, application_id: str, company_id: str, agent_id: str = "compliance", session_id: str | None = None
    ) -> ComplianceResult:
        sid = session_id or uuid4().hex[:12]
        await handle_start_agent_session(
            StartAgentSessionCommand(
                agent_id=agent_id,
                session_id=sid,
                context_source="fresh",
                event_replay_from_position=0,
                context_token_count=0,
                model_version="compliance-v1",
            ),
            self._store,
        )
        s = f"agent-{agent_id}-{sid}"
        v = await self._store.stream_version(s)
        state: ComplianceState = {
            "application_id": application_id,
            "company_id": company_id,
            "agent_id": agent_id,
            "session_id": sid,
            "stream": s,
            "version": v,
            "node_seq": 0,
            "checks": ["REG-001", "REG-002", "REG-003"],
            "rules_evaluated": 0,
            "hard_block": False,
            "decline_reasons": [],
        }
        try:
            final = await self._graph.ainvoke(state)
            final["version"] = await self._store.stream_version(s)
            final["version"] = await self._store.append(
                s,
                [
                    AgentSessionCompleted(
                        session_id=sid,
                        agent_type="compliance",
                        total_nodes_executed=final["node_seq"],
                        next_agent_triggered="decision-orchestrator",
                    )
                ],
                expected_version=final["version"],
            )
            return ComplianceResult(
                application_id=application_id,
                session_id=sid,
                hard_block=bool(final["hard_block"]),
                decline_reasons=list(final["decline_reasons"]),
            )
        except Exception as exc:
            cur = await self._store.stream_version(s)
            await self._store.append(
                s,
                [AgentSessionFailed(session_id=sid, agent_type="compliance", error_type=type(exc).__name__, error_message=str(exc))],
                expected_version=cur,
            )
            raise

    def _build_graph(self) -> StateGraph:
        g: StateGraph = StateGraph(ComplianceState)
        g.add_node("validate_inputs", self._node_validate_inputs)
        g.add_node("load_external_data", self._node_load_external_data)
        g.add_node("evaluate_reg_001", self._node_evaluate_reg_001)
        g.add_node("evaluate_reg_002", self._node_evaluate_reg_002)
        g.add_node("evaluate_reg_003", self._node_evaluate_reg_003)
        g.add_node("write_output", self._node_write_output)
        g.add_edge(START, "validate_inputs")
        g.add_edge("validate_inputs", "load_external_data")
        g.add_edge("load_external_data", "evaluate_reg_001")
        g.add_conditional_edges(
            "evaluate_reg_001",
            lambda s: "write_output" if s.get("hard_block") else "evaluate_reg_002",
            {"evaluate_reg_002": "evaluate_reg_002", "write_output": "write_output"},
        )
        g.add_conditional_edges(
            "evaluate_reg_002",
            lambda s: "write_output" if s.get("hard_block") else "evaluate_reg_003",
            {"evaluate_reg_003": "evaluate_reg_003", "write_output": "write_output"},
        )
        g.add_edge("evaluate_reg_003", "write_output")
        g.add_edge("write_output", END)
        return g

    async def _node_event(
        self,
        state: ComplianceState,
        name: str,
        t0: float,
        *,
        llm_called: bool = False,
        llm_tokens_input: int | None = None,
        llm_tokens_output: int | None = None,
        llm_cost_usd: float | None = None,
    ) -> ComplianceState:
        state["node_seq"] += 1
        ev = AgentNodeExecuted(
            session_id=state["session_id"],
            agent_type="compliance",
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

    async def _tool(self, state: ComplianceState, name: str, inp: str, out: str, t0: float) -> ComplianceState:
        ev = AgentToolCalled(
            session_id=state["session_id"],
            agent_type="compliance",
            tool_name=name,
            tool_input_summary=inp,
            tool_output_summary=out,
            tool_duration_ms=int((time.time() - t0) * 1000),
        )
        state["version"] = await self._store.append(state["stream"], [ev], expected_version=state["version"])
        return state

    async def _node_validate_inputs(self, state: ComplianceState) -> ComplianceState:
        t0 = time.time()
        if not state["application_id"]:
            raise DomainError("application_id required")
        if not state["company_id"]:
            raise DomainError("company_id required")
        state["version"] = await self._store.append(
            state["stream"],
            [
                AgentInputValidated(
                    session_id=state["session_id"],
                    agent_type="compliance",
                    inputs_validated=["application_id", "company_id"],
                    validation_duration_ms=int((time.time() - t0) * 1000),
                )
            ],
            expected_version=state["version"],
        )
        return await self._node_event(state, "validate_inputs", t0)

    async def _node_load_external_data(self, state: ComplianceState) -> ComplianceState:
        t0 = time.time()
        tc0 = time.time()
        profile = await self._registry.get_company_profile(state["company_id"])
        state = await self._tool(
            state,
            "query_registry_company_profile",
            state["company_id"],
            f"jurisdiction={profile.jurisdiction}",
            tc0,
        )
        state["profile_jurisdiction"] = profile.jurisdiction
        await handle_compliance_check_requested(
            ComplianceCheckCommand(
                application_id=state["application_id"],
                regulation_set_version="REG-2026-Q1",
                checks_required=state["checks"],
            ),
            self._store,
        )
        return await self._node_event(state, "load_external_data", t0)

    async def _append_rule(self, state: ComplianceState, rid: str, passed: bool, reason: str | None = None) -> None:
        await handle_compliance_rule_result(
            ComplianceRuleResultCommand(
                application_id=state["application_id"],
                rule_id=rid,
                rule_version="v1",
                passed=passed,
                evidence_hash=f"evidence-{rid}",
                failure_reason=reason,
                remediation_required=not passed,
            ),
            self._store,
        )
        state["rules_evaluated"] += 1
        if not passed and reason:
            state["decline_reasons"].append(reason)

    async def _node_evaluate_reg_001(self, state: ComplianceState) -> ComplianceState:
        t0 = time.time()
        await self._append_rule(state, "REG-001", True)
        return await self._node_event(state, "evaluate_reg_001", t0)

    async def _node_evaluate_reg_002(self, state: ComplianceState) -> ComplianceState:
        t0 = time.time()
        await self._append_rule(state, "REG-002", True)
        return await self._node_event(state, "evaluate_reg_002", t0)

    async def _node_evaluate_reg_003(self, state: ComplianceState) -> ComplianceState:
        t0 = time.time()
        passed = state["profile_jurisdiction"] != "MT"
        reason = None if passed else "REG-003 jurisdiction hard block"
        state["hard_block"] = not passed
        await self._append_rule(state, "REG-003", passed, reason)
        return await self._node_event(state, "evaluate_reg_003", t0)

    async def _node_write_output(self, state: ComplianceState) -> ComplianceState:
        t0 = time.time()
        fallback_summary = ComplianceNarrativeLLMOutput(
            evidence_summary=(
                f"rules_evaluated={state['rules_evaluated']} "
                f"hard_block={state['hard_block']}"
            ),
            regulator_notes=list(state["decline_reasons"]),
        )
        llm = await self._llm.complete_json(
            system_prompt=(
                "Generate a concise compliance evidence narrative. "
                "Return strict JSON with fields: evidence_summary, regulator_notes."
            ),
            user_prompt=(
                f"application_id={state['application_id']}\n"
                f"rules_evaluated={state['rules_evaluated']}\n"
                f"hard_block={state['hard_block']}\n"
                f"decline_reasons={state['decline_reasons']}"
            ),
            response_model=ComplianceNarrativeLLMOutput,
            fallback_factory=lambda: fallback_summary,
        )
        state["version"] = await self._store.append(
            state["stream"],
            [
                AgentOutputWritten(
                    session_id=state["session_id"],
                    agent_type="compliance",
                    events_written=[
                        {
                            "stream_id": f"compliance-{state['application_id']}",
                            "event_type": "ComplianceRuleFailed" if state["hard_block"] else "ComplianceRulePassed",
                        }
                    ],
                    output_summary=llm.data.evidence_summary,
                )
            ],
            expected_version=state["version"],
        )
        return await self._node_event(
            state,
            "write_output",
            t0,
            llm_called=True,
            llm_tokens_input=llm.usage.tokens_input,
            llm_tokens_output=llm.usage.tokens_output,
            llm_cost_usd=llm.usage.cost_usd,
        )
