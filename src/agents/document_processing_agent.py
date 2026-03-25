from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import time
from typing import Any, TypedDict
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from src.commands.handlers import (
    RequestCreditAnalysisCommand,
    handle_request_credit_analysis,
)
from src.agents.llm_runtime import LLMRuntime
from src.event_store import EventStore
from src.documents import extract_financial_facts
from src.models.llm_contracts import DocumentQualityLLMOutput
from src.models.events import (
    AgentInputValidated,
    AgentNodeExecuted,
    AgentOutputWritten,
    AgentSessionCompleted,
    AgentSessionFailed,
    AgentSessionStarted,
    AgentToolCalled,
    DocumentFormatValidated,
    DomainError,
    ExtractionCompleted,
    ExtractionStarted,
    PackageReadyForAnalysis,
    QualityAssessmentCompleted,
)


@dataclass(frozen=True)
class DocumentDescriptor:
    document_type: str
    document_path: str


class DocProcessState(TypedDict, total=False):
    application_id: str
    assigned_agent_id: str
    documents: list[DocumentDescriptor]
    session_id: str
    agent_stream: str
    agent_version: int
    doc_stream: str
    doc_version: int
    extractions: list[ExtractionCompleted]
    quality: QualityAssessmentCompleted
    node_seq: int
    last_node: str
    result: dict[str, Any]


class DocumentProcessingAgent:
    """
    Week 5 document processing flow:
    validate inputs -> validate document formats -> extract docs ->
    assess quality -> package ready -> request credit analysis.
    """

    def __init__(self, store: EventStore, *, extractor_name: str = "week3-refinery-bridge") -> None:
        self._store = store
        self._extractor_name = extractor_name
        self._llm = LLMRuntime()
        self._graph = self._build_graph().compile()

    async def process_application(
        self,
        *,
        application_id: str,
        documents: list[DocumentDescriptor],
        assigned_agent_id: str = "credit-analysis-agent",
        session_id: str | None = None,
    ) -> dict[str, Any]:
        sid = session_id or uuid4().hex[:12]
        agent_stream = f"agent-document-processing-{sid}"
        av = await self._store.stream_version(agent_stream)
        if av < 0:
            av = -1
        started = AgentSessionStarted(
            session_id=sid,
            agent_type="document-processing",
            model_version="n/a",
            context_source="fresh",
            context_token_count=0,
        )
        av = await self._store.append(agent_stream, [started], expected_version=av)
        init: DocProcessState = {
            "application_id": application_id,
            "assigned_agent_id": assigned_agent_id,
            "documents": documents,
            "session_id": sid,
            "agent_stream": agent_stream,
            "agent_version": av,
            "doc_stream": f"docpkg-{application_id}",
            "doc_version": await self._store.stream_version(f"docpkg-{application_id}"),
            "extractions": [],
            "node_seq": 0,
            "last_node": "",
        }
        if init["doc_version"] < 0:
            init["doc_version"] = -1
        try:
            final = await self._graph.ainvoke(init)
            completed = AgentSessionCompleted(
                session_id=sid,
                agent_type="document-processing",
                total_nodes_executed=final["node_seq"],
                next_agent_triggered="credit-analysis-agent",
            )
            final["agent_version"] = await self._store.append(
                final["agent_stream"], [completed], expected_version=final["agent_version"]
            )
            return final["result"]
        except Exception as exc:
            failed = AgentSessionFailed(
                session_id=sid,
                agent_type="document-processing",
                error_type=type(exc).__name__,
                error_message=str(exc),
                last_successful_node=init.get("last_node"),
                recoverable=True,
            )
            await self._store.append(agent_stream, [failed], expected_version=av)
            raise

    def _build_graph(self) -> StateGraph:
        graph: StateGraph = StateGraph(DocProcessState)
        graph.add_node("validate_inputs", self._node_validate_inputs)
        graph.add_node("validate_document_formats", self._node_validate_document_formats)
        graph.add_node("extract_documents", self._node_extract_documents)
        graph.add_node("assess_quality", self._node_assess_quality)
        graph.add_node("write_output", self._node_write_output)
        graph.add_edge(START, "validate_inputs")
        graph.add_edge("validate_inputs", "validate_document_formats")
        graph.add_edge("validate_document_formats", "extract_documents")
        graph.add_edge("extract_documents", "assess_quality")
        graph.add_edge("assess_quality", "write_output")
        graph.add_edge("write_output", END)
        return graph

    async def _record_node_execution(
        self,
        state: DocProcessState,
        *,
        node_name: str,
        input_keys: list[str],
        output_keys: list[str],
        t0: float,
        llm_called: bool = False,
        llm_tokens_input: int | None = None,
        llm_tokens_output: int | None = None,
        llm_cost_usd: float | None = None,
    ) -> DocProcessState:
        state["node_seq"] += 1
        state["last_node"] = node_name
        ev = AgentNodeExecuted(
            session_id=state["session_id"],
            agent_type="document-processing",
            node_name=node_name,
            node_sequence=state["node_seq"],
            input_keys=input_keys,
            output_keys=output_keys,
            duration_ms=int((time.time() - t0) * 1000),
            llm_called=llm_called,
            llm_tokens_input=llm_tokens_input,
            llm_tokens_output=llm_tokens_output,
            llm_cost_usd=llm_cost_usd,
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [ev], expected_version=state["agent_version"]
        )
        return state

    async def _record_tool_call(
        self, state: DocProcessState, *, tool: str, inp: str, out: str, t0: float
    ) -> DocProcessState:
        ev = AgentToolCalled(
            session_id=state["session_id"],
            agent_type="document-processing",
            tool_name=tool,
            tool_input_summary=inp,
            tool_output_summary=out,
            tool_duration_ms=int((time.time() - t0) * 1000),
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [ev], expected_version=state["agent_version"]
        )
        return state

    async def _node_validate_inputs(self, state: DocProcessState) -> DocProcessState:
        t0 = time.time()
        loan_stream = f"loan-{state['application_id']}"
        if await self._store.stream_version(loan_stream) < 0:
            raise DomainError("Application does not exist", code="APPLICATION_NOT_FOUND")
        if not state["documents"]:
            raise DomainError("No documents provided", code="DOCUMENTS_MISSING")
        validated = AgentInputValidated(
            session_id=state["session_id"],
            agent_type="document-processing",
            inputs_validated=["loan_stream_exists", "documents_non_empty"],
            validation_duration_ms=int((time.time() - t0) * 1000),
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [validated], expected_version=state["agent_version"]
        )
        return await self._record_node_execution(
            state, node_name="validate_inputs", input_keys=["application_id", "documents"], output_keys=["validated"], t0=t0
        )

    async def _node_validate_document_formats(self, state: DocProcessState) -> DocProcessState:
        t0 = time.time()
        for doc in state["documents"]:
            path = Path(doc.document_path)
            fmt = self._validate_document_format(state["application_id"], doc.document_type, path)
            state["doc_version"] = await self._store.append(
                state["doc_stream"], [fmt], expected_version=state["doc_version"]
            )
            if not fmt.format_valid:
                raise DomainError("Unsupported document format", code="UNSUPPORTED_DOCUMENT_FORMAT")
        return await self._record_node_execution(
            state, node_name="validate_document_formats", input_keys=["documents"], output_keys=["doc_version"], t0=t0
        )

    async def _node_extract_documents(self, state: DocProcessState) -> DocProcessState:
        t0 = time.time()
        for doc in state["documents"]:
            path = Path(doc.document_path)
            started = ExtractionStarted(
                application_id=state["application_id"],
                document_type=doc.document_type,
                document_path=str(path),
                extractor=self._extractor_name,
            )
            state["doc_version"] = await self._store.append(
                state["doc_stream"], [started], expected_version=state["doc_version"]
            )
            tc0 = time.time()
            facts = self._extract_facts(doc.document_type, path)
            state = await self._record_tool_call(
                state,
                tool="extract_financial_facts",
                inp=str(path),
                out=f"facts:{sum(1 for v in facts.values() if v is not None)}",
                t0=tc0,
            )
            extracted = ExtractionCompleted(
                application_id=state["application_id"],
                document_type=doc.document_type,
                document_path=str(path),
                facts=facts,
                field_confidence={},
                extraction_notes=[],
            )
            self._apply_missing_field_policy(extracted)
            state["doc_version"] = await self._store.append(
                state["doc_stream"], [extracted], expected_version=state["doc_version"]
            )
            state["extractions"].append(extracted)
        return await self._record_node_execution(
            state, node_name="extract_documents", input_keys=["documents"], output_keys=["extractions"], t0=t0
        )

    async def _node_assess_quality(self, state: DocProcessState) -> DocProcessState:
        t0 = time.time()
        fallback_quality = self._assess_quality(state["application_id"], state["extractions"])
        llm = await self._llm.complete_json(
            system_prompt=(
                "You are a financial document quality analyst. "
                "Return JSON only with fields: overall_confidence, is_coherent, anomalies, "
                "critical_missing_fields, reextraction_recommended, auditor_notes. "
                "Do not make credit/lending decisions."
            ),
            user_prompt=self._quality_prompt(state["application_id"], state["extractions"]),
            response_model=DocumentQualityLLMOutput,
            fallback_factory=lambda: DocumentQualityLLMOutput(
                overall_confidence=fallback_quality.overall_confidence,
                is_coherent=fallback_quality.is_coherent,
                anomalies=fallback_quality.anomalies,
                critical_missing_fields=fallback_quality.critical_missing_fields,
                reextraction_recommended=fallback_quality.reextraction_recommended,
                auditor_notes=fallback_quality.auditor_notes,
            ),
        )
        quality = QualityAssessmentCompleted(
            application_id=state["application_id"],
            overall_confidence=llm.data.overall_confidence,
            is_coherent=llm.data.is_coherent,
            anomalies=list(llm.data.anomalies),
            critical_missing_fields=list(llm.data.critical_missing_fields),
            reextraction_recommended=llm.data.reextraction_recommended,
            auditor_notes=llm.data.auditor_notes,
        )
        state["quality"] = quality
        state["doc_version"] = await self._store.append(
            state["doc_stream"], [quality], expected_version=state["doc_version"]
        )
        ready = PackageReadyForAnalysis(
            application_id=state["application_id"],
            quality_gate_passed=quality.is_coherent,
            ready_at=datetime.now(timezone.utc),
        )
        state["doc_version"] = await self._store.append(
            state["doc_stream"], [ready], expected_version=state["doc_version"]
        )
        return await self._record_node_execution(
            state,
            node_name="assess_quality",
            input_keys=["extractions"],
            output_keys=["quality"],
            t0=t0,
            llm_called=True,
            llm_tokens_input=llm.usage.tokens_input,
            llm_tokens_output=llm.usage.tokens_output,
            llm_cost_usd=llm.usage.cost_usd,
        )

    async def _node_write_output(self, state: DocProcessState) -> DocProcessState:
        t0 = time.time()
        wrote: list[dict[str, Any]] = []
        if not await self._has_credit_analysis_request(state["application_id"]):
            v = await handle_request_credit_analysis(
                RequestCreditAnalysisCommand(
                    application_id=state["application_id"],
                    assigned_agent_id=state["assigned_agent_id"],
                    priority="NORMAL",
                ),
                self._store,
            )
            wrote.append(
                {"stream_id": f"loan-{state['application_id']}", "event_type": "CreditAnalysisRequested", "stream_position": v}
            )
        out = AgentOutputWritten(
            session_id=state["session_id"],
            agent_type="document-processing",
            events_written=wrote,
            output_summary="Document package processed and credit analysis requested",
        )
        state["agent_version"] = await self._store.append(
            state["agent_stream"], [out], expected_version=state["agent_version"]
        )
        state = await self._record_node_execution(
            state, node_name="write_output", input_keys=["quality"], output_keys=["result"], t0=t0
        )
        state["result"] = {
            "application_id": state["application_id"],
            "doc_stream_version": state["doc_version"],
            "quality_gate_passed": state["quality"].is_coherent,
            "critical_missing_fields": state["quality"].critical_missing_fields,
            "session_id": state["session_id"],
        }
        return state

    def _validate_document_format(
        self, application_id: str, document_type: str, path: Path
    ) -> DocumentFormatValidated:
        if not path.exists():
            raise DomainError(
                "Document file does not exist",
                code="DOCUMENT_NOT_FOUND",
                details={"path": str(path), "document_type": document_type},
            )
        ext = path.suffix.lower()
        valid = ext in {".pdf", ".xlsx", ".csv"}
        notes: list[str] = []
        if not valid:
            notes.append(f"Unsupported extension: {ext}")
        mime = {
            ".pdf": "application/pdf",
            ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            ".csv": "text/csv",
        }.get(ext, "application/octet-stream")
        return DocumentFormatValidated(
            application_id=application_id,
            document_type=document_type,
            document_path=str(path),
            mime_type=mime,
            format_valid=valid,
            validation_notes=notes,
        )

    def _extract_facts(self, document_type: str, path: Path) -> dict[str, Any]:
        facts = extract_financial_facts(path)
        facts["document_type"] = document_type
        facts["source_file"] = str(path)
        return facts

    @staticmethod
    def _apply_missing_field_policy(extracted: ExtractionCompleted) -> None:
        base_confidence = {
            "csv": 0.92,
            "xlsx": 0.88,
            "pdf": 0.78,
        }.get(str(extracted.facts.get("source_format", "")).lower(), 0.85)
        critical = ("total_revenue", "net_income", "total_assets", "total_liabilities")
        for key in critical:
            if extracted.facts.get(key) is None:
                extracted.field_confidence[key] = 0.0
                if key not in extracted.extraction_notes:
                    extracted.extraction_notes.append(key)
            else:
                extracted.field_confidence.setdefault(key, base_confidence)

    async def _has_credit_analysis_request(self, application_id: str) -> bool:
        loan_stream = f"loan-{application_id}"
        events = await self._store.load_stream(loan_stream)
        return any(e.event_type == "CreditAnalysisRequested" for e in events)

    @staticmethod
    def _assess_quality(
        application_id: str, extractions: list[ExtractionCompleted]
    ) -> QualityAssessmentCompleted:
        merged: dict[str, Any] = {}
        critical_missing: set[str] = set()
        for ev in extractions:
            merged.update(ev.facts)
            critical_missing.update(ev.extraction_notes)

        anomalies: list[str] = []
        rev = merged.get("total_revenue")
        cogs = merged.get("cogs")
        gp = merged.get("gross_profit")
        if all(x is not None for x in (rev, cogs, gp)):
            expected = float(rev) - float(cogs)
            if abs(float(gp) - expected) > 1.0:
                anomalies.append("gross_profit_not_equal_revenue_minus_cogs")
        assets = merged.get("total_assets")
        liab = merged.get("total_liabilities")
        if assets is not None and liab is not None and float(liab) > float(assets):
            anomalies.append("liabilities_exceed_assets")

        is_coherent = len(critical_missing) == 0 and len(anomalies) == 0
        overall = 0.95 if is_coherent else 0.6
        return QualityAssessmentCompleted(
            application_id=application_id,
            overall_confidence=overall,
            is_coherent=is_coherent,
            anomalies=sorted(anomalies),
            critical_missing_fields=sorted(critical_missing),
            reextraction_recommended=not is_coherent,
            auditor_notes=(
                "Quality checks passed"
                if is_coherent
                else "Missing critical fields or coherence anomalies detected"
            ),
        )

    @staticmethod
    def _quality_prompt(application_id: str, extractions: list[ExtractionCompleted]) -> str:
        rows: list[str] = [f"application_id={application_id}"]
        for ev in extractions:
            rows.append(f"document_type={ev.document_type}")
            rows.append(f"facts={ev.facts}")
            rows.append(f"field_confidence={ev.field_confidence}")
            rows.append(f"extraction_notes={ev.extraction_notes}")
        return "\n".join(rows)
