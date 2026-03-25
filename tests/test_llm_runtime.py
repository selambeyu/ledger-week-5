from __future__ import annotations

import pytest

from src.agents.llm_runtime import LLMRuntime
from src.models.llm_contracts import DocumentQualityLLMOutput


@pytest.mark.asyncio
async def test_llm_runtime_falls_back_when_real_call_fails() -> None:
    runtime = LLMRuntime()
    runtime._enable_real = True

    async def fail_call(*, system_prompt: str, user_prompt: str):
        raise RuntimeError("simulated llm failure")

    runtime._call_anthropic = fail_call  # type: ignore[method-assign]
    result = await runtime.complete_json(
        system_prompt="Return JSON",
        user_prompt="{}",
        response_model=DocumentQualityLLMOutput,
        fallback_factory=lambda: DocumentQualityLLMOutput(
            overall_confidence=0.5,
            is_coherent=False,
            anomalies=["fallback"],
            critical_missing_fields=["total_revenue"],
            reextraction_recommended=True,
            auditor_notes="fallback invoked",
        ),
    )
    assert result.data.is_coherent is False
    assert result.data.anomalies == ["fallback"]
    assert result.usage.tokens_input == 0
    assert result.usage.tokens_output == 0


def test_parse_json_payload_rejects_non_json() -> None:
    with pytest.raises(ValueError, match="JSON object"):
        LLMRuntime._parse_json_payload("not-json")


def test_parse_json_payload_accepts_fenced_json() -> None:
    payload = LLMRuntime._parse_json_payload("```json\n{\"a\": 1}\n```")
    assert payload == {"a": 1}
