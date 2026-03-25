from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, TypeVar
from urllib import error, request

from pydantic import BaseModel

TModel = TypeVar("TModel", bound=BaseModel)


@dataclass(frozen=True)
class LLMUsage:
    used_real_llm: bool
    tokens_input: int
    tokens_output: int
    cost_usd: float


@dataclass(frozen=True)
class LLMResult:
    data: BaseModel
    usage: LLMUsage


class LLMRuntime:
    """
    Small runtime that can call Anthropic/OpenRouter/Ollama when explicitly enabled.
    Defaults to deterministic fallback for local/test stability.
    """

    def __init__(self, *, model: str | None = None) -> None:
        self._provider = os.getenv("LEDGER_LLM_PROVIDER", "anthropic").strip().lower()
        self._model = model or os.getenv("LEDGER_LLM_MODEL", os.getenv("ANTHROPIC_MODEL", "claude-3-5-haiku-latest"))
        self._enable_real = os.getenv("LEDGER_ENABLE_REAL_LLM", "0").lower() in {"1", "true", "yes"}

    async def complete_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        response_model: type[TModel],
        fallback_factory: Callable[[], TModel],
        max_attempts: int = 2,
    ) -> LLMResult:
        if not self._enable_real:
            return LLMResult(
                data=fallback_factory(),
                usage=LLMUsage(used_real_llm=False, tokens_input=0, tokens_output=0, cost_usd=0.0),
            )

        payload = None
        usage = LLMUsage(used_real_llm=False, tokens_input=0, tokens_output=0, cost_usd=0.0)
        for _ in range(max_attempts):
            try:
                payload, usage = await self._call_provider(system_prompt=system_prompt, user_prompt=user_prompt)
                parsed = response_model.model_validate(payload)
                return LLMResult(data=parsed, usage=usage)
            except Exception:
                continue

        # Bound retries exhausted: preserve forward progress in non-prod local runs.
        return LLMResult(data=fallback_factory(), usage=usage)

    async def _call_provider(self, *, system_prompt: str, user_prompt: str) -> tuple[dict[str, Any], LLMUsage]:
        if self._provider == "anthropic":
            return await self._call_anthropic(system_prompt=system_prompt, user_prompt=user_prompt)
        if self._provider == "openrouter":
            return await self._call_openrouter(system_prompt=system_prompt, user_prompt=user_prompt)
        if self._provider == "ollama":
            return await self._call_ollama(system_prompt=system_prompt, user_prompt=user_prompt)
        raise RuntimeError(f"Unsupported LEDGER_LLM_PROVIDER: {self._provider}")

    async def _call_anthropic(self, *, system_prompt: str, user_prompt: str) -> tuple[dict[str, Any], LLMUsage]:
        try:
            from anthropic import AsyncAnthropic  # type: ignore
        except Exception as exc:  # pragma: no cover - dependency may be absent locally
            raise RuntimeError("anthropic package unavailable") from exc

        api_key = os.getenv("ANTHROPIC_API_KEY")
        if not api_key:
            raise RuntimeError("ANTHROPIC_API_KEY is required when LEDGER_ENABLE_REAL_LLM=1")

        client = AsyncAnthropic(api_key=api_key)
        resp = await client.messages.create(
            model=self._model,
            max_tokens=1200,
            temperature=0.0,
            system=system_prompt,
            messages=[{"role": "user", "content": user_prompt}],
        )
        text = self._extract_text(resp)
        payload = self._parse_json_payload(text)
        in_tok = int(getattr(resp.usage, "input_tokens", 0) or 0)
        out_tok = int(getattr(resp.usage, "output_tokens", 0) or 0)
        usage = LLMUsage(
            used_real_llm=True,
            tokens_input=in_tok,
            tokens_output=out_tok,
            cost_usd=self._estimate_cost(in_tok, out_tok, self._model),
        )
        return payload, usage

    async def _call_openrouter(self, *, system_prompt: str, user_prompt: str) -> tuple[dict[str, Any], LLMUsage]:
        api_key = os.getenv("OPENROUTER_API_KEY")
        if not api_key:
            raise RuntimeError("OPENROUTER_API_KEY is required when LEDGER_LLM_PROVIDER=openrouter")
        base_url = os.getenv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1").rstrip("/")
        app_name = os.getenv("OPENROUTER_APP_NAME", "the-ledger")
        payload = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
        }
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": os.getenv("OPENROUTER_SITE_URL", "http://localhost"),
            "X-Title": app_name,
        }
        raw = await self._http_post_json(f"{base_url}/chat/completions", payload, headers=headers)
        choices = raw.get("choices") or []
        if not choices:
            raise ValueError("OpenRouter returned no choices")
        content = str((choices[0].get("message") or {}).get("content") or "").strip()
        parsed = self._parse_json_payload(content)
        usage_obj = raw.get("usage") or {}
        in_tok = int(usage_obj.get("prompt_tokens", 0) or 0)
        out_tok = int(usage_obj.get("completion_tokens", 0) or 0)
        return parsed, LLMUsage(
            used_real_llm=True,
            tokens_input=in_tok,
            tokens_output=out_tok,
            cost_usd=self._estimate_cost(in_tok, out_tok, self._model),
        )

    async def _call_ollama(self, *, system_prompt: str, user_prompt: str) -> tuple[dict[str, Any], LLMUsage]:
        base_url = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434").rstrip("/")
        payload = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "stream": False,
            "format": "json",
            "options": {"temperature": 0},
        }
        raw = await self._http_post_json(f"{base_url}/api/chat", payload, headers={"Content-Type": "application/json"})
        message = raw.get("message") or {}
        content = str(message.get("content") or "").strip()
        parsed = self._parse_json_payload(content)
        in_tok = int(raw.get("prompt_eval_count", 0) or 0)
        out_tok = int(raw.get("eval_count", 0) or 0)
        return parsed, LLMUsage(
            used_real_llm=True,
            tokens_input=in_tok,
            tokens_output=out_tok,
            cost_usd=0.0,  # local ollama: no API billing
        )

    async def _http_post_json(self, url: str, payload: dict[str, Any], *, headers: dict[str, str]) -> dict[str, Any]:
        body = json.dumps(payload).encode("utf-8")

        def _post() -> dict[str, Any]:
            req = request.Request(url=url, data=body, headers=headers, method="POST")
            try:
                with request.urlopen(req, timeout=60) as resp:
                    raw = resp.read().decode("utf-8")
                    return json.loads(raw)
            except error.HTTPError as exc:
                details = exc.read().decode("utf-8", errors="ignore")
                raise RuntimeError(f"HTTP {exc.code} from {url}: {details}") from exc
            except error.URLError as exc:
                raise RuntimeError(f"Failed to reach {url}: {exc.reason}") from exc

        return await asyncio.to_thread(_post)

    @staticmethod
    def _extract_text(resp: Any) -> str:
        parts = []
        for block in getattr(resp, "content", []) or []:
            txt = getattr(block, "text", None)
            if txt:
                parts.append(txt)
        if not parts:
            raise ValueError("No text blocks returned from LLM")
        return "\n".join(parts).strip()

    @staticmethod
    def _parse_json_payload(text: str) -> dict[str, Any]:
        stripped = text.strip()
        if stripped.startswith("```"):
            stripped = stripped.strip("`")
            if "\n" in stripped:
                stripped = stripped.split("\n", 1)[1]
        start = stripped.find("{")
        end = stripped.rfind("}")
        if start < 0 or end < 0 or end <= start:
            raise ValueError("LLM response did not contain a JSON object")
        return json.loads(stripped[start : end + 1])

    @staticmethod
    def _estimate_cost(input_tokens: int, output_tokens: int, model: str) -> float:
        # Rough pricing table for attribution only; does not impact logic.
        if "haiku" in model:
            in_rate = Decimal("0.0000008")
            out_rate = Decimal("0.0000040")
        elif "sonnet" in model:
            in_rate = Decimal("0.0000030")
            out_rate = Decimal("0.0000150")
        else:
            in_rate = Decimal("0.0000030")
            out_rate = Decimal("0.0000150")
        total = Decimal(input_tokens) * in_rate + Decimal(output_tokens) * out_rate
        return float(total.quantize(Decimal("0.000001")))
