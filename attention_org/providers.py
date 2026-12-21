"""Agent providers: deterministic mock plus the DeepSeek API."""

from __future__ import annotations

import json
import os
import re
import threading
import time
from functools import lru_cache
from typing import Protocol

from .models import (
    AgentCallInput,
    CompressionCallInput,
    LLMCallResult,
    Usage,
)
from .token_estimation import estimate_tokens


class AgentProvider(Protocol):
    name: str

    def run_step(self, request: AgentCallInput) -> LLMCallResult: ...

    def compress_context(self, request: CompressionCallInput) -> LLMCallResult: ...


def _env_step_set(name: str) -> set[str]:
    return {
        item.strip()
        for item in os.environ.get(name, "").split(",")
        if item.strip()
    }


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if value > 0 else default


_MOCK_ATTEMPT_COUNTS: dict[str, int] = {}
_MOCK_UNGROUNDED_COUNTS: dict[str, int] = {}
_MOCK_TRUNCATED_COUNTS: dict[str, int] = {}
_MOCK_ATTEMPT_LOCK = threading.Lock()

_OMS_STEP_IDS = {
    "intake",
    "inventory_plan",
    "customer_amendment",
    "fraud_check",
    "billing",
    "delivery",
    "resolution",
    "triage",
}

_BACKGROUND_STEP_IDS = {
    "intake",
    "consent_packet",
    "ssn_trace",
    "federal_criminal",
    "state_criminal",
    "motor_vehicle",
    "employment_verification",
    "adjudication",
}

_ORDER_STEP_IDS = {
    "intake",
    "payment_check",
    "inventory_check",
    "risk_check",
    "supervisor",
    "release",
}

_EVIDENCE_LINE_RE = re.compile(
    r"^\s*-\s*claim:\s*(?P<claim>.*?)\s*\|\s*quote:\s*(?P<quote>.*?)\s*\|\s*source:\s*(?P<source>.*?)\s*$",
    re.MULTILINE,
)
_PARAGRAPH_RE = re.compile(
    r"\[P(?P<num>\d+)\] title: [^\n]*\n"
    r"text: (?P<text>.*?)"
    r"(?=\n\n\[P\d+\]|\n\n(?:COMPRESSED|DIRECT|OUTPUT|SOURCE)|\Z)",
    re.DOTALL,
)


def _mock_evidence_from_prompt(prompt: str) -> list[dict[str, str]]:
    """Produce evidence that obeys the same grounding standard as a real model.

    Prefer up to two visible raw paragraphs; otherwise reuse up to two evidence
    lines from the rendered upstream handoff (or compressed handoff). This keeps
    mock runs meaningful for evidence and answer-provenance gates.
    """

    raw_items: list[dict[str, str]] = []
    for match in _PARAGRAPH_RE.finditer(prompt):
        number = int(match.group("num"))
        text = " ".join(match.group("text").split())
        if not text:
            continue
        sentence_end = text.find(". ")
        quote = text[: sentence_end + 1] if sentence_end >= 0 else text
        if len(quote) > 300:
            quote = quote[:300].rstrip()
        if quote:
            raw_items.append(
                {
                    "claim": f"mock claim from P{number}",
                    "quote": quote,
                    "source": f"P{number}",
                }
            )
        if len(raw_items) >= 2:
            break
    if raw_items:
        return raw_items
    # First preserve evidence rendered from upstream handoffs (this is what
    # order/hotpotqa writer-style steps expect). Only when no evidence lines are
    # present do we synthesize an upstream answer reference (OMS delivery/
    # resolution prompts carry answer-only handoffs).
    evidence_items: list[dict[str, str]] = []
    for evidence_match in _EVIDENCE_LINE_RE.finditer(prompt):
        evidence_items.append(
            {
                "claim": f"mock upstream claim: {evidence_match.group('claim')[:120]}",
                "quote": evidence_match.group("quote").strip(),
                "source": evidence_match.group("source").strip(),
            }
        )
        if len(evidence_items) >= 2:
            break
    if evidence_items:
        return evidence_items
    for block in re.finditer(
        r"\[handoff from step ([A-Za-z0-9_]+)\]\n(.*?)(?=\n\[handoff from step |\n\nOUTPUT CONTRACT|\Z)",
        prompt,
        re.S,
    ):
        dep = block.group(1)
        answer = re.search(r"^answer:\s*(\S+)", block.group(2), re.M)
        if answer and answer.group(1) != "(null)":
            raw_items.append(
                {
                    "claim": f"mock upstream claim from {dep}",
                    "quote": f"{dep} answer: {answer.group(1)}",
                    "source": dep,
                }
            )
        if len(raw_items) >= 2:
            break
    return raw_items


def _oms_items(prompt: str) -> list[dict[str, object]]:
    items: list[dict[str, object]] = []
    for match in re.finditer(
        r"^- SKU ([^|\n]+?) \| ([^|\n]+?) \| Warehouse ([A-Z]) \| (in_stock|out_of_stock) "
        r"\| quantity (\d+) \| unit price \$(\d+)\s*$",
        prompt,
        re.M,
    ):
        items.append(
            {
                "sku": match.group(1).strip(),
                "name": match.group(2).strip(),
                "warehouse": match.group(3),
                "availability": match.group(4),
                "quantity": int(match.group(5)),
                "price": int(match.group(6)),
            }
        )
    return items


def _oms_available(prompt: str) -> dict[str, object]:
    items = _oms_items(prompt)
    available = [item for item in items if item["availability"] == "in_stock"]
    subtotal = sum(int(item["price"]) * int(item["quantity"]) for item in available)
    warehouses = sorted({str(item["warehouse"]) for item in available})
    shipments = len(warehouses)
    charges = subtotal + (subtotal // 10) + 10 * shipments
    return {
        "items": items,
        "available": available,
        "subtotal": subtotal,
        "shipments": shipments,
        "charges": charges,
        "has_unavailable": any(item["availability"] == "out_of_stock" for item in items),
    }


def _oms_handoff_answers(prompt: str) -> dict[str, str]:
    answers: dict[str, str] = {}
    for block in re.finditer(
        r"\[handoff from step ([A-Za-z0-9_]+)\]\n(.*?)(?=\n\[handoff from step |\n\nOUTPUT CONTRACT|\Z)",
        prompt,
        re.S,
    ):
        dep = block.group(1)
        answer = re.search(r"^answer:\s*(\S+)", block.group(2), re.M)
        if answer and answer.group(1) != "(null)":
            answers[dep] = answer.group(1)
    return answers


def _oms_profile(prompt: str) -> dict[str, object]:
    maintenance = re.search(r"Maintenance mode:\s*(on|off)\b", prompt)
    prior = re.search(r"Prior cumulative charges:\s*\$(\d+)", prompt)
    limit = re.search(r"Effective per-customer spending limit:\s*\$(\d+)", prompt)
    return {
        "maintenance": maintenance.group(1) if maintenance else None,
        "prior": int(prior.group(1)) if prior else None,
        "limit": int(limit.group(1)) if limit else None,
    }


def _oms_expected_fraud(prompt: str) -> str | None:
    info = _oms_available(prompt)
    profile = _oms_profile(prompt)
    if not info["items"] or profile["maintenance"] is None:
        return None
    if profile["maintenance"] == "on":
        return "block_maintenance"
    if (
        profile["limit"] is not None
        and int(profile["limit"]) > 0
        and profile["prior"] is not None
        and int(profile["prior"]) + int(info["charges"]) > int(profile["limit"])
    ):
        return "block_limit"
    return "allow"


def _mock_answer_for_step(step_id: str, prompt: str, work_id: str) -> str | None:
    """Deterministic mock decisions for the order-release scenario.

    These read only the rendered prompt (records/policies and upstream
    handoffs), never hidden labels. Other plans keep the generic mock answer.
    """

    if step_id == "payment_check":
        match = re.search(r"Payment card expiration:\s*(\d{2})/(\d{2})", prompt)
        if match:
            month, year = int(match.group(1)), int(match.group(2))
            return "pass" if (year, month) >= (25, 12) else "fail"
    if step_id == "inventory_check":
        ordered = [
            (name.strip(), int(quantity))
            for name, quantity in re.findall(
                r"-\s*([^:\n]+): quantity (\d+), unit price", prompt
            )
        ]
        stock = {
            name.strip(): int(quantity)
            for name, quantity in re.findall(
                r"-\s*([^:\n]+): (\d+) units available", prompt
            )
        }
        if ordered and all(name in stock for name, _ in ordered):
            return (
                "sufficient"
                if all(quantity <= stock[name] for name, quantity in ordered)
                else "insufficient"
            )
    if step_id == "risk_check":
        match = re.search(r"Order total:\s*\$([\d,]+\.\d{2})", prompt)
        if match:
            total = float(match.group(1).replace(",", ""))
            return "high_value" if total > 10000.0 else "standard"
    if step_id == "supervisor":
        payment = re.search(r"answer:\s*(pass|fail)\b", prompt)
        inventory = re.search(r"answer:\s*(sufficient|insufficient)\b", prompt)
        if payment and inventory:
            return (
                "approve"
                if payment.group(1) == "pass" and inventory.group(1) == "sufficient"
                else "reject"
            )
    if step_id == "release":
        match = re.search(r"answer:\s*(approve|reject)\b", prompt)
        if match:
            return match.group(1)
    if step_id == "customer_amendment":
        return None
    if step_id == "triage":
        info = _oms_available(prompt)
        if info["items"]:
            return "needs_amendment" if info["has_unavailable"] else "in_stock"
    if step_id == "inventory_plan":
        info = _oms_available(prompt)
        if info["items"]:
            if info["has_unavailable"]:
                return "needs_amendment"
            return "one_shipment" if info["shipments"] == 1 else "multi_shipment"
    if step_id == "fraud_check":
        return _oms_expected_fraud(prompt)
    if step_id == "billing":
        info = _oms_available(prompt)
        if info["items"] and info["shipments"] > 0:
            return f"invoices_{info['shipments']}"
    if step_id == "delivery":
        billing_answer = _oms_handoff_answers(prompt).get("billing", "")
        billing = re.fullmatch(r"invoices_(\d+)", billing_answer)
        if billing:
            return f"delivered_{billing.group(1)}"
    if step_id == "resolution":
        # Multi-role resolution sees upstream answers; single-agent resolution
        # sees the raw records and computes from them. Parse handoff blocks so
        # instruction examples ("e.g. fraud_check answer: allow") are ignored.
        handoffs = _oms_handoff_answers(prompt)
        fraud_answer = handoffs.get("fraud_check")
        if fraud_answer in {"block_limit", "block_maintenance"}:
            return "failed"
        billing_answer = handoffs.get("billing", "")
        delivery_answer = handoffs.get("delivery", "")
        invoices = re.fullmatch(r"invoices_(\d+)", billing_answer)
        delivered = re.fullmatch(r"delivered_(\d+)", delivery_answer)
        if fraud_answer == "allow" and invoices and delivered:
            return "completed" if invoices.group(1) == delivered.group(1) else "failed"
        if fraud_answer is None:
            info = _oms_available(prompt)
            profile = _oms_profile(prompt)
            if info["items"] and profile["maintenance"] is not None:
                if profile["maintenance"] == "on":
                    return "failed"
                if (
                    profile["limit"] is not None
                    and int(profile["limit"]) > 0
                    and profile["prior"] is not None
                    and int(profile["prior"]) + int(info["charges"]) > int(profile["limit"])
                ):
                    return "failed"
                return "completed"
    if step_id == "consent_packet":
        return None
    if step_id == "intake":
        tier = re.search(r"Package tier:\s*(standard|full)\b", prompt)
        if tier:
            return tier.group(1)
        return None
    background_patterns = {
        "ssn_trace": r"SSN trace for [^\n]*?\):\s*(valid|invalid)\b",
        "federal_criminal": r"Federal criminal search for [^\n]*?:\s*(clean|record)\b",
        "state_criminal": (
            r"State criminal search for [^\n]*? in [^\n]*?:\s*(clean|record)\b"
        ),
        "motor_vehicle": (
            r"Motor vehicle search for [^\n]*? in [^\n]*?:\s*(clear|incident)\b"
        ),
        "employment_verification": (
            r"Employment verification for [^\n]*? at [^\n]*?:\s*(verified|unverified)\b"
        ),
    }
    if step_id in background_patterns:
        match = re.search(background_patterns[step_id], prompt)
        if match:
            return match.group(1)
    if step_id == "adjudication":
        # Answers come either from rendered handoff blocks or from the mock
        # compressor's preserved_answers marker (compressed upstream replaces
        # the blocks). Instruction examples such as "federal_criminal answer:
        # clean" must not leak into this parse.
        marker = re.search(r"preserved_answers:\s*([^\n]+)", prompt)
        handoff_answers: dict[str, str] = {}
        if marker:
            values = [v.strip() for v in marker.group(1).split("|") if v.strip()]
            order = [
                "intake",
                "ssn_trace",
                "federal_criminal",
                "state_criminal",
                "motor_vehicle",
                "employment_verification",
            ]
            handoff_answers = dict(zip(order, values))
        else:
            for dep in (
                "intake",
                "ssn_trace",
                "federal_criminal",
                "state_criminal",
                "motor_vehicle",
                "employment_verification",
            ):
                block = re.search(
                    rf"\[handoff from step {dep}\]\n(.*?)(?=\n\[handoff from step |\n\nOUTPUT CONTRACT|\Z)",
                    prompt,
                    re.S,
                )
                if block:
                    answer_match = re.search(r"^answer:\s*(\S+)", block.group(1), re.M)
                    if answer_match:
                        handoff_answers[dep] = answer_match.group(1)
        tier = handoff_answers.get("intake")
        ssn = handoff_answers.get("ssn_trace")
        federal = handoff_answers.get("federal_criminal")
        state = handoff_answers.get("state_criminal")
        motor = handoff_answers.get("motor_vehicle")
        employment = handoff_answers.get("employment_verification")
        if ssn == "invalid":
            return "not_eligible"
        if federal == "record":
            return "not_eligible"
        if tier == "full" and (
            state == "record" or motor == "incident" or employment == "unverified"
        ):
            return "not_eligible"
        if ssn == "valid" and federal == "clean":
            return "eligible"
    return f"mock-answer:{work_id}"


def _mock_ungrounded_evidence() -> list[dict[str, str]]:
    return [
        {
            "claim": "mock fabricated claim",
            "quote": "this quote is deliberately absent from every source",
            "source": "P999",
        }
    ]


def _mock_open_questions(step_id: str) -> list[str]:
    raw = os.environ.get("MOCK_OPEN_QUESTIONS", "").strip()
    if not raw:
        return []
    allowed = {item.strip() for item in raw.split(",") if item.strip()}
    if "*" in allowed or step_id in allowed:
        return [
            f"mock open question for {step_id}: which source settles this?",
            f"mock open question for {step_id}: is the evidence complete?",
        ]
    return []


class MockProvider:
    """Deterministic, no-network provider used for workflow tests and demos.

    Test-only failure modes can be enabled with environment variables:
    ``MOCK_FAIL_STEP`` (step ids that always fail inference),
    ``MOCK_FAIL_STEP_ONCE`` (step ids that fail their first inference attempt
    per run/work/step and then succeed), and ``MOCK_FAIL_COMPRESS`` (all
    compression calls fail). They exist to exercise recovery paths without a
    real model API.
    """

    name = "mock"

    @staticmethod
    def _latency() -> float:
        return float(os.environ.get("MOCK_LATENCY_SECONDS", "0.05"))

    def _usage(self, request: AgentCallInput | CompressionCallInput, text: str) -> Usage:
        prompt_tokens = estimate_tokens(request.system_prompt) + estimate_tokens(
            request.user_prompt
        ) + 16
        multiplier = _env_float("MOCK_PROMPT_TOKEN_MULTIPLIER", 1.0)
        prompt_tokens = max(1, int(round(prompt_tokens * multiplier)))
        completion_tokens = estimate_tokens(text)
        return Usage(
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            total_tokens=prompt_tokens + completion_tokens,
            prompt_cache_hit_tokens=0,
            prompt_cache_miss_tokens=prompt_tokens,
            model=request.model,
            finish_reason="stop",
            latency_ms=int(self._latency() * 1000),
        )

    def _wait(self) -> None:
        latency = self._latency()
        if latency > 0:
            time.sleep(latency)

    def run_step(self, request: AgentCallInput) -> LLMCallResult:
        self._wait()
        if request.step_id in _env_step_set("MOCK_FAIL_STEP"):
            raise RuntimeError(f"mock step failure for {request.step_id}")
        if request.step_id in _env_step_set("MOCK_FAIL_STEP_ONCE"):
            key = f"{request.run_id}|{request.work_id}|{request.step_id}"
            with _MOCK_ATTEMPT_LOCK:
                attempt = _MOCK_ATTEMPT_COUNTS.get(key, 0) + 1
                _MOCK_ATTEMPT_COUNTS[key] = attempt
            if attempt == 1:
                raise RuntimeError(f"mock transient step failure for {request.step_id}")
        blocked_steps = _env_step_set("MOCK_BLOCK_STEP")
        evidence = _mock_evidence_from_prompt(request.user_prompt)
        ungrounded_steps = _env_step_set("MOCK_UNGROUNDED_STEP")
        ungrounded_once = _env_step_set("MOCK_UNGROUNDED_ONCE")
        ungrounded = request.step_id in ungrounded_steps
        if request.step_id in ungrounded_once:
            key = f"{request.run_id}|{request.work_id}|{request.step_id}"
            with _MOCK_ATTEMPT_LOCK:
                count = _MOCK_UNGROUNDED_COUNTS.get(key, 0) + 1
                _MOCK_UNGROUNDED_COUNTS[key] = count
            if count == 1:
                ungrounded = True
        if ungrounded:
            evidence = _mock_ungrounded_evidence()
        open_questions = _mock_open_questions(request.step_id)
        confidence = (
            0.85
            if request.step_id in _ORDER_STEP_IDS
            or request.step_id in _BACKGROUND_STEP_IDS
            or request.step_id in _OMS_STEP_IDS
            else 0.5
        )
        confidence_step = os.environ.get("MOCK_CONFIDENCE_STEP", "").strip()
        if confidence_step and request.step_id == confidence_step:
            confidence = _env_float("MOCK_CONFIDENCE", confidence)
        payload = {
            "summary": f"mock result for {request.step_id} in {request.work_id}",
            "evidence": evidence,
            "confidence": confidence,
            "open_questions": open_questions,
            "answer": _mock_answer_for_step(
                request.step_id, request.user_prompt, request.work_id
            ),
            "blocked_reason": (
                "mock refused to proceed" if request.step_id in blocked_steps else None
            ),
        }
        text = json.dumps(payload, ensure_ascii=False)
        usage = self._usage(request, text)
        truncated_steps = _env_step_set("MOCK_TRUNCATED_STEP")
        truncated_once = _env_step_set("MOCK_TRUNCATED_ONCE")
        truncated = request.step_id in truncated_steps
        if request.step_id in truncated_once:
            key = f"{request.run_id}|{request.work_id}|{request.step_id}"
            with _MOCK_ATTEMPT_LOCK:
                count = _MOCK_TRUNCATED_COUNTS.get(key, 0) + 1
                _MOCK_TRUNCATED_COUNTS[key] = count
            if count == 1:
                truncated = True
        if truncated:
            usage.finish_reason = "length"
        return LLMCallResult(text=text, usage=usage)

    def compress_context(self, request: CompressionCallInput) -> LLMCallResult:
        self._wait()
        if _env_flag("MOCK_FAIL_COMPRESS"):
            raise RuntimeError("mock compression failure")
        evidence_match = _EVIDENCE_LINE_RE.search(request.user_prompt)
        preserved = ""
        if evidence_match:
            preserved = (
                "\n- claim: "
                + evidence_match.group("claim").strip()
                + " | quote: "
                + evidence_match.group("quote").strip()
                + " | source: "
                + evidence_match.group("source").strip()
            )
        answers = re.findall(r"^answer:\s*([^\s\n]+)\s*$", request.user_prompt, re.M)
        preserved_answers = "|".join(answers)
        compressed = (
            f"mock compressed upstream for {request.step_id} in {request.work_id}; "
            f"preserved key evidence:{preserved}; preserved_answers: {preserved_answers}"
        )
        text = json.dumps(
            {"compressed_context": compressed},
            ensure_ascii=False,
        )
        return LLMCallResult(text=text, usage=self._usage(request, text))


class DeepSeekProvider:
    """OpenAI-compatible client pointed at DeepSeek's chat-completions API."""

    name = "deepseek"

    def __init__(self) -> None:
        key = os.environ.get("DEEPSEEK_API_KEY")
        if not key:
            raise RuntimeError("DEEPSEEK_API_KEY is not set in the worker environment")
        from openai import OpenAI

        self._client = OpenAI(
            api_key=key,
            base_url=os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com"),
            timeout=float(os.environ.get("DEEPSEEK_TIMEOUT_SECONDS", "90")),
            max_retries=int(os.environ.get("DEEPSEEK_MAX_RETRIES", "0")),
        )

    def _call(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        model: str,
        max_output_tokens: int,
        temperature: float,
    ) -> LLMCallResult:
        started = time.perf_counter()
        response = self._client.chat.completions.create(
            model=model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            temperature=temperature,
            max_tokens=max_output_tokens,
            response_format={"type": "json_object"},
            extra_body={"thinking": {"type": "disabled"}},
            stream=False,
        )
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        if not response.choices:
            raise RuntimeError("DeepSeek returned no choices")
        choice = response.choices[0]
        message = choice.message
        content = message.content
        if not isinstance(content, str) or not content.strip():
            raise RuntimeError("DeepSeek returned empty content")
        raw_usage = response.usage
        extra = getattr(raw_usage, "model_extra", None) or {}
        cache_hit = (
            getattr(raw_usage, "prompt_cache_hit_tokens", None)
            if raw_usage is not None
            else None
        )
        if cache_hit is None:
            details = getattr(raw_usage, "prompt_tokens_details", None)
            cache_hit = getattr(details, "cached_tokens", 0) if details else 0
        if cache_hit is None:
            cache_hit = extra.get("prompt_cache_hit_tokens", 0)
        cache_miss = (
            getattr(raw_usage, "prompt_cache_miss_tokens", None)
            if raw_usage is not None
            else None
        )
        if cache_miss is None:
            cache_miss = extra.get("prompt_cache_miss_tokens")
        prompt_tokens = int(getattr(raw_usage, "prompt_tokens", 0) or 0)
        completion_tokens = int(getattr(raw_usage, "completion_tokens", 0) or 0)
        if cache_miss is None:
            cache_miss = max(0, prompt_tokens - int(cache_hit or 0))
        usage = Usage(
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            total_tokens=int(getattr(raw_usage, "total_tokens", 0) or 0)
            or prompt_tokens + completion_tokens,
            prompt_cache_hit_tokens=int(cache_hit or 0),
            prompt_cache_miss_tokens=int(cache_miss or 0),
            model=str(getattr(response, "model", model)),
            finish_reason=str(getattr(choice, "finish_reason", "") or ""),
            latency_ms=elapsed_ms,
        )
        return LLMCallResult(text=content.strip(), usage=usage)

    def run_step(self, request: AgentCallInput) -> LLMCallResult:
        return self._call(
            system_prompt=request.system_prompt,
            user_prompt=request.user_prompt,
            model=request.model,
            max_output_tokens=request.max_output_tokens,
            temperature=request.temperature,
        )

    def compress_context(self, request: CompressionCallInput) -> LLMCallResult:
        return self._call(
            system_prompt=request.system_prompt,
            user_prompt=request.user_prompt,
            model=request.model,
            max_output_tokens=request.max_output_tokens,
            temperature=request.temperature,
        )


@lru_cache(maxsize=4)
def _provider_for(name: str) -> AgentProvider:
    normalized = name.strip().lower()
    if normalized in {"mock", "fixture", "fixtures"}:
        return MockProvider()
    if normalized in {"deepseek", "real"}:
        return DeepSeekProvider()
    raise RuntimeError(f"Unknown AGENT_PROVIDER={name!r}; use 'mock' or 'deepseek'.")


def get_provider(name: str) -> AgentProvider:
    return _provider_for(name)
