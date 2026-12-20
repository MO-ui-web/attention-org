"""Plan and policy loading/validation for AttentionOrg v1."""

from __future__ import annotations

import json
import math
import re
from dataclasses import fields
from pathlib import Path
from typing import Any

from .models import AgentSpec, PlanSpec, PolicySpec, StepSpec, WorkOrder
from .rules import SUPPORTED_POSTCONDITIONS

_SUPPORTED_UPSTREAM_FIELDS = frozenset(
    {"summary", "evidence", "confidence", "open_questions", "answer", "blocked_reason"}
)

# Work-order intake standard. These bounds protect prompt size, cost, and
# artifact size before any model call is made. They are deliberately generous
# for the frozen HotpotQA workload (10 paragraphs, ~6k characters each) but
# reject malformed or adversarial payloads.
_WORK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_MAX_WORK_ORDERS = 64
_MAX_PARAGRAPHS_PER_ORDER = 50
_MAX_QUESTION_CHARS = 4_000
_MAX_PARAGRAPH_TITLE_CHARS = 500
_MAX_PARAGRAPH_TEXT_CHARS = 20_000
_MAX_TOTAL_PARAGRAPH_CHARS = 200_000


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def validate_work_orders(orders: list[WorkOrder]) -> list[WorkOrder]:
    """Runtime intake gate: malformed work orders never reach a model."""

    if not isinstance(orders, list) or not orders:
        raise PlanError("at least one work order is required")
    if len(orders) > _MAX_WORK_ORDERS:
        raise PlanError(f"at most {_MAX_WORK_ORDERS} work orders are allowed per run")
    seen: set[str] = set()
    for index, order in enumerate(orders):
        prefix = f"work_orders[{index}]"
        if not isinstance(order, WorkOrder):
            raise PlanError(f"{prefix} must be a WorkOrder")
        if not isinstance(order.work_id, str) or not _WORK_ID_RE.fullmatch(order.work_id):
            raise PlanError(
                f"{prefix}.work_id must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}"
            )
        if order.work_id in seen:
            raise PlanError(f"duplicate work_id {order.work_id!r}")
        seen.add(order.work_id)
        if not isinstance(order.question, str) or not order.question.strip():
            raise PlanError(f"work order {order.work_id}: question must be non-empty")
        if len(order.question) > _MAX_QUESTION_CHARS:
            raise PlanError(
                f"work order {order.work_id}: question exceeds {_MAX_QUESTION_CHARS} characters"
            )
        if "\x00" in order.question:
            raise PlanError(f"work order {order.work_id}: question contains NUL")
        if not _is_int(order.priority) or not 1 <= order.priority <= 10:
            raise PlanError(f"work order {order.work_id}: priority must be an integer in 1..10")
        if not _is_finite_number(order.value) or not 0.0 <= float(order.value) <= 1.0:
            raise PlanError(f"work order {order.work_id}: value must be in [0, 1]")
        if not isinstance(order.paragraphs, list) or not order.paragraphs:
            raise PlanError(f"work order {order.work_id}: at least one paragraph is required")
        if len(order.paragraphs) > _MAX_PARAGRAPHS_PER_ORDER:
            raise PlanError(
                f"work order {order.work_id}: at most {_MAX_PARAGRAPHS_PER_ORDER} paragraphs allowed"
            )
        total_chars = 0
        for p_index, paragraph in enumerate(order.paragraphs):
            p_prefix = f"work order {order.work_id} paragraph[{p_index}]"
            if not isinstance(paragraph.title, str) or not paragraph.title.strip():
                raise PlanError(f"{p_prefix}: title must be non-empty")
            if len(paragraph.title) > _MAX_PARAGRAPH_TITLE_CHARS:
                raise PlanError(
                    f"{p_prefix}: title exceeds {_MAX_PARAGRAPH_TITLE_CHARS} characters"
                )
            if not isinstance(paragraph.text, str) or not paragraph.text.strip():
                raise PlanError(f"{p_prefix}: text must be non-empty")
            if len(paragraph.text) > _MAX_PARAGRAPH_TEXT_CHARS:
                raise PlanError(
                    f"{p_prefix}: text exceeds {_MAX_PARAGRAPH_TEXT_CHARS} characters"
                )
            if "\x00" in paragraph.title or "\x00" in paragraph.text:
                raise PlanError(f"{p_prefix}: contains NUL")
            total_chars += len(paragraph.title) + len(paragraph.text)
        if total_chars > _MAX_TOTAL_PARAGRAPH_CHARS:
            raise PlanError(
                f"work order {order.work_id}: total paragraph text exceeds {_MAX_TOTAL_PARAGRAPH_CHARS} characters"
            )
    return orders


class PlanError(ValueError):
    """Raised when a plan or policy file is structurally invalid."""


def _require_mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise PlanError(f"{name} must be a JSON object")
    return value


def _construct(cls: type, data: dict[str, Any], name: str):
    allowed = {f.name for f in fields(cls)}
    unknown = sorted(set(data) - allowed)
    if unknown:
        raise PlanError(f"{name} has unknown field(s): {', '.join(unknown)}")
    try:
        return cls(**data)
    except TypeError as exc:
        raise PlanError(f"invalid {name}: {exc}") from exc


def _check_acyclic(steps: list[StepSpec]) -> None:
    by_id = {step.id: step for step in steps}
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(step_id: str) -> None:
        if step_id in visited:
            return
        if step_id in visiting:
            raise PlanError(f"dependency cycle detected at step {step_id}")
        visiting.add(step_id)
        for dep in by_id[step_id].depends_on:
            visit(dep)
        visiting.remove(step_id)
        visited.add(step_id)

    for step in steps:
        visit(step.id)


def validate_plan(plan: PlanSpec) -> PlanSpec:
    if not plan.name.strip():
        raise PlanError("plan.name must not be empty")
    if not plan.steps:
        raise PlanError("plan must contain at least one step")
    agent_ids = [a.id for a in plan.agents]
    if len(agent_ids) != len(set(agent_ids)):
        raise PlanError("duplicate agent ids in plan")
    if not agent_ids:
        raise PlanError("plan must contain at least one agent")
    for agent in plan.agents:
        if not _is_int(agent.attention_budget_tokens) or agent.attention_budget_tokens <= 0:
            raise PlanError(f"agent {agent.id} has a non-positive attention budget")
        if not agent.role_prompt.strip():
            raise PlanError(f"agent {agent.id} has an empty role_prompt")
        for field_name in ("max_focus_seconds", "cooldown_seconds"):
            value = getattr(agent, field_name)
            if not _is_finite_number(value) or float(value) < 0:
                raise PlanError(
                    f"agent {agent.id} {field_name} must be a finite number >= 0"
                )

    step_ids = [s.id for s in plan.steps]
    if len(step_ids) != len(set(step_ids)):
        raise PlanError("duplicate step ids in plan")
    by_id = {step.id: step for step in plan.steps}
    ancestors_by_step: dict[str, set[str]] = {}
    for step in plan.steps:
        seen: set[str] = set()
        stack = list(step.depends_on)
        while stack:
            current = stack.pop()
            if current in seen or current not in by_id:
                continue
            seen.add(current)
            stack.extend(by_id[current].depends_on)
        ancestors_by_step[step.id] = seen
    roles = set(agent_ids)
    for step in plan.steps:
        if step.role not in roles:
            raise PlanError(f"step {step.id} references unknown role {step.role}")
        if not step.instruction.strip():
            raise PlanError(f"step {step.id} has an empty instruction")
        if not _is_int(step.attention_budget_tokens) or step.attention_budget_tokens < 0:
            raise PlanError(f"step {step.id} has a negative attention budget")
        if not isinstance(step.upstream_fields, list) or not all(
            isinstance(field, str) for field in step.upstream_fields
        ):
            raise PlanError(f"step {step.id} upstream_fields must be an array of strings")
        if len(step.upstream_fields) != len(set(step.upstream_fields)):
            raise PlanError(f"step {step.id} upstream_fields must not contain duplicates")
        unknown_upstream = sorted(
            {field for field in step.upstream_fields if field not in _SUPPORTED_UPSTREAM_FIELDS}
        )
        if unknown_upstream:
            raise PlanError(
                f"step {step.id} has unsupported upstream field(s): "
                f"{', '.join(unknown_upstream)}; supported: "
                + ", ".join(sorted(_SUPPORTED_UPSTREAM_FIELDS))
            )
        if not isinstance(step.allow_context_expansion, bool):
            raise PlanError(f"step {step.id} allow_context_expansion must be boolean")
        if not isinstance(step.answer_must_be_supported, bool):
            raise PlanError(f"step {step.id} answer_must_be_supported must be boolean")
        if not isinstance(step.allowed_answers, list) or not all(
            isinstance(answer, str) and answer.strip() for answer in step.allowed_answers
        ):
            raise PlanError(
                f"step {step.id} allowed_answers must be an array of non-empty strings"
            )
        if len(step.allowed_answers) != len(set(step.allowed_answers)):
            raise PlanError(f"step {step.id} allowed_answers must not contain duplicates")
        if step.allowed_answers and not step.requires_answer:
            raise PlanError(
                f"step {step.id} allowed_answers is only meaningful with requires_answer=true"
            )
        if step.postcondition is not None:
            if not isinstance(step.postcondition, str) or step.postcondition not in SUPPORTED_POSTCONDITIONS:
                raise PlanError(
                    f"step {step.id} has unsupported postcondition {step.postcondition!r}; "
                    "supported: " + ", ".join(sorted(SUPPORTED_POSTCONDITIONS))
                )
            if not step.requires_answer:
                raise PlanError(
                    f"step {step.id} postcondition requires requires_answer=true"
                )
        if not isinstance(step.depends_on, list) or not all(
            isinstance(dep, str) for dep in step.depends_on
        ):
            raise PlanError(f"step {step.id} depends_on must be an array of strings")
        if len(step.depends_on) != len(set(step.depends_on)):
            raise PlanError(f"step {step.id} depends_on must not contain duplicates")
        if not isinstance(step.expansion_fields, list) or not all(
            isinstance(field, str) for field in step.expansion_fields
        ):
            raise PlanError(f"step {step.id} expansion_fields must be an array of strings")
        if len(step.expansion_fields) != len(set(step.expansion_fields)):
            raise PlanError(f"step {step.id} expansion_fields must not contain duplicates")
        unknown_expansion = sorted(
            {field for field in step.expansion_fields if field not in _SUPPORTED_UPSTREAM_FIELDS}
        )
        if unknown_expansion:
            raise PlanError(
                f"step {step.id} has unsupported expansion field(s): "
                f"{', '.join(unknown_expansion)}"
            )
        overlap_expansion = sorted(set(step.expansion_fields) & set(step.upstream_fields))
        if overlap_expansion:
            raise PlanError(
                f"step {step.id} expansion_fields repeat upstream_fields: "
                + ", ".join(overlap_expansion)
            )
        if step.expansion_fields and not step.depends_on:
            raise PlanError(
                f"step {step.id} declares expansion_fields but has no direct upstream dependency"
            )
        if not isinstance(step.paragraph_indices, list) or not all(
            _is_int(index) and index >= 0 for index in step.paragraph_indices
        ):
            raise PlanError(
                f"step {step.id} paragraph_indices must be an array of non-negative integers"
            )
        if len(step.paragraph_indices) != len(set(step.paragraph_indices)):
            raise PlanError(f"step {step.id} paragraph_indices must not contain duplicates")
        if step.include_all_paragraphs and step.paragraph_indices:
            raise PlanError(
                f"step {step.id} cannot combine include_all_paragraphs with paragraph_indices"
            )
        if not isinstance(step.include_all_paragraphs, bool):
            raise PlanError(f"step {step.id} include_all_paragraphs must be boolean")
        if not isinstance(step.include_paragraph_titles, bool):
            raise PlanError(f"step {step.id} include_paragraph_titles must be boolean")
        if not isinstance(step.compression_enabled, bool):
            raise PlanError(f"step {step.id} compression_enabled must be boolean")
        if step.prompt_profile not in {"full", "lean"}:
            raise PlanError(
                f"step {step.id} prompt_profile must be 'full' or 'lean', got {step.prompt_profile!r}"
            )
        if not isinstance(step.requires_answer, bool):
            raise PlanError(f"step {step.id} requires_answer must be boolean")
        if not isinstance(step.requires_approval, bool):
            raise PlanError(f"step {step.id} requires_approval must be boolean")
        if not isinstance(step.run_if, list):
            raise PlanError(f"step {step.id} run_if must be an array")
        for condition in step.run_if:
            if not isinstance(condition, dict) or set(condition) != {"step", "answer_in"}:
                raise PlanError(
                    f"step {step.id} run_if entries must contain exactly 'step' and 'answer_in'"
                )
            ref = condition["step"]
            answer_in = condition["answer_in"]
            if not isinstance(ref, str) or ref not in by_id:
                raise PlanError(
                    f"step {step.id} run_if references unknown step {ref!r}"
                )
            if ref == step.id:
                raise PlanError(f"step {step.id} run_if references itself")
            if ref not in ancestors_by_step[step.id]:
                raise PlanError(
                    f"step {step.id} run_if references {ref!r}, which is not an ancestor"
                )
            if not by_id[ref].requires_answer:
                raise PlanError(
                    f"step {step.id} run_if references {ref!r}, which produces no answer"
                )
            if not isinstance(answer_in, list) or not answer_in or not all(
                isinstance(answer, str) and answer.strip() for answer in answer_in
            ):
                raise PlanError(
                    f"step {step.id} run_if.answer_in for {ref!r} must be a non-empty "
                    "array of non-empty strings"
                )
            if len(answer_in) != len(set(answer_in)):
                raise PlanError(
                    f"step {step.id} run_if.answer_in for {ref!r} must not contain duplicates"
                )
            allowed = set(by_id[ref].allowed_answers)
            if allowed:
                unknown_answers = sorted(set(answer_in) - allowed)
                if unknown_answers:
                    raise PlanError(
                        f"step {step.id} run_if for {ref!r} uses answers outside its "
                        f"allowed_answers: {', '.join(unknown_answers)}"
                    )
        if not isinstance(step.block_on_blocked_reason, bool):
            raise PlanError(f"step {step.id} block_on_blocked_reason must be boolean")
        if step.answer_must_be_supported:
            if not step.requires_answer:
                raise PlanError(
                    f"step {step.id} answer_must_be_supported requires requires_answer=true"
                )
            if not step.depends_on or "answer" not in step.upstream_fields:
                raise PlanError(
                    f"step {step.id} answer_must_be_supported requires a direct upstream "
                    "handoff that includes the 'answer' field"
                )
        timeout = step.timeout_seconds
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(float(timeout))
            or timeout <= 0
        ):
            raise PlanError(f"step {step.id} timeout_seconds must be a finite number > 0")
        if (
            isinstance(step.max_attempts, bool)
            or not isinstance(step.max_attempts, int)
            or step.max_attempts < 1
        ):
            raise PlanError(f"step {step.id} max_attempts must be an integer >= 1")
        if step.requires_answer and not step.block_on_blocked_reason:
            raise PlanError(
                f"step {step.id} requires an answer and therefore must block on blocked_reason"
            )
        for dep in step.depends_on:
            if dep == step.id:
                raise PlanError(f"step {step.id} depends on itself")
            if dep not in by_id:
                raise PlanError(f"step {step.id} depends on unknown step {dep}")
    _check_acyclic(plan.steps)
    if plan.final_step_id not in by_id:
        raise PlanError(f"final_step_id {plan.final_step_id!r} not found")
    final = by_id[plan.final_step_id]
    if not final.requires_answer:
        raise PlanError("final step must set requires_answer=true")
    if final.run_if:
        raise PlanError("final step must always run; run_if is not allowed on it")
    if any(plan.final_step_id in step.depends_on for step in plan.steps):
        raise PlanError("final step must be a sink; another step depends on it")
    if len([s for s in plan.steps if s.requires_answer]) == 0:
        raise PlanError("plan must contain at least one step requiring an answer")
    ancestors: set[str] = set()
    stack = [plan.final_step_id]
    while stack:
        current = stack.pop()
        if current in ancestors:
            continue
        ancestors.add(current)
        stack.extend(by_id[current].depends_on)
    unreachable = sorted(set(step_ids) - ancestors)
    if unreachable:
        raise PlanError(
            "every step must lead to the final step; unreachable: "
            + ", ".join(unreachable)
        )
    return plan


def load_plan(path: str | Path) -> PlanSpec:
    raw = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    data = _require_mapping(raw, "plan")
    allowed = {f.name for f in fields(PlanSpec)}
    unknown = sorted(set(data) - allowed)
    if unknown:
        raise PlanError(f"plan has unknown top-level field(s): {', '.join(unknown)}")
    agents_raw = data.get("agents")
    steps_raw = data.get("steps")
    if not isinstance(agents_raw, list) or not isinstance(steps_raw, list):
        raise PlanError("plan.agents and plan.steps must be arrays")
    agents = [
        _construct(AgentSpec, _require_mapping(a, f"agents[{i}]"), f"agents[{i}]")
        for i, a in enumerate(agents_raw)
    ]
    steps = [
        _construct(StepSpec, _require_mapping(s, f"steps[{i}]"), f"steps[{i}]")
        for i, s in enumerate(steps_raw)
    ]
    plan = PlanSpec(
        name=str(data.get("name", "")),
        description=str(data.get("description", "")),
        agents=agents,
        steps=steps,
        final_step_id=str(data.get("final_step_id", "")),
    )
    return validate_plan(plan)


def validate_policy(policy: PolicySpec) -> PolicySpec:
    if policy.controller_mode not in {"homeostatic", "static"}:
        raise PlanError("controller_mode must be 'homeostatic' or 'static'")
    if not (
        0.0
        <= policy.context_pressure_low
        < policy.context_pressure_high
        < policy.context_pressure_hard_high
        <= 1.0
    ):
        raise PlanError(
            "context pressure setpoints must satisfy 0 <= low < high < hard_high <= 1"
        )
    if not (0.0 <= policy.focus_fraction_low < policy.focus_fraction_high <= 1.0):
        raise PlanError("focus fraction setpoints must satisfy 0 <= low < high <= 1")
    if not _is_int(policy.max_concurrent_leases) or policy.max_concurrent_leases < 1:
        raise PlanError("max_concurrent_leases must be an integer >= 1")
    if policy.fairness_guarantee_seconds < policy.fairness_grace_seconds:
        raise PlanError("fairness_guarantee_seconds must be >= fairness_grace_seconds")
    if not _is_int(policy.max_validation_attempts) or policy.max_validation_attempts < 1:
        raise PlanError("max_validation_attempts must be an integer >= 1")
    if not _is_int(policy.max_compression_attempts) or policy.max_compression_attempts < 0:
        raise PlanError("max_compression_attempts must be an integer >= 0")
    if policy.provider not in {"mock", "deepseek"}:
        raise PlanError("provider must be 'mock' or 'deepseek'")
    if not isinstance(policy.model, str) or not policy.model.strip():
        raise PlanError("model must be a non-empty string")
    if not _is_int(policy.max_output_tokens) or policy.max_output_tokens < 1:
        raise PlanError("max_output_tokens must be an integer >= 1")
    if not _is_finite_number(policy.temperature) or not 0.0 <= float(policy.temperature) <= 2.0:
        raise PlanError("temperature must be a finite number in [0, 2]")
    for name in (
        "context_pressure_low",
        "context_pressure_high",
        "context_pressure_hard_high",
        "focus_fraction_low",
        "focus_fraction_high",
        "calibration_alpha",
        "calibration_margin",
        "quality_failure_high",
        "quality_compression_shift",
        "budget_pressure_high",
        "budget_pressure_hard",
    ):
        value = getattr(policy, name)
        if not _is_finite_number(value) or not 0.0 <= float(value) <= 1.0:
            raise PlanError(f"{name} must be a finite number between 0 and 1")
    if policy.calibration_alpha <= 0.0:
        raise PlanError("calibration_alpha must be > 0")
    if not _is_finite_number(policy.cooldown_refractory_seconds) or policy.cooldown_refractory_seconds < 0:
        raise PlanError("cooldown_refractory_seconds must be a finite number >= 0")
    if not _is_finite_number(policy.cooldown_gain) or policy.cooldown_gain < 0:
        raise PlanError("cooldown_gain must be a finite number >= 0")
    if not _is_finite_number(policy.fairness_grace_seconds) or policy.fairness_grace_seconds < 0:
        raise PlanError("fairness_grace_seconds must be a finite number >= 0")
    if not _is_finite_number(policy.fairness_guarantee_seconds) or policy.fairness_guarantee_seconds < 0:
        raise PlanError("fairness_guarantee_seconds must be a finite number >= 0")
    if not _is_finite_number(policy.focus_window_seconds) or policy.focus_window_seconds <= 0:
        raise PlanError("focus_window_seconds must be a finite number > 0")
    if not _is_int(policy.quality_window_calls) or policy.quality_window_calls < 1:
        raise PlanError("quality_window_calls must be an integer >= 1")
    if not _is_int(policy.quality_min_samples) or policy.quality_min_samples < 1:
        raise PlanError("quality_min_samples must be an integer >= 1")
    if policy.quality_min_samples > policy.quality_window_calls:
        raise PlanError("quality_min_samples must be <= quality_window_calls")
    for name in ("quality_concurrency_cut", "budget_concurrency_cut"):
        value = getattr(policy, name)
        if not _is_int(value) or value < 0:
            raise PlanError(f"{name} must be an integer >= 0")
    if not _is_int(policy.token_budget_tokens) or policy.token_budget_tokens < 0:
        raise PlanError("token_budget_tokens must be an integer >= 0")
    if policy.token_budget_tokens > 0:
        if not (
            0.0
            < policy.budget_pressure_high
            < policy.budget_pressure_hard
            <= 1.0
        ):
            raise PlanError(
                "budget pressure setpoints must satisfy 0 < high < hard <= 1 when a token budget is configured"
            )
    if not _is_finite_number(policy.budget_value_weight) or policy.budget_value_weight < 0:
        raise PlanError("budget_value_weight must be a finite number >= 0")
    if (
        not _is_int(policy.expansion_min_gain_tokens)
        or policy.expansion_min_gain_tokens < 0
    ):
        raise PlanError("expansion_min_gain_tokens must be an integer >= 0")
    for name in (
        "priority_weight",
        "value_weight",
        "fairness_weight",
        "focus_low_weight",
        "pressure_penalty",
    ):
        value = getattr(policy, name)
        if not _is_finite_number(value) or value < 0:
            raise PlanError(f"{name} must be a finite number >= 0")
    if not isinstance(policy.require_human_approval, bool):
        raise PlanError("require_human_approval must be boolean")
    if (
        not _is_finite_number(policy.approval_timeout_seconds)
        or policy.approval_timeout_seconds < 0
    ):
        raise PlanError("approval_timeout_seconds must be a finite number >= 0")
    if (
        not _is_finite_number(policy.min_answer_confidence)
        or not 0.0 <= float(policy.min_answer_confidence) <= 1.0
    ):
        raise PlanError("min_answer_confidence must be a finite number in [0, 1]")
    if (
        not _is_int(policy.compression_min_upstream_tokens)
        or policy.compression_min_upstream_tokens < 0
    ):
        raise PlanError("compression_min_upstream_tokens must be an integer >= 0")
    if (
        not _is_finite_number(policy.compression_min_upstream_fraction)
        or not 0.0 <= float(policy.compression_min_upstream_fraction) <= 1.0
    ):
        raise PlanError(
            "compression_min_upstream_fraction must be a finite number in [0, 1]"
        )
    return policy


def load_policy(path: str | Path) -> PolicySpec:
    raw = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    data = _require_mapping(raw, "policy")
    policy = _construct(PolicySpec, data, "policy")
    return validate_policy(policy)
