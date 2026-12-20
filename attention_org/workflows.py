"""AttentionOrg v1 Workflow.

The Workflow owns all orchestration state: agents, ready steps, focus leases,
fencing counters, cooldowns, fairness waits, approvals, and the event ledger.
All I/O (LLM calls, compression, artifact projection) happens in Activities.
"""

from __future__ import annotations

import asyncio
import base64
import json
import math
import re
import zlib
from dataclasses import asdict, dataclass, field, replace
from datetime import timedelta
from typing import Any, Callable

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from .activities import (
        compress_agent_context,
        run_agent_step,
        write_run_artifacts,
    )

from .controller import (
    budget_allows_admission,
    budget_band,
    budget_pressure_ratio,
    budget_stress,
    calibrated_pressure,
    candidate_score,
    cooldown_duration,
    cooldown_severity,
    compression_is_worthwhile,
    compression_saved_enough,
    effective_compression_threshold,
    effective_concurrency_limit,
    fairness_boost,
    prediction_ratio,
    pressure_band,
    quality_failure_rate,
    quality_stress,
    should_cooldown,
    should_expand_context,
    static_sort_key,
    update_calibration_ratio,
    window_focus_fraction,
)
from .models import (
    AgentCallInput,
    AgentSpec,
    ApprovalRequest,
    ArtifactInput,
    AttentionOrgInput,
    AttentionOrgResult,
    CompressionCallInput,
    LLMCallResult,
    LedgerEvent,
    PlanSpec,
    PolicySpec,
    StepOutput,
    StepSpec,
    TaskResult,
    Usage,
    WorkOrder,
)
from .plan import validate_plan, validate_policy, validate_work_orders
from .rules import validate_postcondition
from .prompts import (
    build_agent_prompt,
    build_compression_prompt,
    parse_compressed_context,
    render_step_output_for_artifact,
)
from .validation import (
    OutputValidationError,
    parse_step_output,
    validate_output_grounding,
)

_TERMINAL_TASK_STATUSES = {"completed", "blocked", "failed", "rejected", "expired"}
_TERMINAL_STEP_STATUSES = {
    "done",
    "blocked",
    "failed",
    "rejected",
    "expired",
    "skipped",
}

_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

# Human signals are control messages, not work payloads. Reject anything that
# is not a small JSON object so a malformed signal cannot wedge the workflow.
_HUMAN_SIGNAL_MAX_PAYLOAD_BYTES = 16 * 1024
_HUMAN_SIGNAL_ACTOR_MAX_CHARS = 128

# Deterministic workflow-level Activity retry backoff. The first retry waits
# 50ms, then the delay doubles to a one-second cap.
_LEASE_RETRY_BACKOFF_BASE_SECONDS = 0.05
_LEASE_RETRY_BACKOFF_MAX_SECONDS = 1.0


def _lease_retry_backoff_seconds(retry_number: int) -> float:
    exponent = min(max(0, retry_number - 1), 5)
    return min(
        _LEASE_RETRY_BACKOFF_MAX_SECONDS,
        _LEASE_RETRY_BACKOFF_BASE_SECONDS * (2**exponent),
    )


def _is_non_retryable_activity_error(exc: Exception) -> bool:
    if isinstance(exc, ApplicationError) and exc.non_retryable:
        return True
    cause = getattr(exc, "cause", None)
    return isinstance(cause, ApplicationError) and cause.non_retryable


def _failure_text(exc: BaseException) -> str:
    """Keep the Activity error and its underlying cause without unbounded text."""

    parts: list[str] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen and len(parts) < 5:
        seen.add(id(current))
        text = str(current).strip()
        if text and text not in parts:
            parts.append(text)
        current = getattr(current, "cause", None)
    return (" | ".join(parts) if parts else type(exc).__name__)[-2000:]


@dataclass
class _StepState:
    work_id: str
    step_id: str
    status: str = "pending"
    first_ready_at: float | None = None
    ready_at: float | None = None
    started_at: float | None = None
    finished_at: float | None = None
    lease_id: str | None = None
    validation_attempts: int = 0
    compression_attempts: int = 0
    compressed_text: str | None = None
    last_validation_error: str | None = None
    prompt_system: str = ""
    prompt_user: str = ""
    compression_prompt_system: str = ""
    compression_prompt_user: str = ""
    attention_budget_tokens: int = 0
    estimated_prompt_tokens: int = 0
    estimated_pressure: float = 0.0
    upstream_tokens: int = 0
    actual_prompt_tokens: int = 0
    actual_pressure: float = 0.0
    compression_estimated_prompt_tokens: int = 0
    expansion_checked: bool = False
    expanded: bool = False
    pressure_overshoot: bool = False
    output: StepOutput | None = None
    raw_output: str = ""
    error: str = ""
    approval_id: str | None = None
    infer_usage: Usage = field(default_factory=Usage)
    compression_usage: Usage = field(default_factory=Usage)
    infer_calls: int = 0
    compression_calls: int = 0
    call_log: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class _TaskState:
    work_order: WorkOrder
    status: str = "active"
    paused: bool = False
    steps: dict[str, _StepState] = field(default_factory=dict)
    started_at: float = 0.0
    finished_at: float | None = None
    final_answer: str | None = None
    error: str | None = None
    pause_epoch: int = 0


@dataclass
class _Lease:
    lease_id: str
    agent_id: str
    work_id: str
    step_id: str
    kind: str
    fencing_token: int
    granted_at: float
    estimate_pressure: float
    predicted_pressure: float = 0.0
    estimated_prompt_tokens: int = 0
    projected_tokens: int = 0
    calibration_ratio_at_grant: float = 1.0
    prediction_ratio_at_grant: float = 1.0
    quality_stress_at_grant: float = 0.0
    budget_pressure_at_grant: float = 0.0
    budget_band_at_grant: str = "disabled"
    status: str = "active"
    wait_seconds: float = 0.0
    score: float = 0.0
    closed_at: float | None = None
    revoke_reason: str = ""


@dataclass
class _AgentState:
    agent_id: str
    active_lease: _Lease | None = None
    cooldown_until: float = 0.0
    focus_intervals: list[tuple[float, float]] = field(default_factory=list)
    focus_started_at: float | None = None
    focus_streak_started_at: float | None = None
    last_cooldown_started_at: float = -10**18
    last_task_id: str | None = None
    switch_count: int = 0
    interrupt_count: int = 0
    lease_count: int = 0
    last_pressure: float = 0.0
    calibration_ratio: float = 1.0
    calibration_samples: int = 0
    pressure_overshoots: int = 0


@dataclass
class _Candidate:
    task: _TaskState
    step: _StepState
    spec: StepSpec
    wait_seconds: float
    score: float
    guaranteed: bool


def _usage_as_dict(usage: Usage) -> dict[str, Any]:
    return {
        "prompt_tokens": usage.prompt_tokens,
        "completion_tokens": usage.completion_tokens,
        "total_tokens": usage.total_tokens,
        "prompt_cache_hit_tokens": usage.prompt_cache_hit_tokens,
        "prompt_cache_miss_tokens": usage.prompt_cache_miss_tokens,
        "model": usage.model,
        "finish_reason": usage.finish_reason,
        "latency_ms": usage.latency_ms,
    }


def _accumulate_usage(target: Usage, source: Usage) -> None:
    target.prompt_tokens += source.prompt_tokens
    target.completion_tokens += source.completion_tokens
    target.total_tokens += source.total_tokens
    target.prompt_cache_hit_tokens += source.prompt_cache_hit_tokens
    target.prompt_cache_miss_tokens += source.prompt_cache_miss_tokens
    target.latency_ms += source.latency_ms
    target.model = source.model
    target.finish_reason = source.finish_reason


@workflow.defn
class AttentionOrgWorkflow:
    def __init__(self) -> None:
        self._initialized = False
        self._run_id = ""
        self._workflow_id = ""
        self._artifact_root = ""
        self._plan: PlanSpec | None = None
        self._policy: PolicySpec | None = None
        self._steps_by_id: dict[str, StepSpec] = {}
        self._agents_by_id: dict[str, AgentSpec] = {}
        self._tasks: dict[str, _TaskState] = {}
        self._agents: dict[str, _AgentState] = {}
        self._ledger: list[LedgerEvent] = []
        self._ledger_seq = 0
        self._event_version = 0
        self._lease_seq = 0
        self._fence_epochs: dict[str, int] = {}
        self._activity_tasks: dict[str, asyncio.Task] = {}
        self._approvals: dict[str, ApprovalRequest] = {}
        self._approval_seq = 0
        self._started_at = 0.0
        self._finished_at = 0.0
        self._last_time = 0.0
        self._last_effective_limit: int | None = None
        # Closed-loop controller state. These are durable Workflow fields and
        # are rebuilt from Event History on replay; none of them call I/O.
        self._calibration_ratio = 1.0
        self._calibration_samples = 0
        self._recent_inference_outcomes: list[bool] = []
        self._quality_stress = 0.0
        self._quality_guard_active = False
        self._validation_failures_total = 0
        self._inference_failures_total = 0
        self._inference_outcomes_total = 0
        self._budget_pressure = 0.0
        self._budget_stress = 0.0
        self._budget_band = "disabled"
        self._last_budget_band = "disabled"
        self._budget_denied_grants = 0
        self._guaranteed_grants = 0
        self._expansion_actions = 0
        self._compression_actions = 0
        self._evidence_items_grounded = 0

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    @workflow.run
    async def run(self, inp: AttentionOrgInput) -> AttentionOrgResult:
        if not isinstance(inp.run_id, str) or not _RUN_ID_RE.fullmatch(inp.run_id):
            raise ValueError(
                "run_id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}"
            )
        self._run_id = inp.run_id
        self._workflow_id = workflow.info().workflow_id
        self._artifact_root = inp.artifact_root
        self._plan = validate_plan(inp.plan)
        self._policy = validate_policy(inp.policy)
        self._steps_by_id = {step.id: step for step in self._plan.steps}
        self._agents_by_id = {agent.id: agent for agent in self._plan.agents}
        self._started_at = self._now()
        self._fence_epochs = {agent.id: 0 for agent in self._plan.agents}

        validate_work_orders(inp.work_orders)
        self._last_budget_band = budget_band(0.0, self._policy)
        self._budget_band = self._last_budget_band

        self._record(
            "workflow_started",
            "system",
            "attention-org",
            data={
                "plan": self._plan.name,
                "provider": self._policy.provider,
                "model": self._policy.model,
                "controller_mode": self._policy.controller_mode,
            },
        )
        for agent_spec in self._plan.agents:
            self._agents[agent_spec.id] = _AgentState(agent_id=agent_spec.id)

        for order in inp.work_orders:
            self._validate_paragraph_references(order)
            task = _TaskState(work_order=order, started_at=self._started_at)
            for spec in self._plan.steps:
                task.steps[spec.id] = _StepState(
                    work_id=order.work_id, step_id=spec.id
                )
            self._tasks[order.work_id] = task
            self._record(
                "work_order_received",
                "system",
                "attention-org",
                work_id=order.work_id,
                data={"priority": order.priority, "value": order.value},
            )

        # All dependency-free steps are ready immediately.
        for order in inp.work_orders:
            task = self._tasks[order.work_id]
            for spec in self._plan.steps:
                if not spec.depends_on:
                    self._make_ready(task, task.steps[spec.id], self._now())
        self._initialized = True
        workflow.logger.info(
            "AttentionOrg started: run=%s provider=%s model=%s mode=%s tasks=%s",
            self._run_id,
            self._policy.provider,
            self._policy.model,
            self._policy.controller_mode,
            len(self._tasks),
        )
        await self._event_loop()
        self._finished_at = self._now()
        result = await self._project_and_close()
        return result

    async def _event_loop(self) -> None:
        while True:
            version = self._event_version
            now = self._now()
            self._tick(now)
            if self._all_tasks_terminal() and not self._activity_tasks:
                break
            delay = self._next_timer_delay(now)
            if delay is None:
                await workflow.wait_condition(lambda: self._event_version != version)
            else:
                try:
                    await workflow.wait_condition(
                        lambda: self._event_version != version,
                        timeout=timedelta(seconds=max(0.001, delay)),
                    )
                except asyncio.TimeoutError:
                    pass

    # ------------------------------------------------------------------
    # Small state helpers
    # ------------------------------------------------------------------
    def _now(self) -> float:
        value = workflow.time()
        self._last_time = value
        return value

    def _bump(self) -> None:
        self._event_version += 1

    def _record(
        self,
        kind: str,
        actor_type: str,
        actor_id: str,
        *,
        work_id: str | None = None,
        step_id: str | None = None,
        lease_id: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> None:
        self._ledger_seq += 1
        self._ledger.append(
            LedgerEvent(
                seq=self._ledger_seq,
                at=self._now(),
                kind=kind,
                actor_type=actor_type,
                actor_id=actor_id,
                work_id=work_id,
                step_id=step_id,
                lease_id=lease_id,
                data=data or {},
            )
        )

    def _spec(self, step_id: str) -> StepSpec:
        return self._steps_by_id[step_id]

    def _agent_spec(self, agent_id: str) -> AgentSpec:
        return self._agents_by_id[agent_id]

    def _budget_for_step(self, spec: StepSpec) -> int:
        agent = self._agent_spec(spec.role)
        return spec.attention_budget_tokens or agent.attention_budget_tokens

    def _validate_paragraph_references(self, order: WorkOrder) -> None:
        count = len(order.paragraphs)
        for spec in self._plan.steps:  # type: ignore[union-attr]
            for idx in spec.paragraph_indices:
                if idx < 0 or idx >= count:
                    raise ValueError(
                        f"step {spec.id} references paragraph {idx}, "
                        f"but work order {order.work_id} has {count}"
                    )

    def _all_tasks_terminal(self) -> bool:
        return all(task.status in _TERMINAL_TASK_STATUSES for task in self._tasks.values())

    def _focus_fraction(self, agent: _AgentState, now: float) -> float:
        intervals = list(agent.focus_intervals)
        if agent.focus_started_at is not None:
            intervals.append((agent.focus_started_at, now))
        return window_focus_fraction(
            intervals, now, self._policy.focus_window_seconds  # type: ignore[union-attr]
        )

    def _prune_focus(self, agent: _AgentState, now: float) -> None:
        window = self._policy.focus_window_seconds  # type: ignore[union-attr]
        cutoff = now - window
        agent.focus_intervals = [
            (start, end) for start, end in agent.focus_intervals if end > cutoff
        ]

    # ------------------------------------------------------------------
    # Closed-loop sensing and derived control state
    # ------------------------------------------------------------------
    def _effective_upstream_fields(self, step: _StepState) -> list[str]:
        spec = self._spec(step.step_id)
        fields = list(spec.upstream_fields)
        if step.expanded:
            fields.extend(spec.expansion_fields)
        return fields

    def _calibration_ratio_for(self, agent_id: str) -> float:
        ratio = max(1.0, self._calibration_ratio)
        agent = self._agents.get(agent_id)
        if agent is not None:
            ratio = max(ratio, agent.calibration_ratio)
        return ratio

    def _prediction_ratio_for(self, agent_id: str) -> float:
        assert self._policy is not None
        return prediction_ratio(
            self._calibration_ratio_for(agent_id),
            self._policy.calibration_margin,
        )

    def _predicted_pressure(self, step: _StepState, agent_id: str | None = None) -> float:
        assert self._policy is not None
        if agent_id is None:
            agent_id = self._spec(step.step_id).role
        return calibrated_pressure(
            step.estimated_pressure,
            self._calibration_ratio_for(agent_id),
            self._policy.calibration_margin,
        )

    def _compression_threshold(self) -> float:
        assert self._policy is not None
        return effective_compression_threshold(self._policy, self._quality_stress)

    def _spent_tokens(self) -> int:
        total = 0
        for task in self._tasks.values():
            for step in task.steps.values():
                total += step.infer_usage.prompt_tokens + step.infer_usage.completion_tokens
                total += (
                    step.compression_usage.prompt_tokens
                    + step.compression_usage.completion_tokens
                )
        return total

    def _compute_budget_state(self) -> tuple[float, str, float]:
        assert self._policy is not None
        pressure = budget_pressure_ratio(
            self._spent_tokens(), self._policy.token_budget_tokens
        )
        band = budget_band(pressure, self._policy)
        stress = budget_stress(pressure, self._policy)
        return pressure, band, stress

    def _refresh_budget_guard(self, now: float) -> None:
        assert self._policy is not None
        if self._policy.controller_mode != "homeostatic":
            self._budget_pressure = 0.0
            self._budget_stress = 0.0
            self._budget_band = "disabled"
            return
        pressure, band, stress = self._compute_budget_state()
        self._budget_pressure = pressure
        self._budget_stress = stress
        if band == self._budget_band:
            return
        previous = self._budget_band
        self._last_budget_band = previous
        self._budget_band = band
        if previous == "disabled" and band == "disabled":
            return
        self._record(
            "budget_guard_changed",
            "system",
            "attention-org",
            data={
                "previous": previous,
                "effective": band,
                "budget_pressure": round(pressure, 6),
                "spent_tokens": self._spent_tokens(),
                "token_budget_tokens": self._policy.token_budget_tokens,
                "budget_pressure_high": self._policy.budget_pressure_high,
                "budget_pressure_hard": self._policy.budget_pressure_hard,
                "concurrency_cut": (
                    self._policy.budget_concurrency_cut
                    if band in {"tight", "exhausted"}
                    else 0
                ),
                "value_weight_boost": (
                    self._policy.budget_value_weight
                    if band in {"tight", "exhausted"}
                    else 0.0
                ),
                "trigger": "observed_actual_token_usage",
                "at": now,
            },
        )

    def _quality_window_stats(self) -> tuple[float, int, int]:
        assert self._policy is not None
        return quality_failure_rate(
            self._recent_inference_outcomes, self._policy.quality_window_calls
        )

    def _refresh_quality_guard(self, now: float, trigger: str) -> None:
        assert self._policy is not None
        rate, failures, samples = self._quality_window_stats()
        stress = quality_stress(
            failure_rate=rate,
            samples=samples,
            policy=self._policy,
        )
        self._quality_stress = stress
        active = stress > 0.0
        if active == self._quality_guard_active:
            return
        self._quality_guard_active = active
        self._record(
            "quality_guard_engaged" if active else "quality_guard_released",
            "system",
            "attention-org",
            data={
                "failure_rate": round(rate, 6),
                "failures": failures,
                "samples": samples,
                "window_calls": self._policy.quality_window_calls,
                "min_samples": self._policy.quality_min_samples,
                "quality_failure_high": self._policy.quality_failure_high,
                "quality_stress": round(stress, 6),
                "compression_threshold": round(
                    effective_compression_threshold(self._policy, stress), 6
                ),
                "concurrency_cut": (
                    self._policy.quality_concurrency_cut if active else 0
                ),
                "trigger": trigger,
                "at": now,
            },
        )

    def _record_inference_outcome(
        self,
        *,
        valid: bool,
        now: float,
        trigger: str,
    ) -> None:
        assert self._policy is not None
        self._inference_outcomes_total += 1
        if self._policy.controller_mode != "homeostatic":
            return
        self._recent_inference_outcomes.append(bool(valid))
        window = self._policy.quality_window_calls
        if len(self._recent_inference_outcomes) > window:
            self._recent_inference_outcomes = self._recent_inference_outcomes[-window:]
        self._refresh_quality_guard(now, trigger)

    def _projected_lease_tokens(
        self, task: _TaskState, step: _StepState, kind: str, agent_id: str
    ) -> int:
        assert self._policy is not None
        if kind == "compress":
            if step.compression_estimated_prompt_tokens <= 0:
                self._build_compression_prompt(task, step)
            estimated = step.compression_estimated_prompt_tokens
            max_output = min(max(256, self._policy.max_output_tokens), 600)
        else:
            estimated = step.estimated_prompt_tokens
            max_output = self._policy.max_output_tokens
        predicted_prompt = math.ceil(estimated * self._prediction_ratio_for(agent_id))
        return predicted_prompt + max_output

    def _inflight_reserved_tokens(self) -> int:
        return sum(
            agent.active_lease.projected_tokens
            for agent in self._agents.values()
            if agent.active_lease is not None
        )

    def _budget_allows_lease(
        self,
        task: _TaskState,
        step: _StepState,
        kind: str,
        agent_id: str,
    ) -> bool:
        assert self._policy is not None
        if (
            self._policy.controller_mode != "homeostatic"
            or self._policy.token_budget_tokens <= 0
        ):
            return True
        projected = self._projected_lease_tokens(task, step, kind, agent_id)
        committed = self._spent_tokens() + self._inflight_reserved_tokens()
        return budget_allows_admission(
            spent_tokens=committed,
            projected_tokens=projected,
            policy=self._policy,
        )

    def _make_ready(self, task: _TaskState, step: _StepState, now: float) -> None:
        spec = self._spec(step.step_id)
        if step.first_ready_at is None:
            step.first_ready_at = now
        step.ready_at = now
        step.status = "ready"
        self._record(
            "step_ready",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            data={"role": spec.role},
        )
        self._ensure_prompt(task, step)
        self._maybe_expand_context(task, step, now)

    def _ensure_prompt(self, task: _TaskState, step: _StepState) -> None:
        spec = self._spec(step.step_id)
        agent = self._agent_spec(spec.role)
        upstream: dict[str, StepOutput] = {}
        for dep_id in spec.depends_on:
            dep = task.steps[dep_id]
            if dep.status == "skipped" and dep.output is None:
                # Conditional branch not taken: the dependency is satisfied but
                # contributes no handoff to this step's prompt.
                continue
            if dep.output is None:
                raise ValueError(f"step {spec.id} is ready before dependency {dep_id}")
            upstream[dep_id] = dep.output
        budget = self._budget_for_step(spec)
        prompt_spec = replace(
            spec,
            depends_on=[dep_id for dep_id in spec.depends_on if dep_id in upstream],
            upstream_fields=self._effective_upstream_fields(step),
        )
        bundle = build_agent_prompt(
            plan=self._plan,  # type: ignore[arg-type]
            step=prompt_spec,
            agent=agent,
            work_order=task.work_order,
            upstream_handoffs=upstream,
            attention_budget_tokens=budget,
            previous_validation_error=step.last_validation_error,
            compressed_upstream=step.compressed_text,
        )
        step.prompt_system = bundle.system
        step.prompt_user = bundle.user
        step.attention_budget_tokens = bundle.attention_budget_tokens
        step.estimated_prompt_tokens = bundle.estimated_prompt_tokens
        step.estimated_pressure = bundle.estimated_pressure
        step.upstream_tokens = bundle.upstream_tokens

    def _maybe_expand_context(
        self, task: _TaskState, step: _StepState, now: float
    ) -> None:
        """Underfill actuator: spend spare context on explicitly allowed fields."""

        assert self._policy is not None
        if self._policy.controller_mode != "homeostatic":
            return
        spec = self._spec(step.step_id)
        if step.expansion_checked or step.expanded or step.compressed_text is not None:
            return
        predicted_before = self._predicted_pressure(step, spec.role)
        if not should_expand_context(predicted_before, self._policy):
            step.expansion_checked = True
            return
        step.expansion_checked = True
        base_data = {
            "agent_id": spec.role,
            "predicted_pressure_before": round(predicted_before, 6),
            "estimated_pressure_before": round(step.estimated_pressure, 6),
            "attention_budget_tokens": step.attention_budget_tokens,
            "context_pressure_low": self._policy.context_pressure_low,
            "context_pressure_high": self._policy.context_pressure_high,
            "at": now,
        }
        if not spec.allow_context_expansion:
            self._record(
                "context_expansion_skipped",
                "system",
                "attention-org",
                work_id=step.work_id,
                step_id=step.step_id,
                data={**base_data, "reason": "expansion_disabled_by_plan"},
            )
            return
        if not spec.expansion_fields or not spec.depends_on:
            self._record(
                "context_expansion_skipped",
                "system",
                "attention-org",
                work_id=step.work_id,
                step_id=step.step_id,
                data={**base_data, "reason": "no_authorized_expansion_fields"},
            )
            return
        agent = self._agent_spec(spec.role)
        upstream: dict[str, StepOutput] = {}
        for dep_id in spec.depends_on:
            dep = task.steps[dep_id]
            if dep.output is None:
                raise ValueError(
                    f"cannot expand {step.step_id}: dependency {dep_id} has no output"
                )
            upstream[dep_id] = dep.output
        expanded_fields = list(spec.upstream_fields) + list(spec.expansion_fields)
        expanded_spec = replace(spec, upstream_fields=expanded_fields)
        bundle = build_agent_prompt(
            plan=self._plan,  # type: ignore[arg-type]
            step=expanded_spec,
            agent=agent,
            work_order=task.work_order,
            upstream_handoffs=upstream,
            attention_budget_tokens=self._budget_for_step(spec),
            previous_validation_error=step.last_validation_error,
            compressed_upstream=None,
        )
        gain = bundle.estimated_prompt_tokens - step.estimated_prompt_tokens
        predicted_after = calibrated_pressure(
            bundle.estimated_pressure,
            self._calibration_ratio_for(spec.role),
            self._policy.calibration_margin,
        )
        if gain < self._policy.expansion_min_gain_tokens:
            self._record(
                "context_expansion_skipped",
                "system",
                "attention-org",
                work_id=step.work_id,
                step_id=step.step_id,
                data={
                    **base_data,
                    "reason": "expansion_gain_below_minimum",
                    "estimated_token_gain": gain,
                    "expansion_min_gain_tokens": self._policy.expansion_min_gain_tokens,
                    "added_fields": list(spec.expansion_fields),
                },
            )
            return
        if predicted_after > self._policy.context_pressure_high:
            self._record(
                "context_expansion_skipped",
                "system",
                "attention-org",
                work_id=step.work_id,
                step_id=step.step_id,
                data={
                    **base_data,
                    "reason": "expansion_would_exceed_high_setpoint",
                    "estimated_token_gain": gain,
                    "predicted_pressure_after": round(predicted_after, 6),
                    "added_fields": list(spec.expansion_fields),
                },
            )
            return
        before_tokens = step.estimated_prompt_tokens
        step.prompt_system = bundle.system
        step.prompt_user = bundle.user
        step.attention_budget_tokens = bundle.attention_budget_tokens
        step.estimated_prompt_tokens = bundle.estimated_prompt_tokens
        step.estimated_pressure = bundle.estimated_pressure
        step.upstream_tokens = bundle.upstream_tokens
        step.expanded = True
        self._expansion_actions += 1
        self._record(
            "context_expanded",
            "system",
            "attention-org",
            work_id=step.work_id,
            step_id=step.step_id,
            data={
                **base_data,
                "estimated_prompt_tokens_before": before_tokens,
                "estimated_prompt_tokens_after": step.estimated_prompt_tokens,
                "estimated_pressure_after": round(step.estimated_pressure, 6),
                "predicted_pressure_after": round(predicted_after, 6),
                "estimated_token_gain": gain,
                "added_fields": list(spec.expansion_fields),
                "effective_upstream_fields": expanded_fields,
            },
        )

    def _build_compression_prompt(self, task: _TaskState, step: _StepState) -> int:
        spec = self._spec(step.step_id)
        agent = self._agent_spec(spec.role)
        upstream: dict[str, StepOutput] = {}
        for dep_id in spec.depends_on:
            dep = task.steps[dep_id]
            if dep.status == "skipped" and dep.output is None:
                continue
            if dep.output is None:
                raise ValueError(
                    f"cannot compress for {spec.id}: dependency {dep_id} has no output"
                )
            upstream[dep_id] = dep.output
        budget = self._budget_for_step(spec)
        target_tokens = max(
            120,
            min(int(step.upstream_tokens * 0.5), int(budget * 0.35), 500),
        )
        prompt_spec = replace(
            spec,
            depends_on=[dep_id for dep_id in spec.depends_on if dep_id in upstream],
            upstream_fields=self._effective_upstream_fields(step),
        )
        bundle = build_compression_prompt(
            step=prompt_spec,
            agent=agent,
            work_order=task.work_order,
            upstream_handoffs=upstream,
            target_tokens=target_tokens,
        )
        step.compression_prompt_system = bundle.system
        step.compression_prompt_user = bundle.user
        step.compression_estimated_prompt_tokens = bundle.estimated_prompt_tokens
        return target_tokens

    # ------------------------------------------------------------------
    # Prompt/context control
    # ------------------------------------------------------------------
    def _compression_available(self, spec: StepSpec, step: _StepState) -> bool:
        assert self._policy is not None
        return (
            self._policy.controller_mode == "homeostatic"
            and spec.compression_enabled
            and self._policy.max_compression_attempts > 0
            and step.compression_attempts < self._policy.max_compression_attempts
            and len(spec.depends_on) > 0
            and compression_is_worthwhile(
                upstream_tokens=step.upstream_tokens,
                attention_budget_tokens=step.attention_budget_tokens,
                min_upstream_tokens=self._policy.compression_min_upstream_tokens,
                min_upstream_fraction=self._policy.compression_min_upstream_fraction,
            )
        )

    def _candidate_kind(self, spec: StepSpec, step: _StepState) -> str:
        assert self._policy is not None
        if self._policy.controller_mode == "static":
            return "infer"
        pressure = self._predicted_pressure(step, spec.role)
        can_compress = self._compression_available(spec, step)
        if pressure > self._policy.context_pressure_hard_high:
            return "compress" if can_compress else "blocked"
        if pressure > self._compression_threshold() and can_compress:
            return "compress"
        return "infer"

    def _block_unfit_ready_steps(self, now: float) -> None:
        assert self._policy is not None
        if self._policy.controller_mode != "homeostatic":
            return
        for task in self._tasks.values():
            if task.status != "active" or task.paused:
                continue
            for step in task.steps.values():
                if step.status != "ready":
                    continue
                spec = self._spec(step.step_id)
                if self._candidate_kind(spec, step) == "blocked":
                    predicted = self._predicted_pressure(step, spec.role)
                    reason = (
                        f"predicted context pressure {predicted:.3f} "
                        f"(estimated {step.estimated_pressure:.3f}, calibration "
                        f"{self._calibration_ratio_for(spec.role):.3f}) exceeds hard limit "
                        f"{self._policy.context_pressure_hard_high:.3f} with no compression available"
                    )
                    self._block_task(task, step, reason, now)
                    break

    def _waiting_candidates(
        self, agent_id: str, now: float
    ) -> list[_Candidate]:
        assert self._policy is not None
        candidates: list[_Candidate] = []
        for task in self._tasks.values():
            if task.status != "active" or task.paused:
                continue
            for spec in self._plan.steps:  # type: ignore[union-attr]
                if spec.role != agent_id:
                    continue
                step = task.steps[spec.id]
                if step.status != "ready":
                    continue
                wait = max(0.0, now - step.first_ready_at) if step.first_ready_at else 0.0
                candidates.append(
                    _Candidate(
                        task=task,
                        step=step,
                        spec=spec,
                        wait_seconds=wait,
                        score=0.0,
                        guaranteed=(
                            self._policy.controller_mode == "homeostatic"
                            and wait >= self._policy.fairness_guarantee_seconds
                        ),
                    )
                )
        return candidates

    def _select_candidate(
        self, agent: _AgentState, candidates: list[_Candidate], now: float
    ) -> _Candidate:
        assert self._policy is not None
        if self._policy.controller_mode == "static":
            return min(
                candidates,
                key=lambda c: static_sort_key(
                    priority=c.task.work_order.priority,
                    value=c.task.work_order.value,
                    ready_at=c.step.first_ready_at or now,
                    work_id=c.task.work_order.work_id,
                    step_id=c.step.step_id,
                ),
            )
        guaranteed = [c for c in candidates if c.guaranteed]
        if guaranteed:
            return max(
                guaranteed,
                key=lambda c: (
                    c.wait_seconds,
                    c.score,
                    c.task.work_order.priority,
                    c.task.work_order.value,
                    c.task.work_order.work_id,
                    c.spec.id,
                ),
            )
        return max(
            candidates,
            key=lambda c: (
                c.score,
                c.wait_seconds,
                c.task.work_order.priority,
                c.task.work_order.value,
                c.task.work_order.work_id,
                c.spec.id,
            ),
        )

    def _expire_pending_approvals(self, now: float) -> None:
        """Durable approval deadline: expiry is a Workflow timer, not a caller.

        A pending approval whose ``expires_at`` has passed is closed as
        ``expired`` and the task ends as ``expired``. This is what makes the
        order-release scenario Temporal-essential: the wait survives worker
        restarts and does not rely on an in-process sleep.
        """

        for req in list(self._approvals.values()):
            if req.status != "pending":
                continue
            if req.expires_at is None or now < req.expires_at:
                continue
            self._decide_approval(
                req.approval_id,
                approved=False,
                note="approval timed out",
                actor="system",
                expired=True,
            )

    def _block_budget_exhausted_tasks(self, now: float) -> None:
        assert self._policy is not None
        if (
            self._policy.controller_mode != "homeostatic"
            or self._policy.token_budget_tokens <= 0
            or self._budget_band != "exhausted"
        ):
            return
        spent = self._spent_tokens()
        for task in self._tasks.values():
            if task.status != "active" or task.paused:
                continue
            # Let in-flight calls finish; their result is already paid for and
            # discarding it would waste tokens without protecting the budget.
            if any(
                agent.active_lease is not None
                and agent.active_lease.work_id == task.work_order.work_id
                for agent in self._agents.values()
            ):
                continue
            for spec in self._plan.steps:  # type: ignore[union-attr]
                step = task.steps[spec.id]
                if step.status != "ready":
                    continue
                reason = (
                    f"token budget guard exhausted: spent {spent} tokens of "
                    f"{self._policy.token_budget_tokens} reached hard setpoint "
                    f"{self._policy.budget_pressure_hard:.2f}"
                )
                self._record(
                    "budget_admission_denied",
                    "system",
                    "attention-org",
                    work_id=task.work_order.work_id,
                    step_id=step.step_id,
                    data={
                        "reason": "budget_exhausted",
                        "spent_tokens": spent,
                        "token_budget_tokens": self._policy.token_budget_tokens,
                        "budget_pressure": round(self._budget_pressure, 6),
                        "predicted_prompt_tokens": step.estimated_prompt_tokens,
                    },
                )
                self._block_task(task, step, reason, now)
                break

    def _tick(self, now: float) -> None:
        assert self._policy is not None
        if not self._initialized:
            return
        self._expire_pending_approvals(now)
        self._refresh_budget_guard(now)
        if self._budget_band == "exhausted":
            self._block_budget_exhausted_tasks(now)
            return
        self._block_unfit_ready_steps(now)

        active_leases = [
            agent.active_lease
            for agent in self._agents.values()
            if agent.active_lease is not None
        ]
        active_pressures = [
            self._lease_estimated_pressure(lease) for lease in active_leases if lease
        ]
        base_limit = self._policy.max_concurrent_leases
        if self._policy.controller_mode == "homeostatic":
            effective_limit = effective_concurrency_limit(
                base_limit=base_limit,
                active_pressures=active_pressures,
                policy=self._policy,
                quality_stress=self._quality_stress,
                budget_stress=self._budget_stress,
            )
        else:
            effective_limit = base_limit
        if effective_limit != self._last_effective_limit:
            if self._last_effective_limit is not None:
                pressure_rule = (
                    len(active_pressures) >= 2
                    and sum(
                        1
                        for p in active_pressures
                        if p > self._policy.context_pressure_high
                    )
                    * 2
                    >= len(active_pressures)
                )
                causes = []
                if pressure_rule:
                    causes.append("active_pressure_high")
                if self._quality_stress > 0:
                    causes.append("quality_guard")
                if self._budget_stress > 0:
                    causes.append("budget_guard")
                self._record(
                    "concurrency_limit_changed",
                    "system",
                    "attention-org",
                    data={
                        "previous": self._last_effective_limit,
                        "effective": effective_limit,
                        "base": base_limit,
                        "causes": causes,
                        "active_pressures": [round(p, 6) for p in active_pressures],
                        "quality_stress": round(self._quality_stress, 6),
                        "budget_stress": round(self._budget_stress, 6),
                        "budget_pressure": round(self._budget_pressure, 6),
                    },
                )
            self._last_effective_limit = effective_limit
        slots = max(0, effective_limit - len(active_leases))
        if slots == 0:
            return

        proposals: list[tuple[tuple, _AgentState, _Candidate, str]] = []
        for agent in sorted(self._agents.values(), key=lambda a: a.agent_id):
            if agent.active_lease is not None:
                continue
            candidates = self._waiting_candidates(agent.agent_id, now)
            if not candidates:
                agent.focus_streak_started_at = None
                continue
            if now < agent.cooldown_until:
                continue
            focus_fraction = self._focus_fraction(agent, now)
            for candidate in candidates:
                candidate.score = self._candidate_score(
                    candidate, focus_fraction, now
                )
            selected = self._select_candidate(agent, candidates, now)
            kind = self._candidate_kind(selected.spec, selected.step)
            if kind == "blocked":
                predicted = self._predicted_pressure(
                    selected.step, selected.spec.role
                )
                self._block_task(
                    selected.task,
                    selected.step,
                    f"predicted context pressure {predicted:.3f} "
                    f"(estimated {selected.step.estimated_pressure:.3f}) exceeds hard "
                    f"limit {self._policy.context_pressure_hard_high:.3f}",
                    now,
                )
                continue
            if self._policy.controller_mode == "static":
                key = static_sort_key(
                    priority=selected.task.work_order.priority,
                    value=selected.task.work_order.value,
                    ready_at=selected.step.first_ready_at or now,
                    work_id=selected.task.work_order.work_id,
                    step_id=selected.step.step_id,
                )
            else:
                key = (
                    0 if selected.guaranteed else 1,
                    -selected.wait_seconds,
                    -selected.score,
                    -selected.task.work_order.priority,
                    -selected.task.work_order.value,
                    selected.task.work_order.work_id,
                    selected.step.step_id,
                )
            proposals.append((key, agent, selected, kind))

        proposals.sort(key=lambda item: item[0])
        granted = 0
        for _key, agent, selected, kind in proposals:
            if granted >= slots:
                break
            if selected.task.status in _TERMINAL_TASK_STATUSES:
                continue
            if not self._budget_allows_lease(
                selected.task, selected.step, kind, agent.agent_id
            ):
                spent = self._spent_tokens()
                inflight = self._inflight_reserved_tokens()
                projected = self._projected_lease_tokens(
                    selected.task, selected.step, kind, agent.agent_id
                )
                reason = (
                    f"token budget guard denied admission: spent {spent} + in-flight "
                    f"reserved {inflight} + projected {projected} would exceed budget "
                    f"{self._policy.token_budget_tokens} "
                    f"(hard setpoint {self._policy.budget_pressure_hard:.2f})"
                )
                self._budget_denied_grants += 1
                self._record(
                    "budget_admission_denied",
                    "system",
                    "attention-org",
                    work_id=selected.task.work_order.work_id,
                    step_id=selected.step.step_id,
                    data={
                        "reason": "projected_overspend",
                        "spent_tokens": spent,
                        "inflight_reserved_tokens": inflight,
                        "projected_lease_tokens": projected,
                        "token_budget_tokens": self._policy.token_budget_tokens,
                        "budget_pressure": round(self._budget_pressure, 6),
                        "kind": kind,
                    },
                )
                self._block_task(selected.task, selected.step, reason, now)
                continue
            self._grant_lease(agent, selected, kind, now)
            granted += 1

    def _candidate_score(
        self, candidate: _Candidate, focus_fraction: float, now: float
    ) -> float:
        assert self._policy is not None
        return candidate_score(
            priority=candidate.task.work_order.priority,
            value=candidate.task.work_order.value,
            wait_seconds=max(0.0, now - (candidate.step.first_ready_at or now)),
            pressure=self._predicted_pressure(
                candidate.step, candidate.spec.role
            ),
            focus_fraction=focus_fraction,
            policy=self._policy,
            budget_stress=self._budget_stress,
        )

    def _lease_estimated_pressure(self, lease: _Lease) -> float:
        if lease.predicted_pressure > 0:
            return lease.predicted_pressure
        task = self._tasks.get(lease.work_id)
        if task is None:
            return 0.0
        step = task.steps.get(lease.step_id)
        return self._predicted_pressure(step, lease.agent_id) if step else 0.0

    def _next_timer_delay(self, now: float) -> float | None:
        delays = []
        for agent in self._agents.values():
            if agent.active_lease is not None:
                continue
            if agent.cooldown_until > now:
                delays.append(agent.cooldown_until - now)
        for req in self._approvals.values():
            if req.status == "pending" and req.expires_at is not None:
                delays.append(max(0.0, req.expires_at - now))
        return min(delays) if delays else None

    # ------------------------------------------------------------------
    # Leases, activity calls, fenced results
    # ------------------------------------------------------------------
    def _grant_lease(
        self, agent: _AgentState, candidate: _Candidate, kind: str, now: float
    ) -> None:
        assert self._policy is not None
        task, step, spec = candidate.task, candidate.step, candidate.spec
        wait_seconds = max(0.0, now - (step.first_ready_at or now))
        fairness_boost_applied = (
            fairness_boost(wait_seconds, self._policy)
            if self._policy.controller_mode == "homeostatic"
            else 0.0
        )
        self._lease_seq += 1
        self._fence_epochs[agent.agent_id] += 1
        if kind == "compress":
            self._build_compression_prompt(task, step)
            estimated_prompt_tokens = step.compression_estimated_prompt_tokens
            step.status = "compressing"
        else:
            estimated_prompt_tokens = step.estimated_prompt_tokens
            step.status = "running"
        predicted_pressure = self._predicted_pressure(step, agent.agent_id)
        calibration_ratio_at_grant = self._calibration_ratio_for(agent.agent_id)
        lease = _Lease(
            lease_id=f"lease-{self._lease_seq:05d}",
            agent_id=agent.agent_id,
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            kind=kind,
            fencing_token=self._fence_epochs[agent.agent_id],
            granted_at=now,
            estimate_pressure=step.estimated_pressure,
            predicted_pressure=predicted_pressure,
            estimated_prompt_tokens=estimated_prompt_tokens,
            projected_tokens=self._projected_lease_tokens(
                task, step, kind, agent.agent_id
            ),
            calibration_ratio_at_grant=calibration_ratio_at_grant,
            prediction_ratio_at_grant=self._prediction_ratio_for(agent.agent_id),
            quality_stress_at_grant=self._quality_stress,
            budget_pressure_at_grant=self._budget_pressure,
            budget_band_at_grant=self._budget_band,
            wait_seconds=wait_seconds,
            score=candidate.score,
        )
        if step.started_at is None:
            step.started_at = now
        step.lease_id = lease.lease_id
        agent.active_lease = lease
        agent.lease_count += 1
        if candidate.guaranteed:
            self._guaranteed_grants += 1
        if agent.focus_started_at is None:
            agent.focus_started_at = now
        if agent.focus_streak_started_at is None:
            agent.focus_streak_started_at = now
        if agent.last_task_id is not None and agent.last_task_id != task.work_order.work_id:
            agent.switch_count += 1
        agent.last_task_id = task.work_order.work_id

        self._record(
            "lease_granted",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            lease_id=lease.lease_id,
            data={
                "agent_id": agent.agent_id,
                "kind": kind,
                "fencing_token": lease.fencing_token,
                "wait_seconds": lease.wait_seconds,
                "score": round(lease.score, 6),
                "estimated_prompt_tokens": step.estimated_prompt_tokens,
                "estimated_pressure": round(step.estimated_pressure, 6),
                "predicted_pressure": round(predicted_pressure, 6),
                "context_band": pressure_band(predicted_pressure, self._policy),
                "estimated_context_band": pressure_band(
                    step.estimated_pressure, self._policy
                ),
                "attention_budget_tokens": step.attention_budget_tokens,
                "priority": task.work_order.priority,
                "value": task.work_order.value,
                "fairness_guaranteed": candidate.guaranteed,
                "calibration_ratio": round(calibration_ratio_at_grant, 6),
                "compression_threshold": round(self._compression_threshold(), 6),
                "quality_stress": round(self._quality_stress, 6),
                "quality_guard_active": self._quality_guard_active,
                "budget_pressure": round(self._budget_pressure, 6),
                "budget_band": self._budget_band,
                "expanded_context": step.expanded,
                "fairness_boost_applied": round(fairness_boost_applied, 6),
                "waited_above_fairness_grace": (
                    wait_seconds > self._policy.fairness_grace_seconds
                    and self._policy.controller_mode == "homeostatic"
                ),
            },
        )
        activity_task = asyncio.create_task(self._run_lease(lease))
        self._activity_tasks[lease.lease_id] = activity_task

    async def _run_lease(self, lease: _Lease) -> None:
        try:
            task = self._tasks[lease.work_id]
            step = task.steps[lease.step_id]
            agent = self._agents[lease.agent_id]
            spec = self._spec(lease.step_id)
            policy = self._policy
            if policy is None:
                raise RuntimeError("policy is not initialized")
            if lease.kind == "compress":
                if not step.compression_prompt_system or not step.compression_prompt_user:
                    raise RuntimeError("compression prompt was not built")
                request = CompressionCallInput(
                    run_id=self._run_id,
                    work_id=lease.work_id,
                    step_id=lease.step_id,
                    agent_id=lease.agent_id,
                    system_prompt=step.compression_prompt_system,
                    user_prompt=step.compression_prompt_user,
                    model=policy.model,
                    max_output_tokens=min(max(256, policy.max_output_tokens), 600),
                    temperature=policy.temperature,
                    provider=policy.provider,
                    lease_id=lease.lease_id,
                    fencing_token=lease.fencing_token,
                )
            else:
                request = AgentCallInput(
                    run_id=self._run_id,
                    work_id=lease.work_id,
                    step_id=lease.step_id,
                    agent_id=lease.agent_id,
                    system_prompt=step.prompt_system,
                    user_prompt=step.prompt_user,
                    model=policy.model,
                    max_output_tokens=policy.max_output_tokens,
                    temperature=policy.temperature,
                    provider=policy.provider,
                    estimated_prompt_tokens=step.estimated_prompt_tokens,
                    lease_id=lease.lease_id,
                    fencing_token=lease.fencing_token,
                )

            # Temporal retries are disabled (maximum_attempts=1) so a revoked
            # lease can never schedule a new Activity attempt. All retries live
            # here and re-check the durable lease/task state before each call.
            max_attempts = max(1, int(spec.max_attempts))
            last_error: Exception | None = None
            for attempt in range(1, max_attempts + 1):
                if attempt > 1:
                    await workflow.sleep(
                        timedelta(seconds=_lease_retry_backoff_seconds(attempt - 1))
                    )
                stale_reason = self._stale_reason(lease, task, step, agent)
                if stale_reason is not None:
                    if last_error is not None:
                        self._handle_lease_failure(lease, last_error, self._now())
                    else:
                        self._handle_discarded_lease(lease, stale_reason, self._now())
                    return
                try:
                    if lease.kind == "compress":
                        result = await workflow.execute_activity(
                            compress_agent_context,
                            request,
                            start_to_close_timeout=timedelta(seconds=spec.timeout_seconds),
                            retry_policy=RetryPolicy(maximum_attempts=1),
                        )
                    else:
                        result = await workflow.execute_activity(
                            run_agent_step,
                            request,
                            start_to_close_timeout=timedelta(seconds=spec.timeout_seconds),
                            retry_policy=RetryPolicy(maximum_attempts=1),
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - Activity failure is durable workflow state
                    last_error = exc
                    if self._stale_reason(lease, task, step, agent) is not None:
                        # Revoked or otherwise stale: discard the error and
                        # never start another Activity attempt for this lease.
                        self._handle_lease_failure(lease, exc, self._now())
                        return
                    will_retry = (
                        not _is_non_retryable_activity_error(exc)
                        and attempt < max_attempts
                    )
                    self._record_attempt_failure(
                        lease,
                        task,
                        step,
                        exc,
                        attempt=attempt,
                        max_attempts=max_attempts,
                        will_retry=will_retry,
                        now=self._now(),
                    )
                    if not will_retry:
                        self._handle_lease_failure(lease, exc, self._now())
                        return
                    continue
                self._handle_lease_result(lease, result, self._now())
                return
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - recorded as durable failure state
            self._handle_lease_failure(lease, exc, self._now())
        finally:
            self._activity_tasks.pop(lease.lease_id, None)
            self._bump()

    def _record_attempt_failure(
        self,
        lease: _Lease,
        task: _TaskState,
        step: _StepState,
        exc: Exception,
        *,
        attempt: int,
        max_attempts: int,
        will_retry: bool,
        now: float,
    ) -> None:
        """Make every failed model attempt visible to the ledger and audit log."""

        error = _failure_text(exc)
        prompt_system = (
            step.compression_prompt_system
            if lease.kind == "compress"
            else step.prompt_system
        )
        prompt_user = (
            step.compression_prompt_user
            if lease.kind == "compress"
            else step.prompt_user
        )
        step.call_log.append(
            {
                "kind": lease.kind,
                "attempt": attempt,
                "will_retry": will_retry,
                "at": now,
                "prompt_system": prompt_system,
                "prompt_user": prompt_user,
                "raw_response": "",
                "usage": None,
                "validation_error": f"activity_error: {error}",
            }
        )
        self._record(
            "lease_attempt_failed",
            "system",
            "attention-org",
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={
                "agent_id": lease.agent_id,
                "kind": lease.kind,
                "attempt": attempt,
                "max_attempts": max_attempts,
                "will_retry": will_retry,
                "error": error,
            },
        )

    def _stale_reason(
        self,
        lease: _Lease,
        task: _TaskState,
        step: _StepState,
        agent: _AgentState,
    ) -> str | None:
        if lease.status != "active":
            return f"lease_status={lease.status}"
        if task.status in _TERMINAL_TASK_STATUSES:
            return f"task_terminal={task.status}"
        if step.status not in {"running", "compressing"}:
            return f"step_status={step.status}"
        if lease.kind == "infer" and step.status != "running":
            return "lease_kind_infer_but_step_not_running"
        if lease.kind == "compress" and step.status != "compressing":
            return "lease_kind_compress_but_step_not_compressing"
        if agent.active_lease is not lease:
            return "superseded_active_lease"
        if agent.active_lease.lease_id != lease.lease_id:
            return "active_lease_id_mismatch"
        if lease.fencing_token != self._fence_epochs[agent.agent_id]:
            return "fencing_token_mismatch"
        if step.lease_id != lease.lease_id:
            return "step_lease_id_mismatch"
        return None

    def _handle_discarded_lease(self, lease: _Lease, reason: str, now: float) -> None:
        task = self._tasks[lease.work_id]
        step = task.steps[lease.step_id]
        agent = self._agents[lease.agent_id]
        self._record(
            "lease_result_discarded",
            "system",
            "attention-org",
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={"agent_id": lease.agent_id, "reason": reason, "kind": lease.kind},
        )
        if step.status in {"running", "compressing"} and task.status not in _TERMINAL_TASK_STATUSES:
            step.status = "ready"
            step.lease_id = None
            self._record(
                "step_requeued",
                "system",
                "attention-org",
                work_id=lease.work_id,
                step_id=lease.step_id,
                data={"reason": reason},
            )
        closed_status = lease.status if lease.status != "active" else "stale"
        self._close_lease(agent, lease, closed_status, now, reason)

    def _close_lease(
        self,
        agent: _AgentState,
        lease: _Lease,
        status: str,
        now: float,
        reason: str = "",
    ) -> None:
        if lease.closed_at is not None:
            return
        lease.closed_at = now
        if lease.status == "active":
            lease.status = status
        if agent.active_lease is lease:
            agent.active_lease = None
            if agent.focus_started_at is not None:
                agent.focus_intervals.append((agent.focus_started_at, now))
                agent.focus_started_at = None
                self._prune_focus(agent, now)
                self._maybe_start_cooldown(agent, now)
        self._record(
            "lease_released",
            "system",
            "attention-org",
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={
                "agent_id": lease.agent_id,
                "status": lease.status,
                "kind": lease.kind,
                "reason": reason,
                "fencing_token": lease.fencing_token,
            },
        )

    def _maybe_start_cooldown(self, agent: _AgentState, now: float) -> None:
        assert self._policy is not None
        if self._policy.controller_mode != "homeostatic":
            return
        agent_spec = self._agent_spec(agent.agent_id)
        if agent_spec.max_focus_seconds <= 0 or agent_spec.cooldown_seconds <= 0:
            return
        if now - agent.last_cooldown_started_at < self._policy.cooldown_refractory_seconds:
            return
        focus_fraction = self._focus_fraction(agent, now)
        streak = (
            now - agent.focus_streak_started_at
            if agent.focus_streak_started_at is not None
            else 0.0
        )
        if not should_cooldown(
            focus_fraction=focus_fraction,
            focus_streak_seconds=streak,
            max_focus_streak_seconds=agent_spec.max_focus_seconds,
            policy=self._policy,
        ):
            return
        reasons = []
        if focus_fraction >= self._policy.focus_fraction_high:
            reasons.append("focus_fraction_high")
        if streak >= agent_spec.max_focus_seconds:
            reasons.append("focus_streak")
        severity = cooldown_severity(
            focus_fraction=focus_fraction,
            focus_streak_seconds=streak,
            max_focus_streak_seconds=agent_spec.max_focus_seconds,
            policy=self._policy,
        )
        seconds = cooldown_duration(
            base_seconds=agent_spec.cooldown_seconds,
            severity=severity,
            policy=self._policy,
        )
        agent.cooldown_until = now + seconds
        agent.last_cooldown_started_at = now
        agent.focus_streak_started_at = None
        self._record(
            "cooldown_started",
            "system",
            "attention-org",
            data={
                "agent_id": agent.agent_id,
                "seconds": round(seconds, 6),
                "base_seconds": agent_spec.cooldown_seconds,
                "cooldown_gain": self._policy.cooldown_gain,
                "severity": round(severity, 6),
                "cooldown_until": round(agent.cooldown_until, 6),
                "focus_fraction": round(focus_fraction, 6),
                "focus_fraction_high": self._policy.focus_fraction_high,
                "focus_window_seconds": self._policy.focus_window_seconds,
                "focus_streak_seconds": round(streak, 6),
                "max_focus_streak_seconds": agent_spec.max_focus_seconds,
                "reason": ",".join(reasons),
                "trigger": "focus_setpoint_overshoot",
            },
        )

    def _record_call(
        self,
        step: _StepState,
        *,
        kind: str,
        prompt_system: str,
        prompt_user: str,
        result: LLMCallResult,
        validation_error: str | None = None,
    ) -> None:
        step.call_log.append(
            {
                "kind": kind,
                "at": self._now(),
                "prompt_system": prompt_system,
                "prompt_user": prompt_user,
                "raw_response": result.text,
                "usage": _usage_as_dict(result.usage),
                "validation_error": validation_error,
            }
        )

    def _handle_lease_result(
        self, lease: _Lease, result: LLMCallResult, now: float
    ) -> None:
        task = self._tasks[lease.work_id]
        step = task.steps[lease.step_id]
        agent = self._agents[lease.agent_id]
        spec = self._spec(lease.step_id)
        assert self._policy is not None

        if lease.kind == "compress":
            prompt_system = step.compression_prompt_system
            prompt_user = step.compression_prompt_user
        else:
            prompt_system = step.prompt_system
            prompt_user = step.prompt_user
        self._record_call(
            step,
            kind=lease.kind,
            prompt_system=prompt_system,
            prompt_user=prompt_user,
            result=result,
        )
        if lease.kind == "compress":
            step.compression_calls += 1
            _accumulate_usage(step.compression_usage, result.usage)
        else:
            step.infer_calls += 1
            _accumulate_usage(step.infer_usage, result.usage)
            # Actual provider usage feeds the estimator before the next
            # admission decision. Upward corrections apply immediately. The
            # temporal-only baseline has no attention controller state, so it
            # only records raw usage for post-hoc metrics.
            if (
                self._policy.controller_mode == "homeostatic"
                and result.usage.prompt_tokens > 0
                and lease.estimated_prompt_tokens > 0
            ):
                sample = result.usage.prompt_tokens / lease.estimated_prompt_tokens
                self._calibration_ratio = update_calibration_ratio(
                    self._calibration_ratio,
                    sample,
                    self._policy.calibration_alpha,
                )
                agent.calibration_ratio = update_calibration_ratio(
                    agent.calibration_ratio,
                    sample,
                    self._policy.calibration_alpha,
                )
                agent.calibration_samples += 1
                self._calibration_samples += 1

        stale_reason = self._stale_reason(lease, task, step, agent)
        if stale_reason is not None:
            self._handle_discarded_lease(lease, stale_reason, now)
            return

        if lease.kind == "infer":
            step.actual_prompt_tokens = result.usage.prompt_tokens
            step.actual_pressure = (
                result.usage.prompt_tokens / max(1, step.attention_budget_tokens)
            )
            agent.last_pressure = step.actual_pressure
            if step.actual_pressure > self._policy.context_pressure_hard_high:
                step.pressure_overshoot = True
                agent.pressure_overshoots += 1
                self._record(
                    "pressure_overshoot",
                    "system",
                    "attention-org",
                    work_id=lease.work_id,
                    step_id=lease.step_id,
                    lease_id=lease.lease_id,
                    data={
                        "agent_id": lease.agent_id,
                        "actual_prompt_tokens": result.usage.prompt_tokens,
                        "estimated_prompt_tokens": lease.estimated_prompt_tokens,
                        "attention_budget_tokens": step.attention_budget_tokens,
                        "actual_pressure": round(step.actual_pressure, 6),
                        "predicted_pressure": round(lease.predicted_pressure, 6),
                        "estimated_pressure": round(lease.estimate_pressure, 6),
                        "hard_high": self._policy.context_pressure_hard_high,
                        "calibration_sample": round(
                            result.usage.prompt_tokens
                            / max(1, lease.estimated_prompt_tokens),
                            6,
                        ),
                        "calibration_ratio_after": round(self._calibration_ratio, 6),
                        "action": "future admission uses upward-corrected calibration",
                    },
                )

        if lease.kind == "compress":
            self._finish_compression(task, step, agent, lease, result, now)
        else:
            self._finish_inference(task, step, agent, lease, result, spec, now)

    def _handle_compression_failure(
        self,
        task: _TaskState,
        step: _StepState,
        agent: _AgentState,
        lease: _Lease,
        error: str,
        now: float,
        *,
        source: str,
    ) -> None:
        """Compression is an optimization: requeue instead of failing the task."""

        assert self._policy is not None
        max_attempts = max(0, int(self._policy.max_compression_attempts))
        step.compression_attempts = min(step.compression_attempts + 1, max_attempts)
        self._record(
            "compression_failed",
            "agent",
            lease.agent_id,
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={
                "error": error,
                "source": source,
                "compression_attempts": step.compression_attempts,
                "max_compression_attempts": max_attempts,
                "estimated_pressure": round(lease.estimate_pressure, 6),
                "predicted_pressure": round(lease.predicted_pressure, 6),
            },
        )
        step.status = "ready"
        step.lease_id = None
        self._close_lease(agent, lease, "completed", now, f"compression_{source}_failed")
        if lease.predicted_pressure > self._policy.context_pressure_hard_high:
            self._block_task(
                task,
                step,
                (
                    f"compression failed ({source}) and predicted context "
                    f"pressure {lease.predicted_pressure:.3f} exceeds hard limit "
                    f"{self._policy.context_pressure_hard_high:.3f}: {error}"
                ),
                now,
            )

    def _finish_compression(
        self,
        task: _TaskState,
        step: _StepState,
        agent: _AgentState,
        lease: _Lease,
        result: LLMCallResult,
        now: float,
    ) -> None:
        assert self._policy is not None
        finish_reason = (result.usage.finish_reason or "").strip().lower()
        if finish_reason and finish_reason not in {"stop", "end_turn"}:
            self._handle_compression_failure(
                task,
                step,
                agent,
                lease,
                f"compression model stopped with finish_reason={result.usage.finish_reason!r}",
                now,
                source="truncated",
            )
            return
        try:
            compressed = parse_compressed_context(result.text)
        except Exception as exc:  # noqa: BLE001 - model output is untrusted
            self._handle_compression_failure(
                task, step, agent, lease, str(exc), now, source="parse"
            )
            return

        before_tokens = step.estimated_prompt_tokens
        before_pressure = step.estimated_pressure
        spec = self._spec(step.step_id)
        before_predicted = self._predicted_pressure(step, spec.role)
        compression_call_tokens = (
            result.usage.prompt_tokens + result.usage.completion_tokens
        )
        step.compression_attempts += 1
        step.last_validation_error = None
        # Keep an exact, deterministic answer reference block after the lossy
        # summary. Downstream evidence can then cite `<step_id> answer: <value>`
        # with `source=<step_id>`, which the strict grounder accepts even though
        # the free-text handoff blocks were replaced by a summary.
        anchors: list[str] = []
        if "answer" in spec.upstream_fields:
            for dep_id in spec.depends_on:
                dep = task.steps.get(dep_id)
                if dep is not None and dep.output is not None and dep.output.answer is not None:
                    anchor = f"{dep_id} answer: {dep.output.answer}"
                    # The compressor is required to preserve these references;
                    # append only the ones it dropped, so we do not pay for a
                    # duplicate answer block and compression stays worthwhile.
                    if anchor not in compressed:
                        anchors.append(anchor)
        if anchors:
            compressed = (
                compressed.rstrip()
                + "\n\nANSWER REFERENCES (verbatim; for each, set source=<step id> and "
                + "quote=<reference>, e.g. source 'federal_criminal', quote "
                + "'federal_criminal answer: clean'):\n"
                + "\n".join(f"- {anchor}" for anchor in anchors)
            )
        step.compressed_text = compressed
        step.status = "ready"
        step.lease_id = None
        self._close_lease(agent, lease, "completed", now)
        self._ensure_prompt(task, step)
        after_tokens = step.estimated_prompt_tokens
        after_pressure = step.estimated_pressure
        after_predicted = self._predicted_pressure(step, spec.role)
        target_tokens_saved = before_tokens - after_tokens
        net_token_delta_estimate = (
            after_tokens + compression_call_tokens - before_tokens
        )
        if not compression_saved_enough(
            before_tokens=before_tokens,
            after_tokens=after_tokens,
            attention_budget_tokens=step.attention_budget_tokens,
        ):
            step.compressed_text = None
            self._ensure_prompt(task, step)
            self._record(
                "context_compression_rejected",
                "system",
                "attention-org",
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={
                    "agent_id": lease.agent_id,
                    "before_estimated_prompt_tokens": before_tokens,
                    "after_estimated_prompt_tokens": after_tokens,
                    "before_estimated_pressure": round(before_pressure, 6),
                    "after_estimated_pressure": round(after_pressure, 6),
                    "before_predicted_pressure": round(before_predicted, 6),
                    "after_predicted_pressure": round(after_predicted, 6),
                    "estimated_target_tokens_saved": target_tokens_saved,
                    "compression_prompt_tokens": result.usage.prompt_tokens,
                    "compression_completion_tokens": result.usage.completion_tokens,
                    "net_token_delta_estimate": net_token_delta_estimate,
                    "reason": "compression did not save enough prompt budget",
                },
            )
            return
        self._compression_actions += 1
        self._record(
            "context_compressed",
            "agent",
            lease.agent_id,
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={
                "before_estimated_prompt_tokens": before_tokens,
                "after_estimated_prompt_tokens": after_tokens,
                "before_estimated_pressure": round(before_pressure, 6),
                "after_estimated_pressure": round(after_pressure, 6),
                "before_predicted_pressure": round(before_predicted, 6),
                "after_predicted_pressure": round(after_predicted, 6),
                "estimated_target_tokens_saved": target_tokens_saved,
                "compression_prompt_tokens": result.usage.prompt_tokens,
                "compression_completion_tokens": result.usage.completion_tokens,
                "compression_call_tokens": compression_call_tokens,
                "net_token_delta_estimate": net_token_delta_estimate,
                "compression_attempts": step.compression_attempts,
                "trigger_quality_stress": round(self._quality_stress, 6),
                "trigger_threshold": round(self._compression_threshold(), 6),
                "note": (
                    "compression targets peak context pressure; net_token_delta_estimate "
                    "includes the compression call and may be positive"
                ),
            },
        )

    def _needs_approval(self, spec: StepSpec) -> bool:
        """A step waits for a human if it is a mid-workflow gate or a gated final."""

        assert self._plan is not None and self._policy is not None
        return bool(
            spec.requires_approval
            or (
                spec.id == self._plan.final_step_id
                and self._policy.require_human_approval
            )
        )

    def _finish_inference(
        self,
        task: _TaskState,
        step: _StepState,
        agent: _AgentState,
        lease: _Lease,
        result: LLMCallResult,
        spec: StepSpec,
        now: float,
    ) -> None:
        assert self._policy is not None
        try:
            finish_reason = (result.usage.finish_reason or "").strip().lower()
            if finish_reason and finish_reason not in {"stop", "end_turn"}:
                raise OutputValidationError(
                    "truncated",
                    f"model stopped with finish_reason={result.usage.finish_reason!r}; "
                    "output may be incomplete",
                )
            output = parse_step_output(result.text, spec)
            upstream_handoffs = {
                dep_id: task.steps[dep_id].output
                for dep_id in spec.depends_on
                if task.steps[dep_id].output is not None
            }
            grounded_count = validate_output_grounding(
                output,
                step=spec,
                work_order=task.work_order,
                upstream_handoffs=upstream_handoffs,
                effective_upstream_fields=self._effective_upstream_fields(step),
            )
            validate_postcondition(
                output,
                step=spec,
                work_order=task.work_order,
                upstream_handoffs=upstream_handoffs,
            )
            if (
                self._policy.min_answer_confidence > 0
                and output.answer
                and not output.blocked_reason
                and output.confidence < self._policy.min_answer_confidence
            ):
                raise OutputValidationError(
                    "confidence",
                    f"answer confidence {output.confidence:.3f} is below the configured "
                    f"minimum {self._policy.min_answer_confidence:.3f}",
                )
            self._evidence_items_grounded += grounded_count
        except Exception as exc:  # noqa: BLE001 - model output is untrusted
            error_code = getattr(exc, "code", "validation")
            error = str(exc)
            if not isinstance(exc, OutputValidationError):
                error = f"[validation] {error}"
            step.validation_attempts += 1
            step.last_validation_error = error
            step.raw_output = result.text
            if step.call_log and step.call_log[-1].get("kind") == "infer":
                step.call_log[-1]["validation_error"] = error
            self._validation_failures_total += 1
            self._record_inference_outcome(
                valid=False, now=now, trigger=f"validation_failed:{error_code}"
            )
            self._record(
                "validation_failed",
                "agent",
                lease.agent_id,
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={
                    "error": error,
                    "error_code": error_code,
                    "validation_attempt": step.validation_attempts,
                    "max_validation_attempts": self._policy.max_validation_attempts,
                    "quality_guard_active": self._quality_guard_active,
                    "quality_stress": round(self._quality_stress, 6),
                },
            )
            step.status = "ready"
            step.lease_id = None
            # The validation failure is a successful call with unusable output.
            self._close_lease(agent, lease, "completed", now, "validation_failed")
            if step.validation_attempts >= self._policy.max_validation_attempts:
                self._fail_task(task, step, f"validation failed: {error}", now)
            else:
                self._ensure_prompt(task, step)
                self._record(
                    "step_requeued",
                    "system",
                    "attention-org",
                    work_id=lease.work_id,
                    step_id=lease.step_id,
                    data={
                        "reason": "validation_failed",
                        "error_code": error_code,
                        "validation_attempt": step.validation_attempts,
                    },
                )
            return

        self._record_inference_outcome(
            valid=True, now=now, trigger="validation_passed"
        )
        step.output = output
        step.raw_output = result.text
        if output.blocked_reason and not spec.block_on_blocked_reason:
            self._record(
                "blocked_reason_ignored",
                "system",
                "attention-org",
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={
                    "agent_id": lease.agent_id,
                    "blocked_reason": output.blocked_reason,
                    "confidence": output.confidence,
                    "note": "step is configured block_on_blocked_reason=false; downstream steps continue",
                },
            )
        if output.blocked_reason and spec.block_on_blocked_reason:
            step.status = "blocked"
            step.error = output.blocked_reason
            step.finished_at = now
            step.lease_id = None
            self._record(
                "step_blocked",
                "agent",
                lease.agent_id,
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={"reason": output.blocked_reason, "confidence": output.confidence},
            )
            self._close_lease(agent, lease, "completed", now)
            self._terminate_task(
                task, "blocked", output.blocked_reason, now, keep_step_id=spec.id
            )
            return

        if self._needs_approval(spec):
            step.status = "awaiting_approval"
            step.finished_at = now
            step.lease_id = None
            task.status = "awaiting_approval"
            self._record(
                "step_output_ready",
                "agent",
                lease.agent_id,
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={
                    "answer": output.answer,
                    "summary": output.summary,
                    "confidence": output.confidence,
                },
            )
            self._close_lease(agent, lease, "completed", now)
            self._request_approval(task, step, now)
            return

        step.status = "done"
        step.finished_at = now
        step.lease_id = None
        self._record(
            "step_completed",
            "agent",
            lease.agent_id,
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={
                "answer": output.answer,
                "summary": output.summary,
                "confidence": output.confidence,
                "evidence_count": len(output.evidence),
                "estimated_pressure": step.estimated_pressure,
                "actual_pressure": step.actual_pressure,
            },
        )
        self._close_lease(agent, lease, "completed", now)
        if spec.id == self._plan.final_step_id:  # type: ignore[union-attr]
            self._complete_task(task, output.answer, now)
        else:
            self._activate_downstream(task, now)

    def _handle_lease_failure(
        self, lease: _Lease, exc: Exception, now: float
    ) -> None:
        task = self._tasks[lease.work_id]
        step = task.steps[lease.step_id]
        agent = self._agents[lease.agent_id]
        spec = self._spec(lease.step_id)
        error = _failure_text(exc)
        stale_reason = self._stale_reason(lease, task, step, agent)
        if stale_reason is not None:
            self._record(
                "lease_error_discarded",
                "system",
                "attention-org",
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={
                    "agent_id": lease.agent_id,
                    "kind": lease.kind,
                    "reason": error,
                    "stale_reason": stale_reason,
                    "task_status": task.status,
                    "lease_status": lease.status,
                },
            )
            if step.status in {"running", "compressing"} and task.status not in _TERMINAL_TASK_STATUSES:
                step.status = "ready"
                step.lease_id = None
                self._record(
                    "step_requeued",
                    "system",
                    "attention-org",
                    work_id=lease.work_id,
                    step_id=lease.step_id,
                    data={"reason": f"lease error discarded: {stale_reason}"},
                )
            closed_status = lease.status if lease.status != "active" else "stale"
            self._close_lease(agent, lease, closed_status, now, error)
            return

        if lease.kind == "compress":
            # Compression is optional; a failed compression must never fail
            # the task. The step returns to ready (or blocks if too large).
            self._handle_compression_failure(
                task, step, agent, lease, error, now, source="activity"
            )
            return

        self._inference_failures_total += 1
        self._record_inference_outcome(
            valid=False, now=now, trigger="inference_activity_failed"
        )
        self._record(
            "lease_failed",
            "system",
            "attention-org",
            work_id=lease.work_id,
            step_id=lease.step_id,
            lease_id=lease.lease_id,
            data={
                "agent_id": lease.agent_id,
                "kind": lease.kind,
                "error": error,
                "quality_guard_active": self._quality_guard_active,
                "quality_stress": round(self._quality_stress, 6),
            },
        )
        step.status = "failed"
        step.error = error
        step.finished_at = now
        step.lease_id = None
        self._close_lease(agent, lease, "failed", now, error)
        self._terminate_task(task, "failed", error, now, keep_step_id=spec.id)

    # ------------------------------------------------------------------
    # Task/step transitions
    # ------------------------------------------------------------------
    def _deps_ready(self, task: _TaskState, spec: StepSpec) -> bool:
        """Dependencies are satisfied by completed or condition-skipped steps."""

        return all(
            task.steps[dep].status in {"done", "skipped"} for dep in spec.depends_on
        )

    def _condition_holds(self, task: _TaskState, spec: StepSpec) -> bool:
        """Evaluate deterministic run_if conditions against ancestor answers."""

        for condition in spec.run_if:
            ref = condition["step"]
            dep = task.steps.get(ref)
            if dep is None or dep.status != "done" or dep.output is None:
                return False
            answer = dep.output.answer
            allowed = {value.casefold() for value in condition["answer_in"]}
            if answer is None or answer.casefold() not in allowed:
                return False
        return True

    def _skip_step(
        self,
        task: _TaskState,
        step: _StepState,
        spec: StepSpec,
        now: float,
    ) -> None:
        step.status = "skipped"
        step.finished_at = now
        step.lease_id = None
        self._record(
            "step_skipped",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            data={
                "reason": "run_if_false",
                "run_if": spec.run_if,
                "answers": {
                    condition["step"]: (
                        task.steps[condition["step"]].output.answer
                        if task.steps[condition["step"]].output is not None
                        else None
                    )
                    for condition in spec.run_if
                },
            },
        )
        self._bump()

    def _activate_downstream(self, task: _TaskState, now: float) -> None:
        # Skipping a conditional step can satisfy a downstream dependency, so
        # iterate to a fixed point. Cycles are rejected at plan load.
        changed = True
        while changed:
            changed = False
            for spec in self._plan.steps:  # type: ignore[union-attr]
                step = task.steps[spec.id]
                if step.status != "pending":
                    continue
                if not self._deps_ready(task, spec):
                    continue
                if not self._condition_holds(task, spec):
                    self._skip_step(task, step, spec, now)
                    changed = True
                    continue
                self._make_ready(task, step, now)
                changed = True

    def _complete_task(self, task: _TaskState, answer: str | None, now: float) -> None:
        if task.status in _TERMINAL_TASK_STATUSES:
            return
        task.status = "completed"
        task.final_answer = answer
        task.finished_at = now
        task.paused = False
        self._record(
            "task_completed",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            data={
                "answer": answer,
                "prompt_tokens": self._task_tokens(task)[0],
                "completion_tokens": self._task_tokens(task)[1],
            },
        )

    def _terminate_task(
        self,
        task: _TaskState,
        status: str,
        error: str,
        now: float,
        *,
        keep_step_id: str | None = None,
    ) -> None:
        if task.status in _TERMINAL_TASK_STATUSES:
            return
        task.status = status
        task.error = error
        task.finished_at = now
        task.paused = False
        for spec in self._plan.steps:  # type: ignore[union-attr]
            step = task.steps[spec.id]
            if step.step_id == keep_step_id:
                continue
            if step.status not in _TERMINAL_STEP_STATUSES:
                step.status = "skipped"
                if step.finished_at is None:
                    step.finished_at = now
                self._record(
                    "step_skipped",
                    "system",
                    "attention-org",
                    work_id=task.work_order.work_id,
                    step_id=step.step_id,
                    data={"task_status": status, "reason": error},
                )
        self._record(
            f"task_{status}",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            data={
                "error": error,
                "prompt_tokens": self._task_tokens(task)[0],
                "completion_tokens": self._task_tokens(task)[1],
            },
        )

    def _block_task(
        self, task: _TaskState, step: _StepState, reason: str, now: float
    ) -> None:
        step.status = "blocked"
        step.error = reason
        step.finished_at = now
        step.lease_id = None
        self._record(
            "step_blocked",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            data={
                "reason": reason,
                "estimated_pressure": step.estimated_pressure,
                "attention_budget_tokens": step.attention_budget_tokens,
            },
        )
        self._terminate_task(task, "blocked", reason, now, keep_step_id=step.step_id)

    def _fail_task(
        self, task: _TaskState, step: _StepState, reason: str, now: float
    ) -> None:
        step.status = "failed"
        step.error = reason
        step.finished_at = now
        step.lease_id = None
        self._terminate_task(task, "failed", reason, now, keep_step_id=step.step_id)

    def _request_approval(
        self, task: _TaskState, step: _StepState, now: float
    ) -> None:
        assert self._policy is not None
        self._approval_seq += 1
        approval_id = f"approval-{self._approval_seq:04d}"
        step.approval_id = approval_id
        output = step.output
        timeout_seconds = self._policy.approval_timeout_seconds
        expires_at = now + timeout_seconds if timeout_seconds > 0 else None
        evidence_payload = (
            [
                {"claim": item.claim, "quote": item.quote, "source": item.source}
                for item in output.evidence
            ]
            if output
            else []
        )
        low_confidence = bool(
            output
            and output.answer is not None
            and output.confidence
            < max(0.5, self._policy.min_answer_confidence)
        )
        req = ApprovalRequest(
            approval_id=approval_id,
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            answer=output.answer if output else None,
            summary=output.summary if output else "",
            created_at=now,
            expires_at=expires_at,
            timeout_seconds=timeout_seconds,
            confidence=output.confidence if output else 0.0,
            evidence=evidence_payload,
            open_questions=list(output.open_questions) if output else [],
            low_confidence=low_confidence,
            evidence_count=len(evidence_payload),
        )
        self._approvals[approval_id] = req
        task.status = "awaiting_approval"
        is_final = step.step_id == self._plan.final_step_id  # type: ignore[union-attr]
        self._record(
            "human_notification",
            "system",
            "attention-org",
            work_id=task.work_order.work_id,
            step_id=step.step_id,
            data={
                "approval_id": approval_id,
                "answer": req.answer,
                "summary": req.summary,
                "reason": (
                    "final output requires human approval"
                    if is_final
                    else "step requires human approval before downstream work"
                ),
                "expires_at": expires_at,
                "timeout_seconds": timeout_seconds,
                "durable_timer": expires_at is not None,
                "confidence": round(req.confidence, 6),
                "low_confidence": req.low_confidence,
                "evidence_count": req.evidence_count,
                "open_questions": req.open_questions,
                "context_available_via": "get_pending_approvals",
            },
        )

    def _decide_approval(
        self,
        approval_id: str | None,
        approved: bool,
        note: str | None,
        actor: str,
        *,
        expired: bool = False,
    ) -> None:
        if not self._initialized:
            return
        now = self._now()
        req = self._approvals.get(approval_id) if approval_id else None
        if req is None or req.status != "pending":
            self._record(
                "human_signal_ignored",
                "human",
                actor,
                data={
                    "signal": "human_approval",
                    "reason": "unknown_or_non_pending_approval",
                    "approval_id": approval_id,
                    "expired_attempt": expired,
                },
            )
            self._bump()
            return
        task = self._tasks[req.work_id]
        step = task.steps[req.step_id]
        late_signal_actor: str | None = None
        if (
            not expired
            and req.expires_at is not None
            and now >= req.expires_at
        ):
            # A human signal can race the expiry timer. Deadline semantics win:
            # never accept a decision at or after expires_at, even if the
            # periodic expiry tick has not run yet.
            late_signal_actor = actor
            actor = "system"
            expired = True
            note = "approval deadline passed before the human signal was processed"
        if expired:
            req.status = "expired"
            req.decision_note = note or "approval timed out"
            req.decided_at = now
            req.decided_by = actor
            self._record(
                "approval_expired",
                "system",
                "attention-org",
                work_id=req.work_id,
                step_id=req.step_id,
                data={
                    "approval_id": req.approval_id,
                    "timeout_seconds": req.timeout_seconds,
                    "expires_at": req.expires_at,
                    "expired_at": now,
                    "answer": req.answer,
                    "summary": req.summary,
                    "reason": "durable approval timer elapsed without a human decision",
                    "late_signal_actor": late_signal_actor,
                    "late_signal_received_at": now if late_signal_actor else None,
                },
            )
            step.status = "expired"
            step.error = "approval timed out"
            step.finished_at = now
            self._terminate_task(
                task,
                "expired",
                "approval timed out",
                now,
                keep_step_id=req.step_id,
            )
            self._bump()
            return
        req.status = "approved" if approved else "rejected"
        req.decision_note = note
        req.decided_at = now
        req.decided_by = actor
        self._record(
            "human_approval",
            "human",
            actor,
            work_id=req.work_id,
            step_id=req.step_id,
            data={
                "approval_id": req.approval_id,
                "approved": approved,
                "note": note,
                "answer": req.answer,
                "expires_at": req.expires_at,
                "decided_before_timeout": (
                    req.expires_at is None or now < req.expires_at
                ),
            },
        )
        is_final = req.step_id == self._plan.final_step_id  # type: ignore[union-attr]
        if approved:
            step.status = "done"
            if step.finished_at is None:
                step.finished_at = now
            self._record(
                "step_completed",
                "system",
                "attention-org",
                work_id=req.work_id,
                step_id=req.step_id,
                data={
                    "answer": req.answer,
                    "summary": req.summary,
                    "approved_by": actor,
                    "approval_gate": "final" if is_final else "mid_workflow",
                },
            )
            if is_final:
                self._complete_task(task, req.answer, now)
            else:
                # Mid-workflow gate approved: release downstream work.
                task.status = "active"
                self._activate_downstream(task, now)
        else:
            step.status = "rejected"
            error = (
                "rejected by human"
                if is_final
                else f"rejected by human at gate {req.step_id}"
            )
            step.error = error
            step.finished_at = now
            self._terminate_task(task, "rejected", error, now, keep_step_id=req.step_id)
        self._bump()

    # ------------------------------------------------------------------
    # Human signals
    # ------------------------------------------------------------------
    def _human_signal_actor(self, payload: Any) -> str:
        if not isinstance(payload, dict):
            return "human"
        actor = payload.get("actor")
        if isinstance(actor, str) and actor.strip():
            return actor.strip()[:_HUMAN_SIGNAL_ACTOR_MAX_CHARS]
        return "human"

    def _human_signal_payload_rejection(self, payload: Any) -> str | None:
        if not isinstance(payload, dict):
            return "payload_must_be_object"
        try:
            encoded = json.dumps(
                payload, ensure_ascii=False, separators=(",", ":"), default=str
            )
        except Exception:  # noqa: BLE001 - untrusted signal content
            return "payload_not_serializable"
        if len(encoded.encode("utf-8")) > _HUMAN_SIGNAL_MAX_PAYLOAD_BYTES:
            return "payload_too_large"
        return None

    def _ignore_human_signal(
        self,
        signal_name: str,
        actor: str,
        reason: str,
        payload: Any,
        *,
        work_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        data: dict[str, Any] = {
            "signal": signal_name,
            "reason": reason,
            "actor": actor,
            "payload_type": type(payload).__name__,
        }
        if details:
            data.update(details)
        try:
            self._record(
                "human_signal_ignored",
                "human",
                actor,
                work_id=work_id,
                data=data,
            )
        except Exception:  # noqa: BLE001 - ignore logging failures inside signals
            pass
        finally:
            self._bump()

    def _dispatch_human_signal(
        self,
        signal_name: str,
        payload: Any,
        handler: Callable[[dict[str, Any]], None],
    ) -> None:
        """Defensive boundary: malformed human signals must never raise."""

        if not self._initialized:
            return
        try:
            rejection = self._human_signal_payload_rejection(payload)
            if rejection is not None:
                self._ignore_human_signal(
                    signal_name, self._human_signal_actor(payload), rejection, payload
                )
                return
            handler(payload)
        except Exception as exc:  # noqa: BLE001 - never wedge the workflow task
            actor = "human"
            try:
                actor = self._human_signal_actor(payload)
            except Exception:  # noqa: BLE001
                pass
            self._ignore_human_signal(
                signal_name,
                actor,
                f"handler_error:{type(exc).__name__}",
                payload,
                details={"error": str(exc)[:300]},
            )

    def _handle_human_approval(self, payload: dict[str, Any]) -> None:
        actor = self._human_signal_actor(payload)
        approved = payload.get("approved")
        note_raw = payload.get("note")
        note = str(note_raw) if note_raw is not None else None
        if not isinstance(approved, bool):
            self._ignore_human_signal(
                "human_approval", actor, "approved_must_be_boolean", payload
            )
            return
        approval_id = payload.get("approval_id")
        if not isinstance(approval_id, str) or not approval_id:
            work_id = payload.get("work_id")
            matches = [
                req
                for req in self._approvals.values()
                if req.status == "pending" and req.work_id == work_id
            ]
            approval_id = matches[0].approval_id if len(matches) == 1 else None
        self._decide_approval(approval_id, approved, note, actor)

    def _handle_human_interrupt(self, payload: dict[str, Any]) -> None:
        actor = self._human_signal_actor(payload)
        work_id = payload.get("work_id")
        reason = str(payload.get("reason") or "human interrupt")
        if not isinstance(work_id, str) or work_id not in self._tasks:
            self._ignore_human_signal(
                "human_interrupt",
                actor,
                "unknown_work_id",
                payload,
                details={"work_id": work_id if isinstance(work_id, str) else None},
            )
            return
        task = self._tasks[work_id]
        if task.status in _TERMINAL_TASK_STATUSES:
            self._ignore_human_signal(
                "human_interrupt",
                actor,
                f"task_status={task.status}",
                payload,
                work_id=work_id,
                details={"work_id": work_id},
            )
            return
        now = self._now()
        task.paused = True
        task.pause_epoch += 1
        self._record(
            "human_interrupt",
            "human",
            actor,
            work_id=work_id,
            data={
                "reason": reason,
                "paused": True,
                "pause_epoch": task.pause_epoch,
            },
        )
        for agent in sorted(self._agents.values(), key=lambda a: a.agent_id):
            lease = agent.active_lease
            if lease is None or lease.work_id != work_id or lease.status != "active":
                continue
            lease.status = "revoked"
            lease.revoke_reason = reason
            self._fence_epochs[agent.agent_id] += 1
            agent.interrupt_count += 1
            self._record(
                "lease_revoked",
                "system",
                "attention-org",
                work_id=lease.work_id,
                step_id=lease.step_id,
                lease_id=lease.lease_id,
                data={
                    "agent_id": agent.agent_id,
                    "reason": reason,
                    "actor": actor,
                    "safe_point": "after_current_model_call",
                    "new_fencing_epoch": self._fence_epochs[agent.agent_id],
                },
            )
        self._bump()

    def _handle_human_resume(self, payload: dict[str, Any]) -> None:
        actor = self._human_signal_actor(payload)
        work_id = payload.get("work_id")
        if not isinstance(work_id, str) or work_id not in self._tasks:
            self._ignore_human_signal(
                "human_resume",
                actor,
                "unknown_work_id",
                payload,
                details={"work_id": work_id if isinstance(work_id, str) else None},
            )
            return
        task = self._tasks[work_id]
        if task.status in _TERMINAL_TASK_STATUSES:
            self._ignore_human_signal(
                "human_resume",
                actor,
                f"task_status={task.status}",
                payload,
                work_id=work_id,
                details={"work_id": work_id},
            )
            return
        if not task.paused:
            self._ignore_human_signal(
                "human_resume",
                actor,
                "task_not_paused",
                payload,
                work_id=work_id,
                details={"work_id": work_id, "pause_epoch": task.pause_epoch},
            )
            return
        pause_epoch = payload.get("pause_epoch")
        if pause_epoch is None:
            self._ignore_human_signal(
                "human_resume",
                actor,
                "missing_pause_epoch",
                payload,
                work_id=work_id,
                details={"work_id": work_id, "current_pause_epoch": task.pause_epoch},
            )
            return
        if isinstance(pause_epoch, bool) or not isinstance(pause_epoch, int):
            self._ignore_human_signal(
                "human_resume",
                actor,
                "pause_epoch_must_be_integer",
                payload,
                work_id=work_id,
                details={"work_id": work_id},
            )
            return
        if pause_epoch != task.pause_epoch:
            self._ignore_human_signal(
                "human_resume",
                actor,
                "stale_pause_epoch",
                payload,
                work_id=work_id,
                details={
                    "work_id": work_id,
                    "received_pause_epoch": pause_epoch,
                    "current_pause_epoch": task.pause_epoch,
                },
            )
            return
        task.paused = False
        self._record(
            "human_resume",
            "human",
            actor,
            work_id=work_id,
            data={
                "note": payload.get("note"),
                "pause_epoch": task.pause_epoch,
                "pause_epoch_verified": True,
            },
        )
        self._bump()

    def _handle_human_note(self, payload: dict[str, Any]) -> None:
        actor = self._human_signal_actor(payload)
        work_id = payload.get("work_id")
        if work_id is not None and not isinstance(work_id, str):
            self._ignore_human_signal(
                "human_note",
                actor,
                "work_id_must_be_string",
                payload,
                details={"work_id_type": type(work_id).__name__},
            )
            return
        if isinstance(work_id, str) and work_id not in self._tasks:
            self._ignore_human_signal(
                "human_note",
                actor,
                "unknown_work_id",
                payload,
                details={"work_id": work_id},
            )
            return
        text = payload.get("text")
        if not isinstance(text, str) or not text.strip():
            self._ignore_human_signal(
                "human_note",
                actor,
                "text_must_be_non_empty_string",
                payload,
                work_id=work_id if isinstance(work_id, str) else None,
                details={"text_type": type(text).__name__},
            )
            return
        if len(text) > 4_000:
            self._ignore_human_signal(
                "human_note",
                actor,
                "text_too_large",
                payload,
                work_id=work_id if isinstance(work_id, str) else None,
                details={"text_chars": len(text), "max_chars": 4_000},
            )
            return
        record_work_id = work_id if isinstance(work_id, str) else None
        self._record(
            "human_note",
            "human",
            actor,
            work_id=record_work_id,
            data={"text": text.strip(), "received_at": self._now()},
        )
        self._bump()

    @workflow.signal(name="human_approval")
    def human_approval(self, payload: Any = None) -> None:
        self._dispatch_human_signal(
            "human_approval", payload, self._handle_human_approval
        )

    @workflow.signal(name="human_interrupt")
    def human_interrupt(self, payload: Any = None) -> None:
        self._dispatch_human_signal(
            "human_interrupt", payload, self._handle_human_interrupt
        )

    @workflow.signal(name="human_resume")
    def human_resume(self, payload: Any = None) -> None:
        self._dispatch_human_signal("human_resume", payload, self._handle_human_resume)

    @workflow.signal(name="human_note")
    def human_note(self, payload: Any = None) -> None:
        self._dispatch_human_signal("human_note", payload, self._handle_human_note)

    # ------------------------------------------------------------------
    # Queries (read-only)
    # ------------------------------------------------------------------
    @workflow.query
    def get_status(self) -> dict[str, Any]:
        if not self._initialized:
            return {"initialized": False}
        task_view: dict[str, Any] = {}
        for work_id, task in self._tasks.items():
            task_view[work_id] = {
                "status": task.status,
                "paused": task.paused,
                "pause_epoch": task.pause_epoch,
                "priority": task.work_order.priority,
                "value": task.work_order.value,
                "steps": {sid: s.status for sid, s in task.steps.items()},
                "step_details": {
                    sid: {
                        "status": s.status,
                        "lease_id": s.lease_id,
                        "estimated_prompt_tokens": s.estimated_prompt_tokens,
                        "estimated_pressure": s.estimated_pressure,
                        "predicted_pressure": self._predicted_pressure(
                            s, self._spec(sid).role
                        ),
                        "actual_prompt_tokens": s.actual_prompt_tokens,
                        "actual_pressure": s.actual_pressure,
                        "upstream_tokens": s.upstream_tokens,
                        "validation_attempts": s.validation_attempts,
                        "compression_attempts": s.compression_attempts,
                        "expanded": s.expanded,
                        "pressure_overshoot": s.pressure_overshoot,
                    }
                    for sid, s in task.steps.items()
                },
                "answer": task.final_answer,
                "error": task.error,
            }
        agent_view: dict[str, Any] = {}
        for agent_id, agent in self._agents.items():
            agent_view[agent_id] = {
                "active_lease_id": agent.active_lease.lease_id if agent.active_lease else None,
                "active_kind": agent.active_lease.kind if agent.active_lease else None,
                "cooldown_until": agent.cooldown_until,
                "focus_fraction": self._focus_fraction(agent, self._last_time),
                "switch_count": agent.switch_count,
                "interrupt_count": agent.interrupt_count,
                "lease_count": agent.lease_count,
                "calibration_ratio": agent.calibration_ratio,
                "calibration_samples": agent.calibration_samples,
                "pressure_overshoots": agent.pressure_overshoots,
            }
        pending = [
            req.approval_id
            for req in self._approvals.values()
            if req.status == "pending"
        ]
        return {
            "initialized": self._initialized,
            "run_id": self._run_id,
            "workflow_id": self._workflow_id,
            "started_at": self._started_at,
            "last_time": self._last_time,
            "tasks": task_view,
            "agents": agent_view,
            "pending_approvals": pending,
            "ledger_count": len(self._ledger),
            "event_version": self._event_version,
            "controller": {
                "mode": self._policy.controller_mode if self._policy else None,
                "calibration_ratio": self._calibration_ratio,
                "calibration_samples": self._calibration_samples,
                "quality_stress": self._quality_stress,
                "quality_guard_active": self._quality_guard_active,
                "recent_inference_outcomes": list(self._recent_inference_outcomes),
                "budget_pressure": self._budget_pressure,
                "budget_stress": self._budget_stress,
                "budget_band": self._budget_band,
                "effective_concurrency_limit": self._last_effective_limit,
            },
        }

    @workflow.query
    def get_ledger(self) -> list[dict[str, Any]]:
        return [asdict(event) for event in self._ledger]

    @workflow.query
    def get_pending_approvals(self) -> list[dict[str, Any]]:
        return [
            asdict(req) for req in self._approvals.values() if req.status == "pending"
        ]

    @workflow.query
    def get_task_result(self, work_id: str) -> dict[str, Any] | None:
        task = self._tasks.get(work_id)
        if task is None:
            return None
        return {
            "work_id": work_id,
            "status": task.status,
            "paused": task.paused,
            "answer": task.final_answer,
            "error": task.error,
            "step_statuses": {sid: s.status for sid, s in task.steps.items()},
        }

    # ------------------------------------------------------------------
    # Projection and artifacts
    # ------------------------------------------------------------------
    def _task_tokens(self, task: _TaskState) -> tuple[int, int]:
        prompt = 0
        completion = 0
        for step in task.steps.values():
            prompt += step.infer_usage.prompt_tokens + step.compression_usage.prompt_tokens
            completion += (
                step.infer_usage.completion_tokens + step.compression_usage.completion_tokens
            )
        return prompt, completion

    def _step_artifact(self, task: _TaskState, step: _StepState) -> dict[str, Any]:
        spec = self._spec(step.step_id)
        return {
            "run_id": self._run_id,
            "work_id": task.work_order.work_id,
            "step_id": step.step_id,
            "role": spec.role,
            "status": step.status,
            "first_ready_at": step.first_ready_at,
            "started_at": step.started_at,
            "finished_at": step.finished_at,
            "attention_budget_tokens": step.attention_budget_tokens,
            "estimated_prompt_tokens": step.estimated_prompt_tokens,
            "estimated_pressure": step.estimated_pressure,
            "predicted_pressure": self._predicted_pressure(step, spec.role),
            "upstream_tokens": step.upstream_tokens,
            "actual_prompt_tokens": step.actual_prompt_tokens,
            "actual_pressure": step.actual_pressure,
            "pressure_overshoot": step.pressure_overshoot,
            "expanded": step.expanded,
            "expansion_checked": step.expansion_checked,
            "effective_upstream_fields": self._effective_upstream_fields(step),
            "compression_estimated_prompt_tokens": step.compression_estimated_prompt_tokens,
            "validation_attempts": step.validation_attempts,
            "last_validation_error": step.last_validation_error,
            "compression_attempts": step.compression_attempts,
            "infer_calls": step.infer_calls,
            "compression_calls": step.compression_calls,
            "output": render_step_output_for_artifact(step.output) if step.output else None,
            "evidence_count": len(step.output.evidence) if step.output else 0,
            "error": step.error,
            "approval_id": step.approval_id,
            "infer_usage": _usage_as_dict(step.infer_usage),
            "compression_usage": _usage_as_dict(step.compression_usage),
            "call_log": step.call_log,
            "source_paragraph_indices": list(spec.paragraph_indices),
            "include_all_paragraphs": spec.include_all_paragraphs,
            "allow_context_expansion": spec.allow_context_expansion,
            "expansion_fields": list(spec.expansion_fields),
        }

    def _metrics(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for event in self._ledger:
            counts[event.kind] = counts.get(event.kind, 0) + 1
        total_prompt, total_completion = 0, 0
        infer_prompt, infer_completion = 0, 0
        compression_prompt, compression_completion = 0, 0
        cache_hit, cache_miss = 0, 0
        for task in self._tasks.values():
            for step in task.steps.values():
                infer_prompt += step.infer_usage.prompt_tokens
                infer_completion += step.infer_usage.completion_tokens
                compression_prompt += step.compression_usage.prompt_tokens
                compression_completion += step.compression_usage.completion_tokens
                cache_hit += (
                    step.infer_usage.prompt_cache_hit_tokens
                    + step.compression_usage.prompt_cache_hit_tokens
                )
                cache_miss += (
                    step.infer_usage.prompt_cache_miss_tokens
                    + step.compression_usage.prompt_cache_miss_tokens
                )
        total_prompt = infer_prompt + compression_prompt
        total_completion = infer_completion + compression_completion
        statuses: dict[str, int] = {}
        for task in self._tasks.values():
            statuses[task.status] = statuses.get(task.status, 0) + 1
        quality_rate, quality_failures, quality_samples = self._quality_window_stats()
        guaranteed_grants = sum(
            1
            for event in self._ledger
            if event.kind == "lease_granted"
            and event.data.get("fairness_guaranteed")
        )
        budget_blocks = sum(
            1
            for event in self._ledger
            if event.kind == "task_blocked"
            and "token budget guard" in str(event.data.get("error", ""))
        )
        loops = {
            "context_pressure": {
                "compression_actions": counts.get("context_compressed", 0),
                "compression_rejections": counts.get(
                    "context_compression_rejected", 0
                ),
                "compression_failures": counts.get("compression_failed", 0),
                "expansion_actions": counts.get("context_expanded", 0),
                "expansion_skips": counts.get("context_expansion_skipped", 0),
                "pressure_overshoots": counts.get("pressure_overshoot", 0),
                "lease_attempt_failures": counts.get("lease_attempt_failed", 0),
                "blocked_reason_ignored": counts.get("blocked_reason_ignored", 0),
                "calibration_samples": self._calibration_samples,
                "calibration_ratio": round(self._calibration_ratio, 6),
                "evidence_items_grounded": self._evidence_items_grounded,
            },
            "focus": {
                "cooldowns": counts.get("cooldown_started", 0),
            },
            "fairness": {
                "guaranteed_grants": guaranteed_grants,
            },
            "concurrency": {
                "limit_changes": counts.get("concurrency_limit_changed", 0),
                "effective_limit": self._last_effective_limit,
            },
            "quality": {
                "guard_engaged_events": counts.get("quality_guard_engaged", 0),
                "guard_released_events": counts.get("quality_guard_released", 0),
                "guard_active": self._quality_guard_active,
                "quality_stress": round(self._quality_stress, 6),
                "validation_failures": counts.get("validation_failed", 0),
                "inference_failures": counts.get("lease_failed", 0),
                "recent_failure_rate": round(quality_rate, 6),
                "recent_failures": quality_failures,
                "recent_samples": quality_samples,
            },
            "budget": {
                "enabled": self._policy.token_budget_tokens > 0
                if self._policy is not None
                else False,
                "token_budget_tokens": self._policy.token_budget_tokens
                if self._policy is not None
                else 0,
                "actual_tokens": total_prompt + total_completion,
                "budget_pressure": round(self._budget_pressure, 6),
                "budget_band": self._budget_band,
                "guard_changes": counts.get("budget_guard_changed", 0),
                "admission_denials": counts.get("budget_admission_denied", 0),
                "blocked_tasks": budget_blocks,
            },
            "human": {
                "events": sum(1 for e in self._ledger if e.actor_type == "human"),
                "notifications": counts.get("human_notification", 0),
                "interrupts": counts.get("human_interrupt", 0),
                "resumes": counts.get("human_resume", 0),
                "approvals": counts.get("human_approval", 0),
                "approval_expiries": counts.get("approval_expired", 0),
            },
        }
        return {
            "schema_version": "attention-org.metrics.v2",
            "task_status_counts": statuses,
            "total_prompt_tokens": total_prompt,
            "total_completion_tokens": total_completion,
            "inference_prompt_tokens": infer_prompt,
            "inference_completion_tokens": infer_completion,
            "compression_prompt_tokens": compression_prompt,
            "compression_completion_tokens": compression_completion,
            "prompt_cache_hit_tokens": cache_hit,
            "prompt_cache_miss_tokens": cache_miss,
            "total_leases": sum(agent.lease_count for agent in self._agents.values()),
            "total_switches": sum(agent.switch_count for agent in self._agents.values()),
            "total_interrupts": sum(agent.interrupt_count for agent in self._agents.values()),
            "total_compression_calls": sum(
                step.compression_calls for task in self._tasks.values() for step in task.steps.values()
            ),
            "total_validation_failures": sum(
                step.validation_attempts for task in self._tasks.values() for step in task.steps.values()
            ),
            "inference_failures": self._inference_failures_total,
            "inference_outcomes_total": self._inference_outcomes_total,
            "evidence_items_grounded": self._evidence_items_grounded,
            "calibration_samples": self._calibration_samples,
            "calibration_ratio": round(self._calibration_ratio, 6),
            "cooldown_events": counts.get("cooldown_started", 0),
            "guaranteed_grants": guaranteed_grants,
            "stale_result_events": counts.get("lease_result_discarded", 0),
            "human_events": sum(1 for e in self._ledger if e.actor_type == "human"),
            "human_notifications": counts.get("human_notification", 0),
            "loops": loops,
            "workflow_event_counts": counts,
        }

    async def _project_and_close(self) -> AttentionOrgResult:
        assert self._plan is not None and self._policy is not None
        task_results: list[TaskResult] = []
        for order in [t.work_order for t in self._tasks.values()]:
            task = self._tasks[order.work_id]
            prompt_tokens, completion_tokens = self._task_tokens(task)
            final_step = task.steps.get(self._plan.final_step_id)
            final_output = final_step.output if final_step else None
            approval_status = next(
                (
                    req.status
                    for req in self._approvals.values()
                    if req.work_id == order.work_id and req.step_id == self._plan.final_step_id
                ),
                None,
            )
            task_results.append(
                TaskResult(
                    work_id=order.work_id,
                    status=task.status,
                    answer=task.final_answer if task.status == "completed" else None,
                    priority=order.priority,
                    value=order.value,
                    started_at=task.started_at,
                    finished_at=task.finished_at or self._finished_at,
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    step_statuses={sid: s.status for sid, s in task.steps.items()},
                    error=task.error,
                    confidence=final_output.confidence if final_output else None,
                    low_confidence=bool(
                        final_output
                        and final_output.confidence
                        < max(0.5, self._policy.min_answer_confidence)
                    )
                    if self._policy is not None
                    else False,
                    approval_status=approval_status,
                )
            )
        status = (
            "completed"
            if all(task.status == "completed" for task in self._tasks.values())
            else "completed_with_errors"
        )
        artifact_dir = self._artifact_root.rstrip("\\/") + "/" + self._run_id
        result = AttentionOrgResult(
            run_id=self._run_id,
            workflow_id=self._workflow_id,
            status=status,
            started_at=self._started_at,
            finished_at=self._finished_at,
            artifact_dir=artifact_dir,
            task_results=task_results,
            ledger_count=len(self._ledger),
            metrics=self._metrics(),
        )
        steps: list[dict[str, Any]] = []
        for task in self._tasks.values():
            for spec in self._plan.steps:
                steps.append(self._step_artifact(task, task.steps[spec.id]))
        metadata = {
            "schema_version": "attention-org.artifacts.v2",
            "quality_standard": {
                "output_contract": "exact-keys, bounded fields, required evidence, explicit low-confidence uncertainty",
                "evidence_grounding": "quote must appear in a visible paragraph or visible upstream evidence; answer must be supported when answer_must_be_supported is set",
                "control_modes": ["static", "homeostatic"],
            },
            "data_classification": {
                "sensitivity": "local-sensitive",
                "contains_raw_prompts": True,
                "contains_model_outputs": True,
                "contains_source_documents": True,
                "public_release": "redact or exclude steps.jsonl/prompts before publishing",
            },
            "run_id": self._run_id,
            "workflow_id": self._workflow_id,
            "plan_name": self._plan.name,
            "plan_description": self._plan.description,
            "plan": asdict(self._plan),
            "policy": asdict(self._policy),
            "provider": self._policy.provider,
            "model": self._policy.model,
            "task_count": len(self._tasks),
            "started_at": self._started_at,
            "finished_at": self._finished_at,
        }
        steps_json = json.dumps(
            steps, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        steps_zlib_b64 = base64.b64encode(zlib.compress(steps_json, 6)).decode("ascii")
        await workflow.execute_activity(
            write_run_artifacts,
            ArtifactInput(
                run_id=self._run_id,
                artifact_root=self._artifact_root,
                result=asdict(result),
                ledger=[asdict(event) for event in self._ledger],
                steps=[],
                metadata=metadata,
                steps_zlib_b64=steps_zlib_b64,
            ),
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        return result
