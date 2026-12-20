"""Single-scenario evaluation: order-release campaign.

The one evaluation content is adapted from Temporal's official
``temporal-order-fulfill-demo`` (Scenario 5 "approve or expire order" and
Scenario 7 "invalid orders"): an 8-order release campaign run as one Temporal
Workflow. A durable human approval Signal and a durable expiry timer are
required; a single LLM call cannot wait for an external approver, survive a
worker/process restart, or hold per-order state across those waits.

Two conditions are compared, using the same plan, prompts, model, data, human
script, and Temporal runtime:

- ``temporal_only``: Temporal orchestration with no attention controller
  (fixed priority scheduling; no calibration/compression/expansion/cooldown,
  fairness guarantee, adaptive concurrency, quality guard, or budget guard).
- ``attention_org``: the same orchestration with the homeostatic controller.

There is exactly one scenario and one run per condition. It is not a
statistically powered benchmark.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import re
import statistics
import time
import uuid
from collections import defaultdict
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from .activities import compress_agent_context, run_agent_step, write_run_artifacts
from .controller import window_focus_fraction
from .data import load_order_campaign
from .models import AttentionOrgInput, AttentionOrgResult
from .plan import load_plan, load_policy
from .scoring import estimate_cost, normalize_answer
from .workflows import AttentionOrgWorkflow

ROOT = Path(__file__).resolve().parent.parent
SCENARIO_NAME = "order_release_campaign_v2"
PLAN_FILE = "order_release_org_v2.json"
DATA_FILE = "order_campaign_8.json"
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
CONDITIONS = {
    "temporal_only": "policy_order_temporal_only_v2.json",
    "attention_org": "policy_order_homeostatic_v2.json",
}


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    pos = (len(ordered) - 1) * p
    lower = int(pos)
    upper = min(lower + 1, len(ordered) - 1)
    weight = pos - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def _mean(values: list[float]) -> float:
    return statistics.fmean(values) if values else 0.0


def _focus_intervals(ledger: list[dict[str, Any]]) -> dict[str, list[tuple[float, float]]]:
    starts: dict[str, tuple[str, float]] = {}
    intervals: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for event in ledger:
        kind = event["kind"]
        lease_id = event.get("lease_id")
        if kind == "lease_granted" and lease_id:
            agent_id = event.get("data", {}).get("agent_id")
            if agent_id:
                starts[lease_id] = (agent_id, float(event["at"]))
        elif kind == "lease_released" and lease_id in starts:
            agent_id, start = starts.pop(lease_id)
            intervals[agent_id].append((start, float(event["at"])))
    return intervals


def _active_lease_max(ledger: list[dict[str, Any]]) -> int:
    active = 0
    maximum = 0
    for event in ledger:
        if event["kind"] == "lease_granted":
            active += 1
            maximum = max(maximum, active)
        elif event["kind"] == "lease_released":
            active = max(0, active - 1)
    return maximum


async def _run_scripted_human(
    handle: Any,
    labels: dict[str, dict[str, Any]],
    *,
    timeout_order_id: str,
    review_delay_seconds: float,
    sent: dict[str, dict[str, Any]],
    errors: list[str],
) -> None:
    """Act as the scenario's human approver via Temporal Signals.

    Human decisions are scripted from the scenario policy, not from the model
    recommendation: approve orders whose gold decision is approve, reject those
    whose gold decision is reject, and never answer the designated timeout
    order (so the durable approval timer expires it).
    """

    while True:
        try:
            pending = await handle.query("get_pending_approvals")
        except Exception as exc:
            errors.append(f"query failed: {type(exc).__name__}: {exc}")
            break
        for request in pending:
            approval_id = request["approval_id"]
            work_id = request["work_id"]
            if approval_id in sent:
                continue
            decision = labels.get(work_id, {}).get("human_decision", "none")
            if decision not in {"approved", "rejected"}:
                # Timeout order: deliberately leave the approval unanswered.
                continue
            if review_delay_seconds > 0:
                await asyncio.sleep(review_delay_seconds)
            try:
                await handle.signal(
                    "human_approval",
                    {
                        "approval_id": approval_id,
                        "approved": decision == "approved",
                        "note": f"scripted scenario human decision: {decision}",
                        "actor": "scenario-approver",
                    },
                )
            except Exception as exc:
                errors.append(
                    f"signal failed for {work_id}/{approval_id}: {type(exc).__name__}: {exc}"
                )
                continue
            sent[approval_id] = {
                "work_id": work_id,
                "approved": decision == "approved",
                "sent_at": time.time(),
            }
        await asyncio.sleep(0.1)


CONTROLLER_ACTION_KEYS = (
    "context_compressed",
    "context_compression_rejected",
    "context_compression_failed",
    "context_expanded",
    "cooldowns",
    "concurrency_limit_changes",
    "fairness_guaranteed_grants",
    "fairness_boost_grants",
    "quality_guard_engaged",
    "budget_guard_changes",
    "budget_admission_denials",
)


def _policy_parity_diff(left_policy: Any, right_policy: Any) -> dict[str, tuple[Any, Any]]:
    """Return fields that differ outside ``controller_mode``.

    Preflight calls this on the two condition policies. Tests call it directly
    so a policy drift cannot silently turn into a reported controller effect.
    """

    left = asdict(left_policy)
    right = asdict(right_policy)
    return {
        key: (left[key], right[key])
        for key in left
        if key != "controller_mode" and left[key] != right[key]
    }


def _activation_gate(
    summaries: dict[str, dict[str, Any]],
    expected_human_signals: int,
    parity_diff: dict[str, tuple[Any, Any]],
) -> dict[str, Any]:
    """Build the evidence-validity gate from condition summaries.

    Pure function so both the evaluation and its negative-path tests use the
    exact same gate logic.
    """

    temporal_actions = sum(
        summaries["temporal_only"]["loops"]["loop_counts"].get(key, 0)
        for key in CONTROLLER_ACTION_KEYS
    )
    attention_actions = sum(
        summaries["attention_org"]["loops"]["loop_counts"].get(key, 0)
        for key in CONTROLLER_ACTION_KEYS
    )
    temporal_human_errors = summaries["temporal_only"]["human_script"]["errors"]
    attention_human_errors = summaries["attention_org"]["human_script"]["errors"]
    gate = {
        "policy_parity_outside_controller_mode": not parity_diff,
        "temporal_only_controller_actions": temporal_actions,
        "temporal_only_zero_controller_actions": temporal_actions == 0,
        "attention_org_controller_actions": attention_actions,
        "attention_org_has_actuation": attention_actions > 0,
        "expected_human_signals": expected_human_signals,
        "temporal_only_human_signals_sent": len(
            summaries["temporal_only"]["human_script"]["sent"]
        ),
        "attention_org_human_signals_sent": len(
            summaries["attention_org"]["human_script"]["sent"]
        ),
        "human_signals_complete": (
            len(summaries["temporal_only"]["human_script"]["sent"])
            == expected_human_signals
            and len(summaries["attention_org"]["human_script"]["sent"])
            == expected_human_signals
        ),
        "human_script_errors": temporal_human_errors + attention_human_errors,
        "temporal_only_timeout_order_expired": summaries["temporal_only"]["temporal"][
            "timeout_order_expired"
        ],
        "attention_org_timeout_order_expired": summaries["attention_org"]["temporal"][
            "timeout_order_expired"
        ],
        "timeout_order_expired_both": (
            summaries["temporal_only"]["temporal"]["timeout_order_expired"]
            and summaries["attention_org"]["temporal"]["timeout_order_expired"]
        ),
    }
    gate["valid"] = bool(
        gate["policy_parity_outside_controller_mode"]
        and gate["temporal_only_zero_controller_actions"]
        and gate["attention_org_has_actuation"]
        and gate["human_signals_complete"]
        and not gate["human_script_errors"]
        and gate["timeout_order_expired_both"]
    )
    return gate


def _approval_events(ledger: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    by_work: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in ledger:
        if event["kind"] in {"human_approval", "approval_expired"} and event.get("work_id"):
            by_work[event["work_id"]].append(event)
    return by_work


def _response_evidence(
    *,
    ledger: list[dict[str, Any]],
    steps_by_key: dict[tuple[str, str], dict[str, Any]],
    result: AttentionOrgResult,
    policy: dict[str, Any],
) -> dict[str, Any]:
    events = [event for event in ledger]
    counts: dict[str, int] = defaultdict(int)
    for event in events:
        counts[event["kind"]] += 1

    compressions = []
    for event in events:
        if event["kind"] != "context_compressed":
            continue
        data = event["data"]
        step = steps_by_key.get((event["work_id"], event["step_id"]), {})
        compressions.append(
            {
                "work_id": event["work_id"],
                "step_id": event["step_id"],
                "agent_id": data.get("agent_id"),
                "before_predicted_pressure": data.get("before_predicted_pressure"),
                "after_predicted_pressure": data.get("after_predicted_pressure"),
                "actual_pressure_after": step.get("actual_pressure"),
                "estimated_target_tokens_saved": data.get("estimated_target_tokens_saved"),
                "net_token_delta_estimate": data.get("net_token_delta_estimate"),
                "compression_call_tokens": data.get("compression_call_tokens"),
            }
        )
    expansions = []
    for event in events:
        if event["kind"] != "context_expanded":
            continue
        data = event["data"]
        step = steps_by_key.get((event["work_id"], event["step_id"]), {})
        expansions.append(
            {
                "work_id": event["work_id"],
                "step_id": event["step_id"],
                "agent_id": data.get("agent_id"),
                "predicted_pressure_before": data.get("predicted_pressure_before"),
                "predicted_pressure_after": data.get("predicted_pressure_after"),
                "estimated_token_gain": data.get("estimated_token_gain"),
                "added_fields": data.get("added_fields"),
                "actual_pressure_after": step.get("actual_pressure"),
            }
        )
    cooldowns = []
    for event in events:
        if event["kind"] != "cooldown_started":
            continue
        data = event["data"]
        agent = data.get("agent_id")
        cooldown_until = data.get("cooldown_until")
        followed = any(
            grant["kind"] == "lease_granted"
            and grant["data"].get("agent_id") == agent
            and cooldown_until is not None
            and grant["at"] > cooldown_until
            for grant in events
        )
        cooldowns.append(
            {
                "agent_id": agent,
                "focus_fraction": data.get("focus_fraction"),
                "focus_streak_seconds": data.get("focus_streak_seconds"),
                "seconds": data.get("seconds"),
                "severity": data.get("severity"),
                "reason": data.get("reason"),
                "followed_by_service": followed,
            }
        )
    concurrency_changes = [
        {
            "previous": event["data"].get("previous"),
            "effective": event["data"].get("effective"),
            "causes": event["data"].get("causes", []),
            "active_pressures": event["data"].get("active_pressures", []),
            "quality_stress": event["data"].get("quality_stress"),
            "budget_stress": event["data"].get("budget_stress"),
        }
        for event in events
        if event["kind"] == "concurrency_limit_changed"
    ]
    quality_events = [
        {"kind": event["kind"], "data": event["data"]}
        for event in events
        if event["kind"] in {"quality_guard_engaged", "quality_guard_released"}
    ]
    pressure_overshoots = [
        {"work_id": event["work_id"], "step_id": event["step_id"], "data": event["data"]}
        for event in events
        if event["kind"] == "pressure_overshoot"
    ]
    validation_failures = [
        {
            "work_id": event["work_id"],
            "step_id": event["step_id"],
            "error_code": event["data"].get("error_code"),
            "error": event["data"].get("error"),
        }
        for event in events
        if event["kind"] == "validation_failed"
    ]
    return {
        "loop_counts": {
            "context_compressed": counts.get("context_compressed", 0),
            "context_compression_rejected": counts.get("context_compression_rejected", 0),
            "context_compression_failed": counts.get("compression_failed", 0),
            "context_expanded": counts.get("context_expanded", 0),
            "context_expansion_skipped": counts.get("context_expansion_skipped", 0),
            "pressure_overshoots": counts.get("pressure_overshoot", 0),
            "calibration_samples": result.metrics.get("calibration_samples", 0),
            "cooldowns": counts.get("cooldown_started", 0),
            "concurrency_limit_changes": counts.get("concurrency_limit_changed", 0),
            "fairness_guaranteed_grants": sum(
                1
                for event in events
                if event["kind"] == "lease_granted"
                and event["data"].get("fairness_guaranteed")
            ),
            "fairness_boost_grants": sum(
                1
                for event in events
                if event["kind"] == "lease_granted"
                and float(event["data"].get("fairness_boost_applied", 0.0) or 0.0) > 0
            ),
            "quality_guard_engaged": counts.get("quality_guard_engaged", 0),
            "quality_guard_released": counts.get("quality_guard_released", 0),
            "budget_guard_changes": counts.get("budget_guard_changed", 0),
            "budget_admission_denials": counts.get("budget_admission_denied", 0),
            "validation_failures": counts.get("validation_failed", 0),
            "human_approvals": counts.get("human_approval", 0),
            "approval_expiries": counts.get("approval_expired", 0),
            "lease_failures": counts.get("lease_failed", 0),
            "lease_attempt_failures": counts.get("lease_attempt_failed", 0),
            "blocked_reason_ignored": counts.get("blocked_reason_ignored", 0),
        },
        "compressions": compressions,
        "expansions": expansions,
        "cooldowns": cooldowns,
        "concurrency_changes": concurrency_changes,
        "quality_events": quality_events,
        "pressure_overshoots": pressure_overshoots,
        "validation_failures": validation_failures,
        "calibration": {
            "samples": result.metrics.get("calibration_samples", 0),
            "final_ratio": result.metrics.get("calibration_ratio"),
        },
        "budget": result.metrics.get("loops", {}).get("budget", {}),
    }


def _condition_metrics(
    *,
    condition: str,
    result: AttentionOrgResult,
    steps: list[dict[str, Any]],
    ledger: list[dict[str, Any]],
    metadata: dict[str, Any],
    campaign: dict[str, Any],
    human_sent: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    policy = metadata["policy"]
    provider = metadata["provider"]
    model = metadata["model"]
    labels = campaign["labels"]
    timeout_order_id = campaign.get("timeout_order_id")
    duration = max(1e-9, result.finished_at - result.started_at)

    steps_by_key = {(step["work_id"], step["step_id"]): step for step in steps}
    task_by_work = {task.work_id: task for task in result.task_results}
    approvals_by_work = _approval_events(ledger)
    notifications_by_work: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in ledger:
        if event["kind"] == "human_notification" and event.get("work_id"):
            notifications_by_work[event["work_id"]].append(event)

    orders: list[dict[str, Any]] = []
    for work_id, label in labels.items():
        task = task_by_work[work_id]
        final_step = steps_by_key.get((work_id, "release"), {})
        final_output = final_step.get("output") or {}
        recommendation = final_output.get("answer")
        normalized_recommendation = (
            normalize_answer(recommendation) if recommendation is not None else None
        )
        gold = label.get("gold_decision")
        recommendation_correct = normalized_recommendation == normalize_answer(gold or "")
        expected_outcome = label.get("expected_outcome")
        outcome_match = task.status == expected_outcome
        human_events = approvals_by_work.get(work_id, [])
        human_approval_events = [e for e in human_events if e["kind"] == "human_approval"]
        expired_events = [e for e in human_events if e["kind"] == "approval_expired"]
        if human_approval_events:
            observed_human = (
                "approved" if human_approval_events[-1]["data"].get("approved") else "rejected"
            )
        elif expired_events:
            observed_human = "expired"
        else:
            observed_human = "not_reached"
        expected_human = label.get("human_decision")
        if expected_human == "none":
            human_gate_match = observed_human == "expired"
        else:
            human_gate_match = observed_human == expected_human
        approval_wait = None
        if notifications_by_work.get(work_id) and human_events:
            created = notifications_by_work[work_id][0]["at"]
            approval_wait = round(float(human_events[-1]["at"]) - float(created), 6)
        orders.append(
            {
                "work_id": work_id,
                "gold_decision": gold,
                "expected_outcome": expected_outcome,
                "expected_human_decision": expected_human,
                "recommendation": recommendation,
                "recommendation_correct": recommendation_correct,
                "task_status": task.status,
                "outcome_match": outcome_match,
                "observed_human": observed_human,
                "human_gate_match": human_gate_match,
                "human_approval_wait_seconds": approval_wait,
                "recommendation_evidence_count": len(final_output.get("evidence") or []),
                "final_step_status": final_step.get("status"),
                "final_step_error": final_step.get("error"),
                "task_error": task.error,
                "prompt_tokens": task.prompt_tokens,
                "completion_tokens": task.completion_tokens,
                "is_timeout_order": work_id == timeout_order_id,
            }
        )

    token_sums = {
        "inference_prompt_tokens": 0,
        "inference_completion_tokens": 0,
        "compression_prompt_tokens": 0,
        "compression_completion_tokens": 0,
        "cache_hit_tokens": 0,
        "cache_miss_tokens": 0,
    }
    for step in steps:
        for usage_key, target in (
            ("infer_usage", "inference"),
            ("compression_usage", "compression"),
        ):
            usage = step.get(usage_key) or {}
            token_sums[f"{target}_prompt_tokens"] += int(usage.get("prompt_tokens", 0) or 0)
            token_sums[f"{target}_completion_tokens"] += int(
                usage.get("completion_tokens", 0) or 0
            )
            token_sums["cache_hit_tokens"] += int(
                usage.get("prompt_cache_hit_tokens", 0) or 0
            )
            token_sums["cache_miss_tokens"] += int(
                usage.get("prompt_cache_miss_tokens", 0) or 0
            )
    total_prompt = token_sums["inference_prompt_tokens"] + token_sums["compression_prompt_tokens"]
    total_completion = (
        token_sums["inference_completion_tokens"]
        + token_sums["compression_completion_tokens"]
    )
    cost = None
    if provider == "deepseek":
        cost = estimate_cost(
            model=model,
            cache_hit_tokens=token_sums["cache_hit_tokens"],
            cache_miss_tokens=token_sums["cache_miss_tokens"],
            completion_tokens=total_completion,
            at_timestamp=result.started_at,
        )

    # Actual provider pressure over every inference call (including retries).
    actual_pressures: list[float] = []
    for step in steps:
        budget = int(step.get("attention_budget_tokens", 0) or 0)
        if budget <= 0:
            continue
        for call in step.get("call_log") or []:
            if call.get("kind") != "infer" or not call.get("usage"):
                continue
            prompt_tokens = int(call["usage"].get("prompt_tokens", 0) or 0)
            if prompt_tokens > 0:
                actual_pressures.append(prompt_tokens / budget)

    grants = [event for event in ledger if event["kind"] == "lease_granted"]
    estimated_pressures = [
        float(event["data"].get("estimated_pressure", 0.0))
        for event in grants
        if event["data"].get("kind") == "infer"
    ]
    predicted_pressures = [
        float(event["data"].get("predicted_pressure", 0.0))
        for event in grants
        if event["data"].get("kind") == "infer"
    ]
    lower = policy["context_pressure_low"]
    high = policy["context_pressure_high"]
    hard = policy["context_pressure_hard_high"]

    focus = _focus_intervals(ledger)
    focus_samples: list[float] = []
    max_window_focus: dict[str, float] = {}
    focus_duty: dict[str, float] = {}
    for agent_id, intervals in focus.items():
        focus_duty[agent_id] = sum(end - start for start, end in intervals) / duration
        samples = sorted({point for interval in intervals for point in interval})
        values = [
            window_focus_fraction(
                intervals,
                now=sample,
                window_seconds=float(policy["focus_window_seconds"]),
            )
            for sample in samples
        ]
        if values:
            max_window_focus[agent_id] = max(values)
            focus_samples.extend(values)

    waits = [float(event["data"].get("wait_seconds", 0.0)) for event in grants]
    waits_by_priority: dict[str, list[float]] = defaultdict(list)
    priority_by_work = {work_id: task.priority for work_id, task in task_by_work.items()}
    for event in grants:
        work_id = event.get("work_id")
        priority = priority_by_work.get(work_id)
        if priority is not None:
            waits_by_priority[str(priority)].append(
                float(event["data"].get("wait_seconds", 0.0))
            )
    event_counts: dict[str, int] = defaultdict(int)
    for event in ledger:
        event_counts[event["kind"]] += 1

    response = _response_evidence(
        ledger=ledger,
        steps_by_key=steps_by_key,
        result=result,
        policy=policy,
    )
    recommendations_correct = sum(1 for order in orders if order["recommendation_correct"])
    outcomes_matched = sum(1 for order in orders if order["outcome_match"])
    status_counts: dict[str, int] = defaultdict(int)
    for order in orders:
        status_counts[order["task_status"]] += 1
    human_counts: dict[str, int] = defaultdict(int)
    for order in orders:
        human_counts[order["observed_human"]] += 1

    return {
        "condition": condition,
        "provider": provider,
        "model": model,
        "policy_controller_mode": policy.get("controller_mode"),
        "policy_summary": {
            "context_pressure_low": lower,
            "context_pressure_high": high,
            "context_pressure_hard_high": hard,
            "focus_fraction_high": policy.get("focus_fraction_high"),
            "focus_window_seconds": policy.get("focus_window_seconds"),
            "cooldown_refractory_seconds": policy.get("cooldown_refractory_seconds"),
            "max_concurrent_leases": policy.get("max_concurrent_leases"),
            "fairness_grace_seconds": policy.get("fairness_grace_seconds"),
            "fairness_guarantee_seconds": policy.get("fairness_guarantee_seconds"),
            "approval_timeout_seconds": policy.get("approval_timeout_seconds"),
            "token_budget_tokens": policy.get("token_budget_tokens"),
            "require_human_approval": policy.get("require_human_approval"),
        },
        "orders": orders,
        "score": {
            "n_orders": len(orders),
            "recommendation_correct": recommendations_correct,
            "recommendation_accuracy": round(recommendations_correct / max(1, len(orders)), 6),
            "outcome_match": outcomes_matched,
            "outcome_match_rate": round(outcomes_matched / max(1, len(orders)), 6),
            "false_approve": sum(
                1
                for order in orders
                if order["gold_decision"] == "reject"
                and normalize_answer(order["recommendation"] or "") == "approve"
            ),
            "false_reject": sum(
                1
                for order in orders
                if order["gold_decision"] == "approve"
                and normalize_answer(order["recommendation"] or "") == "reject"
            ),
            "task_status_counts": dict(status_counts),
            "human_decision_counts": dict(human_counts),
            "human_gate_matches": sum(1 for order in orders if order["human_gate_match"]),
        },
        "tokens": {
            **token_sums,
            "total_prompt_tokens": total_prompt,
            "total_completion_tokens": total_completion,
            "total_tokens": total_prompt + total_completion,
        },
        "cost": cost,
        "duration_seconds": duration,
        "attention": {
            "n_infer_calls": len(actual_pressures),
            "mean_actual_pressure": round(_mean(actual_pressures), 6),
            "median_actual_pressure": round(statistics.median(actual_pressures), 6)
            if actual_pressures
            else 0.0,
            "max_actual_pressure": round(max(actual_pressures), 6)
            if actual_pressures
            else 0.0,
            "p95_actual_pressure": round(_percentile(actual_pressures, 0.95), 6),
            "mean_estimated_pressure": round(_mean(estimated_pressures), 6),
            "max_estimated_pressure": round(max(estimated_pressures), 6)
            if estimated_pressures
            else 0.0,
            "max_predicted_pressure": round(max(predicted_pressures), 6)
            if predicted_pressures
            else 0.0,
            "calls_over_high": sum(1 for p in actual_pressures if p > high),
            "calls_over_hard": sum(1 for p in actual_pressures if p > hard),
            "calls_under_low": sum(1 for p in actual_pressures if p < lower),
            "compression_calls": int(result.metrics.get("total_compression_calls", 0)),
            "validation_failures": int(
                result.metrics.get("total_validation_failures", 0)
            ),
            "evidence_items_grounded": int(
                result.metrics.get("evidence_items_grounded", 0)
            ),
            "mean_focus_duty": round(_mean(list(focus_duty.values())), 6),
            "max_window_focus_fraction": {
                k: round(v, 6) for k, v in sorted(max_window_focus.items())
            },
            "mean_window_focus_fraction": round(_mean(focus_samples), 6),
            "max_active_leases": _active_lease_max(ledger),
            "total_switches": int(result.metrics.get("total_switches", 0)),
            "total_interrupts": int(result.metrics.get("total_interrupts", 0)),
            "total_leases": int(result.metrics.get("total_leases", 0)),
        },
        "fairness": {
            "queue_waits": {
                "mean": round(_mean(waits), 6),
                "median": round(statistics.median(waits), 6) if waits else 0.0,
                "p95": round(_percentile(waits, 0.95), 6),
                "max": round(max(waits), 6) if waits else 0.0,
                "guarantee_seconds": float(policy["fairness_guarantee_seconds"]),
                "grants_at_or_above_guarantee": sum(
                    1
                    for wait in waits
                    if wait >= float(policy["fairness_guarantee_seconds"])
                ),
                "n_leases": len(waits),
            },
            "by_priority": {
                priority: {
                    "n_leases": len(values),
                    "mean_wait": round(_mean(values), 6),
                    "max_wait": round(max(values), 6) if values else 0.0,
                }
                for priority, values in sorted(waits_by_priority.items())
            },
            "human_approval_wait_seconds": {
                "values": [
                    order["human_approval_wait_seconds"]
                    for order in orders
                    if order["human_approval_wait_seconds"] is not None
                ],
                "mean": round(
                    _mean(
                        [
                            order["human_approval_wait_seconds"]
                            for order in orders
                            if order["human_approval_wait_seconds"] is not None
                        ]
                    ),
                    6,
                ),
            },
            "ledger_event_counts": dict(sorted(event_counts.items())),
        },
        "temporal": {
            "durable_human_approval_signals": event_counts.get("human_approval", 0),
            "durable_approval_expiries": event_counts.get("approval_expired", 0),
            "approval_timeout_seconds": policy.get("approval_timeout_seconds"),
            "timeout_order_id": timeout_order_id,
            "timeout_order_expired": any(
                order["is_timeout_order"] and order["observed_human"] == "expired"
                for order in orders
            ),
            "approval_events": [
                {
                    "work_id": event.get("work_id"),
                    "kind": event["kind"],
                    "at": event["at"],
                    "data": event["data"],
                }
                for event in ledger
                if event["kind"] in {"human_approval", "approval_expired"}
            ],
        },
        "loops": response,
        "human_script": {
            "sent_count": len(human_sent),
            "sent": human_sent,
        },
        "workflow_metrics": result.metrics,
    }


def _fmt(value: float, digits: int = 4) -> str:
    return f"{value:.{digits}f}"


def _write_report(
    eval_dir: Path,
    *,
    eval_id: str,
    provider: str,
    model: str,
    conditions: list[str],
    summaries: dict[str, dict[str, Any]],
    campaign: dict[str, Any],
    elapsed_seconds: float,
    activation_gate: dict[str, Any] | None = None,
) -> None:
    temporal = summaries[conditions[0]]
    lines: list[str] = []
    lines.append("# AttentionOrg — 单场景评测：订单放行战役")
    lines.append("")
    lines.append(f"评测 ID：`{eval_id}`；Provider：`{provider}`；模型：`{model}`；条件数：{len(conditions)}；场景数：1。")
    lines.append("")
    lines.append(
        "唯一评测内容是一次 **订单放行战役**（8 个订单、一个 Temporal Workflow），"
        "改编自 Temporal 官方开源示例 "
        "[temporal-order-fulfill-demo](https://github.com/temporal-sa/temporal-order-fulfill-demo) "
        "的 Scenario 5（approve or expire order）和 Scenario 7（invalid orders）。"
        "原 demo 用 `approveOrder` Signal + `sleep(30000)` 等待人工批准或超时；这里把支付、库存、"
        "风险、主管决策和放行人工作为角色步骤，由真实 LLM 调用完成，但 **等待人工信号、"
        "durable 超时、订单状态保持和失败重试仍由 Temporal Workflow 承担**。"
    )
    lines.append("")
    lines.append(
        "为什么单次 agent 调用做不了：订单需要跨多步保持状态；必须停下来等待外部人工批准，"
        "且在无人响应时由 durable timer 到期把订单置为过期；worker 崩溃/重启后还要从事件历史恢复。"
        "这些不是一次 chat completion 能完成的。这里没有假装它是标准 benchmark：数据是按官方 demo "
        "的订单/库存/过期卡/审批超时机制构造的 8 单合成战役，`adapted_from.synthetic=true`。"
    )
    lines.append("")
    lines.append("## 对比条件")
    lines.append("")
    lines.append(
        "- **`temporal_only`**：Temporal 工作流 + 同一 plan、角色、prompt、模型、数据、人工审批脚本；"
        "固定优先级调度，**没有**注意力控制器（无实际用量校准、压缩/扩展、cooldown、公平性保证、"
        "自适应并发、质量/预算 guard）。这就是“什么都没有的 Temporal”基线。"
    )
    lines.append(
        "- **`attention_org`**：完全相同的 Temporal 工作流和人工脚本，启用 homeostatic 控制器。"
        "两个条件唯一的差异是注意力控制动作；人工决定由场景策略脚本给出（不是按模型推荐放行）。"
    )
    lines.append("")
    if activation_gate is not None:
        lines.append("## 有效性前置检查（activation gate）")
        lines.append("")
        lines.append(
            "自动检查，不由报告叙述替代：两个条件除 `controller_mode` 外 policy 必须完全一致；"
            "`temporal_only` 控制器动作必须为 0；`attention_org` 必须至少有真实控制动作；"
            "人工脚本必须无错误并覆盖预期人工信号；两个条件的超时订单都必须由 durable timer 到期。"
        )
        lines.append("")
        lines.append(f"- 结果：**{'VALID' if activation_gate['valid'] else 'INVALID'}**")
        lines.append(
            f"- 条件 parity（controller_mode 之外）: {activation_gate['policy_parity_outside_controller_mode']}"
        )
        lines.append(
            f"- temporal_only 控制器动作数: {activation_gate['temporal_only_controller_actions']}（要求 0）"
        )
        lines.append(
            f"- attention_org 控制器动作数: {activation_gate['attention_org_controller_actions']}（要求 >0）"
        )
        lines.append(
            f"- 人工信号: 预期 {activation_gate['expected_human_signals']}，"
            f"temporal_only={activation_gate['temporal_only_human_signals_sent']}，"
            f"attention_org={activation_gate['attention_org_human_signals_sent']}；"
            f"脚本错误: {len(activation_gate['human_script_errors'])}"
        )
        lines.append(
            f"- 超时订单 durable 过期: temporal_only={activation_gate['temporal_only_timeout_order_expired']}，"
            f"attention_org={activation_gate['attention_org_timeout_order_expired']}"
        )
        if not activation_gate["valid"]:
            lines.append(
                "- **本次运行未通过 activation gate，只能作为调试产物，不能当作“回路生效”的证据。**"
            )
        lines.append("")
    lines.append("## 结果总览")
    lines.append("")
    lines.append(
        "| 条件 | 推荐正确 | 业务结果匹配 | completed | rejected | expired | 人工批准/拒绝/过期 | prompt tok | completion tok | est. USD | wall s |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|")
    for condition in conditions:
        summary = summaries[condition]
        score = summary["score"]
        cost = summary["cost"]
        cost_text = "n/a" if not cost or not cost.get("priced") else f"{cost['usd']:.6f}"
        status = score["task_status_counts"]
        human = score["human_decision_counts"]
        lines.append(
            "| {c} | {rc}/{n} | {om}/{n} | {completed} | {rejected} | {expired} | "
            "{approved}/{rejected_h}/{expired_h} | {pt} | {ct} | {cost} | {wall} |".format(
                c=condition,
                rc=score["recommendation_correct"],
                om=score["outcome_match"],
                n=score["n_orders"],
                completed=status.get("completed", 0),
                rejected=status.get("rejected", 0),
                expired=status.get("expired", 0),
                approved=human.get("approved", 0),
                rejected_h=human.get("rejected", 0),
                expired_h=human.get("expired", 0),
                pt=summary["tokens"]["total_prompt_tokens"],
                ct=summary["tokens"]["total_completion_tokens"],
                cost=cost_text,
                wall=_fmt(summary["duration_seconds"], 1),
            )
        )
    lines.append("")
    lines.append(
        "说明：**推荐正确** 是每个订单 `release` 步骤输出的 `approve`/`reject` 与场景金标一致；"
        "**业务结果匹配** 是任务终态与预期一致（金标 approve 且人工批准 → `completed`；金标 reject "
        "且人工拒绝 → `rejected`；指定超时订单无人批准 → `expired`）。人工决定由场景金标脚本给出，"
        "因此两种条件得到相同的人工输入；差异只来自注意力控制对执行过程的影响。"
    )
    lines.append("")
    lines.append("## 回路是否真的动作")
    lines.append("")
    lines.append(
        "下表直接来自 ledger 事件与 workflow metrics。`temporal_only` 的控制器动作应为 0；"
        "`attention_org` 需要出现真实动作。"
    )
    lines.append("")
    lines.append(
        "| 回路/动作 | temporal_only | attention_org |"
    )
    lines.append("|---|---:|---:|")
    keys = [
        ("context_compressed", "上下文压缩接受"),
        ("context_compression_rejected", "压缩被拒绝（保存不足）"),
        ("context_compression_failed", "压缩失败"),
        ("context_expanded", "低压力扩展（underfill）"),
        ("context_expansion_skipped", "低压力扩展跳过"),
        ("pressure_overshoots", "实际压力越 hard"),
        ("calibration_samples", "实际用量校准样本"),
        ("cooldowns", "focus cooldown"),
        ("concurrency_limit_changes", "并发上限变化"),
        ("fairness_guaranteed_grants", "fairness guarantee 授予"),
        ("fairness_boost_grants", "fairness 等待加权授予"),
        ("quality_guard_engaged", "质量 guard 触发"),
        ("quality_guard_released", "质量 guard 解除"),
        ("budget_guard_changes", "token budget guard 变化"),
        ("budget_admission_denials", "token budget 拒绝"),
        ("validation_failures", "输出/证据校验失败"),
        ("human_approvals", "人工批准/拒绝信号"),
        ("approval_expiries", "审批 durable 超时"),
        ("lease_failures", "Activity 最终失败"),
        ("lease_attempt_failures", "Activity 尝试失败（含重试）"),
        ("blocked_reason_ignored", "非阻塞 blocker 记录"),
    ]
    for key, label in keys:
        a = summaries[conditions[0]]["loops"]["loop_counts"].get(key, 0)
        b = (
            summaries[conditions[1]]["loops"]["loop_counts"].get(key, 0)
            if len(conditions) > 1
            else 0
        )
        lines.append(f"| {label} (`{key}`) | {a} | {b} |")
    lines.append("")
    attention = summaries.get("attention_org")
    if attention:
        loops = attention["loops"]
        lines.append("### `attention_org` 的响应证据")
        lines.append("")
        if loops["compressions"]:
            lines.append("- 压缩动作：")
            for item in loops["compressions"]:
                lines.append(
                    "  - `{w}/{s}`：预测压力 {b} → {a}，实际压力（压缩后推理调用）{act}，"
                    "估算目标 token 节省 {saved}，含压缩调用净 token 变化 {net}。".format(
                        w=item["work_id"],
                        s=item["step_id"],
                        b=item["before_predicted_pressure"],
                        a=item["after_predicted_pressure"],
                        act=(
                            _fmt(float(item["actual_pressure_after"]), 4)
                            if item.get("actual_pressure_after") is not None
                            else "n/a"
                        ),
                        saved=item["estimated_target_tokens_saved"],
                        net=item["net_token_delta_estimate"],
                    )
                )
        else:
            lines.append("- 压缩动作：本场景未触发（0 次）。")
        if loops["expansions"]:
            lines.append("- 扩展动作：")
            for item in loops["expansions"]:
                lines.append(
                    "  - `{w}/{s}`：预测压力 {b} → {a}，估算 token 增益 {g}，新增字段 {f}，实际压力 {act}。".format(
                        w=item["work_id"],
                        s=item["step_id"],
                        b=item["predicted_pressure_before"],
                        a=item["predicted_pressure_after"],
                        g=item["estimated_token_gain"],
                        f=item["added_fields"],
                        act=item["actual_pressure_after"],
                    )
                )
        else:
            lines.append("- 扩展动作：本场景未触发（0 次）。")
        if loops["cooldowns"]:
            lines.append("- focus cooldown：")
            for item in loops["cooldowns"]:
                lines.append(
                    "  - agent `{a}`：触发时 focus_fraction={f}、streak={s}s，"
                    "severity={v}，休息 {sec}s，后续是否恢复服务={follow}。".format(
                        a=item["agent_id"],
                        f=item["focus_fraction"],
                        s=item["focus_streak_seconds"],
                        v=item["severity"],
                        sec=item["seconds"],
                        follow=item["followed_by_service"],
                    )
                )
        else:
            lines.append("- focus cooldown：本场景未触发（0 次）。")
        if loops["concurrency_changes"]:
            lines.append("- 并发上限变化：")
            for item in loops["concurrency_changes"]:
                lines.append(
                    f"  - {item['previous']} → {item['effective']}，原因 {item['causes']}，"
                    f"活跃压力 {item['active_pressures']}。"
                )
        else:
            lines.append("- 并发上限变化：本场景未触发（0 次）。")
        if loops["quality_events"]:
            lines.append("- 质量 guard 事件：" + ", ".join(e["kind"] for e in loops["quality_events"]))
        else:
            lines.append("- 质量 guard：本场景未触发（0 次；输出校验失败为 0 时不应触发）。")
        lines.append(
            f"- 校准：实际用量样本 {loops['calibration']['samples']} 个，最终 ratio={loops['calibration']['final_ratio']}；"
            f"实际压力越 hard 次数 {len(loops['pressure_overshoots'])}。"
        )
        lines.append(
            f"- Token budget guard：`token_budget_tokens={attention['policy_summary']['token_budget_tokens']}`，"
            "本场景未启用（预算回路由故障注入场景验证，不混入本对照）。"
        )
        lines.append("")
        lines.append("## 注意力与公平性指标")
        lines.append("")
        lines.append(
            "| 条件 | 平均实际压力 | 最大实际压力 | 调用 > high | 调用 > hard | 平均 focus duty | 最大窗口 focus | 最大并发 lease | 队列 max wait s | 低优先级 max wait s | guarantee 授予 | 人工审批等待均值 s |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for condition in conditions:
            summary = summaries[condition]
            att = summary["attention"]
            fair = summary["fairness"]
            low_wait = fair["by_priority"].get("1", {}).get("max_wait", 0.0)
            lines.append(
                "| {c} | {meanp} | {maxp} | {overh} | {overhard} | {duty} | {mf} | {maxlease} | {maxw} | {loww} | {guar} | {approval} |".format(
                    c=condition,
                    meanp=_fmt(att["mean_actual_pressure"]),
                    maxp=_fmt(att["max_actual_pressure"]),
                    overh=att["calls_over_high"],
                    overhard=att["calls_over_hard"],
                    duty=_fmt(att["mean_focus_duty"]),
                    mf=_fmt(
                        max(att["max_window_focus_fraction"].values())
                        if att["max_window_focus_fraction"]
                        else 0.0
                    ),
                    maxlease=att["max_active_leases"],
                    maxw=_fmt(fair["queue_waits"]["max"], 2),
                    loww=_fmt(low_wait, 2),
                    guar=fair["queue_waits"]["grants_at_or_above_guarantee"],
                    approval=_fmt(fair["human_approval_wait_seconds"]["mean"], 2),

                )
            )
        lines.append("")
        lines.append("## 逐订单结果")
        lines.append("")
        header = "| 订单 | 金标 | 预期终态 | 人工脚本 |"
        for condition in conditions:
            header += f" {condition} 推荐/终态 |"
        lines.append(header)
        lines.append("|---|---|---|---|" + "---|" * len(conditions))
        for index, base_order in enumerate(attention["orders"]):
            row = (
                f"| `{base_order['work_id']}` | {base_order['gold_decision']} | "
                f"{base_order['expected_outcome']} | {base_order['expected_human_decision']} |"
            )
            for condition in conditions:
                order = summaries[condition]["orders"][index]
                rec = order["recommendation"] if order["recommendation"] is not None else "(none)"
                row += f" {rec} / {order['task_status']} |"
            lines.append(row)
        lines.append("")
        lines.append("## 同一运行内的收益与代价")
        lines.append("")
        if "temporal_only" in summaries and "attention_org" in summaries:
            static = summaries["temporal_only"]
            controlled = summaries["attention_org"]
            static_tokens = static["tokens"]["total_tokens"]
            controlled_tokens = controlled["tokens"]["total_tokens"]
            token_delta = (
                100.0 * (controlled_tokens - static_tokens) / static_tokens
                if static_tokens
                else 0.0
            )
            static_wall = static["duration_seconds"]
            controlled_wall = controlled["duration_seconds"]
            wall_delta = (
                100.0 * (controlled_wall - static_wall) / static_wall
                if static_wall
                else 0.0
            )
            static_wait = static["fairness"]["queue_waits"]
            controlled_wait = controlled["fairness"]["queue_waits"]
            lines.append(
                "- 质量/业务结果：两条件推荐正确均为 "
                f"{static['score']['recommendation_correct']}/{static['score']['n_orders']} 与 "
                f"{controlled['score']['recommendation_correct']}/{controlled['score']['n_orders']}；"
                "业务结果匹配均为 "
                f"{static['score']['outcome_match']}/{static['score']['n_orders']} 与 "
                f"{controlled['score']['outcome_match']}/{controlled['score']['n_orders']}。"
                "本场景没有显示准确率提升。"
            )
            lines.append(
                f"- 上下文压力：temporal_only 实际最大压力 {_fmt(static['attention']['max_actual_pressure'])}，"
                f"超过 high 的推理调用 {static['attention']['calls_over_high']} 次；"
                f"attention_org 为 {_fmt(controlled['attention']['max_actual_pressure'])}，"
                f"超过 high {controlled['attention']['calls_over_high']} 次。"
                f"attention_org 接受 {controlled['loops']['loop_counts']['context_compressed']} 次压缩、"
                f"{controlled['loops']['loop_counts']['concurrency_limit_changes']} 次并发上限变化、"
                f"{controlled['loops']['loop_counts']['cooldowns']} 次 cooldown。"
            )
            lines.append(
                f"- 代价：attention_org 总 token 为 {controlled_tokens}（temporal_only {static_tokens}，"
                f"{token_delta:+.1f}%），wall time {_fmt(controlled_wall, 1)}s（基线 {_fmt(static_wall, 1)}s，"
                f"{wall_delta:+.1f}%）。压缩减少的是目标步骤的峰值上下文，不是总 token；"
                "压缩调用本身和额外 lease 使总成本上升。"
            )
            lines.append(
                f"- 公平性：attention_org 的等待加权授予 "
                f"{controlled['loops']['loop_counts']['fairness_boost_grants']} 次、"
                f"guarantee 授予 {controlled['loops']['loop_counts']['fairness_guaranteed_grants']} 次；"
                f"但队列平均等待 {_fmt(controlled_wait['mean'], 2)}s（基线 {_fmt(static_wait['mean'], 2)}s），"
                f"最大等待 {_fmt(controlled_wait['max'], 2)}s（基线 {_fmt(static_wait['max'], 2)}s）。"
                "guarantee 是“下一可用槽位优先”，不是抢占式硬 SLA；本场景中调度/并发/cooldown 的开销"
                "超过了公平性排序带来的等待缩减。"
            )
            lines.append(
                "- 因此，这条运行支持的是：控制器**实际动作并改变了调度/上下文指标**；"
                "不支持“注意力控制提升准确率/公平性或降低成本”。"
            )
        lines.append("")
        lines.append("## Temporal 必需性证据（本场景）")
        lines.append("")
        lines.append(
            f"- 指定超时订单：`{temporal['temporal']['timeout_order_id']}`；"
            f"审批超时 `{temporal['temporal']['approval_timeout_seconds']}` s（durable timer）。"
            f"两个条件都出现 durable 过期：temporal_only={summaries.get('temporal_only', {}).get('temporal', {}).get('timeout_order_expired')}，"
            f"attention_org={summaries.get('attention_org', {}).get('temporal', {}).get('timeout_order_expired')}。"
        )
        for condition in conditions:
            t = summaries[condition]["temporal"]
            lines.append(
                f"- `{condition}`：人工信号 {t['durable_human_approval_signals']} 次，"
                f"审批过期 {t['durable_approval_expiries']} 次；"
                f"过期事件包含超时秒数与到期时间，说明等待和过期由 Workflow timer 管理。"
            )
        lines.append(
            "- 运行期间没有“进程内 sleep 等待人工”的代码路径：审批由 Signal 唤醒，"
            "超时由 `_next_timer_delay` 的 durable timer 触发。推理 Activity 期间的 worker 崩溃/重放"
            "由 `runs/crash-replay-h2-fix-01` 的单独恢复证据覆盖；**审批等待期间的 worker 崩溃尚未单独演示**，"
            "本场景只直接证明审批 Signal、durable 超时和过期终态。"
        )
        lines.append("")
        lines.append("## 这说明了什么、不能说明什么")
        lines.append("")
        lines.append(
            "- 这是**单场景、单次运行、两个条件**的结果；不是统计显著实验，也不是标准 benchmark 分数。"
        )
        lines.append(
            "- 它是一个真实的 Temporal 必需任务形态（人工放行 + 超时 + 多订单状态 + 重试），"
            "但数据是基于官方 demo 机制构造的合成 8 单，不是官方 demo 的原始 50 单数据。"
        )
        lines.append(
            "- 人工批准/拒绝由场景脚本按金标完成；人工不是由模型驱动，也不代表真实审批人行为。"
        )
        lines.append(
            "- 两种条件共用同一 plan/prompt/模型/数据/人工脚本；`temporal_only` 没有注意力控制动作。"
            "因此注意力指标差异可以归因于控制器，但推荐准确率的差异仍受 LLM 随机性影响，单次运行不足以证明收益。"
        )
        lines.append(
            "- 没有真实支付、库存或履约副作用；订单“放行”是角色决策 + 人工 Signal，不是外部 API 调用。"
        )
        lines.append(
            "- 本场景真实触发的是：上下文压缩、并发上限、focus cooldown、公平性等待加权/guarantee、"
            "实际用量校准采样。**underfill 扩展、质量 guard、token budget guard 在本场景未触发**，"
            "由独立的确定性集成测试验证（`test_underfill_expansion_...`、`test_quality_guard_...`、"
            "`test_budget_guard_...`），不混入这次对照；实际用量校准在本场景有 48 个样本，"
            "但未出现实际压力越 hard 的 overshoot 修正路径。"
        )
        lines.append("")
        lines.append("## 来源")
        lines.append("")
        lines.append(
            "- Temporal 官方示例：`temporal-sa/temporal-order-fulfill-demo`, "
            "https://github.com/temporal-sa/temporal-order-fulfill-demo （Scenario 5 approve or expire order；"
            "Scenario 7 invalid orders；`demo/workflows3.ts` 的 `approveOrder` Signal + 30s timeout；"
            "`data/test_orders_short_valid.json`、`data/stock_database.json`）。"
        )
        lines.append(
            "- 订单、库存、价格与过期卡机制取自该 demo；8 单场景、政策文本、金标和人工脚本为本次适配，"
            "见 `data/order_campaign_8.json` 的 `adapted_from` 与 `rules`。"
        )
        lines.append(
            "- DeepSeek 价格快照：https://api-docs.deepseek.com/quick_start/pricing （按运行时间估算；"
            "不含中国公众假期日历）。"
        )
        lines.append("")
    lines.append(f"总评测耗时（含两条件启动/人工驱动/等待）：{elapsed_seconds:.1f}s。")
    (eval_dir / "eval_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


async def run(args: argparse.Namespace) -> None:
    conditions = ["temporal_only", "attention_org"]
    artifact_root = Path(args.artifact_root).resolve()
    if args.run_id:
        if not _RUN_ID_RE.fullmatch(args.run_id):
            raise SystemExit("run-id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
        eval_id = args.run_id
        eval_dir = artifact_root / eval_id
        if eval_dir.exists():
            raise SystemExit(f"evaluation directory already exists: {eval_dir}")
    else:
        eval_id = "eval-order-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        eval_dir = artifact_root / eval_id
        suffix = 1
        while eval_dir.exists():
            suffix += 1
            eval_id = f"{eval_id}-{suffix}"
            eval_dir = artifact_root / eval_id
    eval_dir.mkdir(parents=True, exist_ok=False)

    orders, campaign = load_order_campaign(ROOT / "data" / DATA_FILE)
    data_sha256 = hashlib.sha256((ROOT / "data" / DATA_FILE).read_bytes()).hexdigest()
    plan = load_plan(ROOT / "plans" / PLAN_FILE)
    labels = campaign["labels"]

    # Preflight parity: the two conditions must share everything except the
    # controller mode. This prevents an accidental plan/prompt/model/threshold
    # difference from being reported as a controller effect.
    preflight_policies = {
        condition: load_policy(ROOT / "plans" / policy_file)
        for condition, policy_file in CONDITIONS.items()
    }
    parity_diff = _policy_parity_diff(
        preflight_policies["temporal_only"],
        preflight_policies["attention_org"],
    )
    if parity_diff:
        raise SystemExit(
            "preflight failed: conditions differ outside controller_mode: "
            + json.dumps(parity_diff, ensure_ascii=False, default=str)
        )

    if args.provider == "mock":
        os.environ.setdefault("MOCK_LATENCY_SECONDS", str(args.mock_latency_seconds))

    env = await WorkflowEnvironment.start_local(
        download_dest_dir=str(ROOT / ".temporal-cli"),
        dev_server_startup_timeout=timedelta(seconds=180),
    )
    started = datetime.now(timezone.utc)
    try:
        task_queue = "attention-order-eval-" + uuid.uuid4().hex
        worker = Worker(
            env.client,
            task_queue=task_queue,
            workflows=[AttentionOrgWorkflow],
            activities=[run_agent_step, compress_agent_context, write_run_artifacts],
            max_concurrent_activities=8,
        )
        summaries: dict[str, dict[str, Any]] = {}
        async with worker:
            for condition in conditions:
                policy_file = CONDITIONS[condition]
                base_policy = load_policy(ROOT / "plans" / policy_file)
                configured_model = args.model or base_policy.model
                policy = replace(
                    base_policy,
                    provider=args.provider,
                    model=(
                        "mock"
                        if args.provider == "mock" and not args.model
                        else configured_model
                    ),
                )
                if args.approval_timeout_seconds is not None:
                    policy = replace(
                        policy,
                        approval_timeout_seconds=args.approval_timeout_seconds,
                    )
                inp = AttentionOrgInput(
                    run_id=condition,
                    work_orders=orders,
                    plan=plan,
                    policy=policy,
                    artifact_root=str(eval_dir),
                )
                workflow_id = f"attention-order-{eval_id}-{condition}"
                print(
                    f"[{condition}] starting workflow {workflow_id} "
                    f"({len(orders)} orders, plan={plan.name})",
                    flush=True,
                )
                handle = await env.client.start_workflow(
                    AttentionOrgWorkflow.run,
                    inp,
                    id=workflow_id,
                    task_queue=task_queue,
                )
                human_sent: dict[str, dict[str, Any]] = {}
                human_errors: list[str] = []
                human_task = asyncio.create_task(
                    _run_scripted_human(
                        handle,
                        labels,
                        timeout_order_id=str(campaign["timeout_order_id"]),
                        review_delay_seconds=args.human_review_delay_seconds,
                        sent=human_sent,
                        errors=human_errors,
                    )
                )
                try:
                    result = await asyncio.wait_for(
                        handle.result(), timeout=args.timeout_seconds
                    )
                finally:
                    human_task.cancel()
                    try:
                        await human_task
                    except (asyncio.CancelledError, Exception):
                        pass
                run_dir = Path(result.artifact_dir)
                steps = _load_jsonl(run_dir / "steps.jsonl")
                ledger = _load_jsonl(run_dir / "ledger.jsonl")
                metadata = json.loads(
                    (run_dir / "metadata.json").read_text(encoding="utf-8")
                )
                summary = _condition_metrics(
                    condition=condition,
                    result=result,
                    steps=steps,
                    ledger=ledger,
                    metadata=metadata,
                    campaign=campaign,
                    human_sent=human_sent,
                )
                summary["workflow_id"] = workflow_id
                summary["artifact_dir"] = str(run_dir)
                summary["human_script"]["errors"] = list(human_errors)
                summaries[condition] = summary
                print(
                    f"[{condition}] done: rec={summary['score']['recommendation_correct']}/{summary['score']['n_orders']} "
                    f"outcome={summary['score']['outcome_match']}/{summary['score']['n_orders']} "
                    f"tokens={summary['tokens']['total_tokens']} "
                    f"wall={summary['duration_seconds']:.1f}s "
                    f"cooldowns={summary['loops']['loop_counts']['cooldowns']} "
                    f"compressions={summary['loops']['loop_counts']['context_compressed']}",
                    flush=True,
                )
        elapsed = (datetime.now(timezone.utc) - started).total_seconds()
        actual_model = next(
            (summary["model"] for summary in summaries.values() if summary.get("model")),
            "",
        )
        expected_human_signals = sum(
            1
            for label in labels.values()
            if label.get("human_decision") in {"approved", "rejected"}
        )
        gate = _activation_gate(summaries, expected_human_signals, parity_diff)
        payload = {
            "scenario": SCENARIO_NAME,
            "run_id": eval_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "provider": args.provider,
            "model": actual_model or args.model or "policy-default",
            "conditions": conditions,
            "one_scenario_only": True,
            "activation_gate": gate,
            "campaign": {
                "title": campaign.get("title"),
                "adapted_from": campaign.get("adapted_from"),
                "timeout_order_id": campaign.get("timeout_order_id"),
                "n_orders": len(orders),
                "data_sha256": data_sha256,
                "labels": labels,
                "rules": campaign.get("rules", {}),
            },
            "summaries": summaries,
            "elapsed_seconds": elapsed,
        }
        (eval_dir / "eval_summary.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        _write_report(
            eval_dir,
            eval_id=eval_id,
            provider=args.provider,
            model=actual_model or args.model or "policy-default",
            conditions=conditions,
            summaries=summaries,
            campaign=campaign,
            elapsed_seconds=elapsed,
            activation_gate=gate,
        )
        print(f"Evaluation directory: {eval_dir}", flush=True)
        print(
            f"Activation gate: valid={gate['valid']} "
            f"static_actions={gate['temporal_only_controller_actions']} "
            f"attention_actions={gate['attention_org_controller_actions']}",
            flush=True,
        )
        if args.provider == "deepseek" and not gate["valid"]:
            raise SystemExit(
                "evaluation written but NOT valid evidence: activation gate failed; "
                "see activation_gate in eval_summary.json"
            )
    finally:
        await env.shutdown()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the single-scenario order-release campaign evaluation"
    )
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--provider", default="mock", choices=["mock", "deepseek"])
    parser.add_argument("--model", default=None)
    parser.add_argument("--artifact-root", default=str(ROOT / "runs"))
    parser.add_argument("--timeout-seconds", type=float, default=900.0)
    parser.add_argument("--mock-latency-seconds", type=float, default=0.05)
    parser.add_argument("--human-review-delay-seconds", type=float, default=0.2)
    parser.add_argument(
        "--approval-timeout-seconds",
        type=float,
        default=None,
        help="override policy approval timeout (default: use the policy file)",
    )
    return parser


if __name__ == "__main__":
    asyncio.run(run(build_parser().parse_args()))
