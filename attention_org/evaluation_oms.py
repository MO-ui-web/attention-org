"""Single-scenario evaluation: OMS order-management campaign on AttentionOrg v3.

Adapted from Temporal's official OMS reference application
(``temporalio/reference-app-orders-go``, MIT): orders are split into
shipments per warehouse; out-of-stock items trigger an amendment and a durable
customer action gate (amend / cancel / timeout); each shipment is billed
separately (merchandise + 10% tax + $10 shipping); a cumulative per-customer
spending limit and maintenance mode can reject all charges; shipments are
delivered; order outcomes follow the official state semantics:
``completed`` / ``failed`` / ``cancelled`` / ``timedOut``.

Three conditions share the same 8 orders, gold policy, customer script and
quality rules:

- ``single_agent``: one generalist handles the whole order.
- ``temporal_only``: the multi-role OMS workflow without the controller.
- ``attention_org``: the same multi-role workflow with the homeostatic controller.

The official Go/Docker/MongoDB integration test suite is not executed by this
Python campaign; the campaign mirrors its order-state semantics with synthetic
records and deterministic postconditions. It is not a statistically powered
benchmark.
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
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from .activities import compress_agent_context, run_agent_step, write_run_artifacts
from .controller import window_focus_fraction
from .data import load_oms_campaign
from .evaluation import (
    CONTROLLER_ACTION_KEYS,
    _active_lease_max,
    _approval_events,
    _focus_intervals,
    _load_jsonl,
    _mean,
    _percentile,
    _policy_parity_diff,
    _response_evidence,
)
from .models import AttentionOrgInput, AttentionOrgResult
from .plan import load_plan, load_policy
from .scoring import estimate_cost, normalize_answer
from .workflows import AttentionOrgWorkflow

ROOT = Path(__file__).resolve().parent.parent
SCENARIO_NAME = "oms_order_campaign_v3"
DATA_FILE = "oms_order_campaign_8.json"
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
CONDITIONS: dict[str, dict[str, str]] = {
    "single_agent": {
        "plan": "oms_order_single_v3.json",
        "policy": "policy_oms_single_v3.json",
    },
    "temporal_only": {
        "plan": "oms_order_org_v3.json",
        "policy": "policy_oms_temporal_only_v3.json",
    },
    "attention_org": {
        "plan": "oms_order_org_v3.json",
        "policy": "policy_oms_homeostatic_v3.json",
    },
}
ORDER_CONDITIONS = ["temporal_only", "attention_org"]
ALL_CONDITIONS = ["single_agent", "temporal_only", "attention_org"]


def _expected_human_counts(labels: dict[str, dict[str, Any]]) -> dict[str, int]:
    keys = {label.get("customer_action") for label in labels.values()}
    return {
        "human_signals": sum(
            1
            for label in labels.values()
            if label.get("customer_action") in {"amend", "cancel"}
        ),
        "expiries": sum(
            1 for label in labels.values() if label.get("customer_action") == "none"
        ),
        "amend": sum(
            1 for label in labels.values() if label.get("customer_action") == "amend"
        ),
        "cancel": sum(
            1 for label in labels.values() if label.get("customer_action") == "cancel"
        ),
        "none": sum(
            1 for label in labels.values() if label.get("customer_action") == "none"
        ),
        "not_required": sum(
            1
            for label in labels.values()
            if label.get("customer_action") == "not_required"
        ),
    }


async def _run_scripted_human(
    handle: Any,
    labels: dict[str, dict[str, Any]],
    *,
    review_delay_seconds: float,
    sent: dict[str, dict[str, Any]],
    errors: list[str],
) -> None:
    """Play the customer at the amendment gate via Temporal Signals.

    amend -> approve; cancel -> reject; none -> leave the durable timer to
    expire; not_required -> there is no gate for that order.
    """

    action_to_decision = {"amend": "approved", "cancel": "rejected"}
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
            if request.get("step_id") != "customer_amendment":
                errors.append(f"unexpected approval step {request.get('step_id')!r} for {work_id}")
                continue
            action = labels.get(work_id, {}).get("customer_action", "none")
            decision = action_to_decision.get(action)
            if decision is None:
                continue
            if review_delay_seconds > 0:
                await asyncio.sleep(review_delay_seconds)
            try:
                await handle.signal(
                    "human_approval",
                    {
                        "approval_id": approval_id,
                        "approved": decision == "approved",
                        "note": f"scripted customer action: {action}",
                        "actor": "scenario-customer",
                    },
                )
            except Exception as exc:
                errors.append(
                    f"signal failed for {work_id}/{approval_id}: {type(exc).__name__}: {exc}"
                )
                continue
            sent[approval_id] = {
                "work_id": work_id,
                "step_id": "customer_amendment",
                "action": action,
                "approved": decision == "approved",
                "sent_at": time.time(),
            }
        await asyncio.sleep(0.1)


def _gate_state(
    human_events: list[dict[str, Any]],
    expected_action: str | None,
    notification_at: float | None,
) -> dict[str, Any]:
    events = [e for e in human_events if e.get("step_id") == "customer_amendment"]
    approvals = [e for e in events if e["kind"] == "human_approval"]
    expiries = [e for e in events if e["kind"] == "approval_expired"]
    if approvals:
        observed = "approved" if approvals[-1]["data"].get("approved") else "rejected"
    elif expiries:
        observed = "expired"
    else:
        observed = "not_reached"
    expected_observed = {
        "amend": "approved",
        "cancel": "rejected",
        "none": "expired",
        "not_required": "not_reached",
    }.get(expected_action or "", None)
    wait = None
    if notification_at is not None and events:
        wait = round(float(events[-1]["at"]) - float(notification_at), 6)
    return {
        "expected_action": expected_action,
        "observed": observed,
        "match": observed == expected_observed,
        "wait_seconds": wait,
        "approval_count": len(approvals),
        "expiry_count": len(expiries),
    }


def _observed_order_status(task_status: str, final_answer: str | None) -> str:
    if task_status == "completed":
        return final_answer or "unknown"
    if task_status == "rejected":
        return "cancelled"
    if task_status == "expired":
        return "timedOut"
    if task_status == "failed":
        return "failed"
    return "unknown"


def _decision_checks(
    *,
    condition: str,
    label: dict[str, Any],
    steps_by_key: dict[tuple[str, str], dict[str, Any]],
    work_id: str,
) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []

    def _add(step_id: str, expected: Any, observed: Any, label_text: str) -> None:
        if expected in (None, "not_reached"):
            return
        checks.append(
            {
                "step": step_id,
                "expected": expected,
                "observed": observed,
                "match": observed == expected,
                "label": label_text,
            }
        )

    def _answer(step_id: str) -> Any:
        step = steps_by_key.get((work_id, step_id), {})
        return (step.get("output") or {}).get("answer")

    if condition == "single_agent":
        triage_expected = (
            "needs_amendment"
            if label.get("expected_inventory") == "needs_amendment"
            else "in_stock"
        )
        _add("triage", triage_expected, _answer("triage"), "triage")
        _add(
            "resolution",
            label.get("expected_final_answer"),
            _answer("resolution"),
            "single resolution",
        )
    else:
        _add(
            "inventory_plan",
            label.get("expected_inventory"),
            _answer("inventory_plan"),
            "inventory disposition",
        )
        _add(
            "fraud_check",
            label.get("expected_fraud"),
            _answer("fraud_check"),
            "fraud/limit/maintenance",
        )
        _add("billing", label.get("expected_billing"), _answer("billing"), "per-shipment billing")
        _add("delivery", label.get("expected_delivery"), _answer("delivery"), "delivery")
        _add(
            "resolution",
            label.get("expected_final_answer"),
            _answer("resolution"),
            "order resolution",
        )
    return checks


def _quality(summary: dict[str, Any]) -> dict[str, Any]:
    score = summary["score"]
    return {
        "n_orders": score["n_orders"],
        "order_status_match": score["order_status_match"],
        "order_status_match_rate": score["order_status_match_rate"],
        "task_status_match": score["task_status_match"],
        "task_status_match_rate": score["task_status_match_rate"],
        "final_checked": score["final_checked"],
        "final_correct": score["final_correct"],
        "final_accuracy": score["final_accuracy"],
        "decision_checks_passed": score["decision_checks_passed"],
        "decision_checks_total": score["decision_checks_total"],
        "decisions_correct": score["decisions_correct"],
        "validation_failures": score["validation_failures"],
        "human_gate_matches": score["human_gate_matches"],
        "success_count": score["success_count"],
        "success_rate": score["success_rate"],
        "all_order_statuses_match": score["order_status_match"] == score["n_orders"],
        "all_task_statuses_match": score["task_status_match"] == score["n_orders"],
        "all_final_answers_correct": score["final_correct"] == score["final_checked"],
        "all_decisions_correct": score["decisions_correct"],
        "all_human_gates_match": score["human_gate_matches"] == score["n_orders"],
        "zero_validation_failures": score["validation_failures"] == 0,
    }


def _activation_gate_oms(
    summaries: dict[str, dict[str, Any]],
    expected_human_signals: int,
    expected_expiries: int,
    parity_diff: dict[str, tuple[Any, Any]],
) -> dict[str, Any]:
    temporal = summaries["temporal_only"]
    attention = summaries["attention_org"]
    single = summaries["single_agent"]
    temporal_actions = sum(
        temporal["loops"]["loop_counts"].get(key, 0) for key in CONTROLLER_ACTION_KEYS
    )
    attention_actions = sum(
        attention["loops"]["loop_counts"].get(key, 0) for key in CONTROLLER_ACTION_KEYS
    )
    qualities = {
        name: _quality(summaries[name]) for name in ALL_CONDITIONS
    }
    expected_sent = expected_human_signals
    human_ok = all(
        len(summaries[name]["human_script"]["sent"]) == expected_sent
        for name in ALL_CONDITIONS
    )
    errors = [
        error
        for name in ALL_CONDITIONS
        for error in summaries[name]["human_script"]["errors"]
    ]
    expiry_ok = all(
        summaries[name]["temporal"]["customer_expiries"] == expected_expiries
        for name in ALL_CONDITIONS
    )
    timeout_ok = all(
        summaries[name]["temporal"]["timeout_candidate_expired"]
        for name in ALL_CONDITIONS
    )
    def _perfect(q: dict[str, Any]) -> bool:
        return bool(
            q["all_order_statuses_match"]
            and q["all_task_statuses_match"]
            and q["all_final_answers_correct"]
            and q["all_decisions_correct"]
            and q["all_human_gates_match"]
            and q["zero_validation_failures"]
        )

    # The gate validates the controlled treatment comparison (temporal_only vs
    # attention_org) and protocol compliance in all three conditions. A
    # single-agent quality failure is a finding about the baseline, not invalid
    # evidence; it is reported separately.
    quality_ok = _perfect(qualities["temporal_only"]) and _perfect(
        qualities["attention_org"]
    )
    single_quality_ok = _perfect(qualities["single_agent"])
    gate = {
        "policy_parity_outside_controller_mode": not parity_diff,
        "temporal_only_controller_actions": temporal_actions,
        "temporal_only_zero_controller_actions": temporal_actions == 0,
        "attention_org_controller_actions": attention_actions,
        "attention_org_has_actuation": attention_actions > 0,
        "expected_human_signals": expected_human_signals,
        "expected_customer_expiries": expected_expiries,
        "human_signals_sent": {
            name: len(summaries[name]["human_script"]["sent"])
            for name in ALL_CONDITIONS
        },
        "human_signals_complete": human_ok,
        "human_script_errors": errors,
        "customer_expiries": {
            name: summaries[name]["temporal"]["customer_expiries"]
            for name in ALL_CONDITIONS
        },
        "customer_expiries_complete": expiry_ok,
        "timeout_candidate_expired": {
            name: summaries[name]["temporal"]["timeout_candidate_expired"]
            for name in ALL_CONDITIONS
        },
        "timeout_candidate_expired_all": timeout_ok,
        "quality": qualities,
        "quality_gate_valid": quality_ok,
        "single_agent_quality_gate": single_quality_ok,
    }
    gate["valid"] = bool(
        gate["policy_parity_outside_controller_mode"]
        and gate["temporal_only_zero_controller_actions"]
        and gate["attention_org_has_actuation"]
        and human_ok
        and not errors
        and expiry_ok
        and timeout_ok
        and quality_ok
    )
    return gate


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
        final_step = steps_by_key.get((work_id, "resolution"), {})
        final_output = final_step.get("output") or {}
        final_answer = final_output.get("answer")
        expected_final = label.get("expected_final_answer")
        if expected_final is None:
            final_correct: bool | None = None
        else:
            final_correct = normalize_answer(final_answer or "") == normalize_answer(
                str(expected_final)
            )
        observed_order_status = _observed_order_status(task.status, final_answer)
        expected_order_status = label.get("expected_order_status")
        order_status_match = observed_order_status == expected_order_status
        expected_task_status = label.get("expected_task_status")
        task_status_match = task.status == expected_task_status
        human_events = approvals_by_work.get(work_id, [])
        notif = notifications_by_work.get(work_id, [])
        notif_at = next(
            (float(e["at"]) for e in notif if e.get("step_id") == "customer_amendment"),
            None,
        )
        gate = _gate_state(human_events, label.get("customer_action"), notif_at)
        checks = _decision_checks(
            condition=condition,
            label=label,
            steps_by_key=steps_by_key,
            work_id=work_id,
        )
        success = bool(
            order_status_match
            and task_status_match
            and (final_correct is not False)
            and gate["match"]
            and all(check["match"] for check in checks)
        )
        orders.append(
            {
                "work_id": work_id,
                "customer_id": label.get("customer_id"),
                "expected_order_status": expected_order_status,
                "observed_order_status": observed_order_status,
                "order_status_match": order_status_match,
                "expected_task_status": expected_task_status,
                "task_status": task.status,
                "task_status_match": task_status_match,
                "expected_final_answer": expected_final,
                "final_answer": final_answer,
                "final_correct": final_correct,
                "expected_customer_action": label.get("customer_action"),
                "customer_observed": gate["observed"],
                "customer_gate_match": gate["match"],
                "human_approval_wait_seconds": gate["wait_seconds"],
                "decision_checks": checks,
                "expected_shipments": label.get("expected_shipments"),
                "expected_subtotal": label.get("expected_subtotal"),
                "expected_charges": label.get("expected_charges"),
                "task_error": task.error,
                "final_step_status": final_step.get("status"),
                "prompt_tokens": task.prompt_tokens,
                "completion_tokens": task.completion_tokens,
                "success": success,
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

    actual_pressures: list[float] = []
    per_step: dict[str, dict[str, float]] = {}
    per_step_skipped: dict[str, int] = {}
    for step in steps:
        step_id = step.get("step_id")
        if step_id and step.get("status") == "skipped":
            per_step_skipped[step_id] = per_step_skipped.get(step_id, 0) + 1
        budget = int(step.get("attention_budget_tokens", 0) or 0)
        if budget <= 0:
            continue
        values = []
        for call in step.get("call_log") or []:
            if call.get("kind") != "infer" or not call.get("usage"):
                continue
            prompt_tokens = int(call["usage"].get("prompt_tokens", 0) or 0)
            if prompt_tokens > 0:
                actual_pressures.append(prompt_tokens / budget)
                values.append(prompt_tokens / budget)
        if step_id and values:
            row = per_step.setdefault(step_id, {"mean": 0.0, "max": 0.0, "calls": 0})
            row["mean"] += sum(values)
            row["max"] = max(row["max"], max(values))
            row["calls"] += len(values)
    for row in per_step.values():
        row["mean"] = round(row["mean"] / max(1, int(row["calls"])), 6)
        row["calls"] = int(row["calls"])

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
                intervals, now=sample, window_seconds=float(policy["focus_window_seconds"])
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
        ledger=ledger, steps_by_key=steps_by_key, result=result, policy=policy
    )
    response["loop_counts"]["conditional_steps_skipped"] = event_counts.get("step_skipped", 0)
    response["loop_counts"]["validation_failures"] = int(
        result.metrics.get("total_validation_failures", 0)
    )

    order_match = sum(1 for o in orders if o["order_status_match"])
    task_match = sum(1 for o in orders if o["task_status_match"])
    final_checked = sum(1 for o in orders if o["expected_final_answer"] is not None)
    final_correct = sum(1 for o in orders if o["final_correct"] is True)
    checks = [check for o in orders for check in o["decision_checks"]]
    checks_passed = sum(1 for check in checks if check["match"])
    success_count = sum(1 for o in orders if o["success"])
    validation_failures = int(result.metrics.get("total_validation_failures", 0))
    order_status_counts: dict[str, int] = defaultdict(int)
    task_status_counts: dict[str, int] = defaultdict(int)
    customer_counts: dict[str, int] = defaultdict(int)
    for o in orders:
        order_status_counts[o["observed_order_status"]] += 1
        task_status_counts[o["task_status"]] += 1
        customer_counts[o["customer_observed"]] += 1

    approval_events_payload = [
        {
            "work_id": event.get("work_id"),
            "step_id": event.get("step_id"),
            "kind": event["kind"],
            "at": event["at"],
            "data": event["data"],
        }
        for event in ledger
        if event["kind"] in {"human_approval", "approval_expired"}
    ]
    customer_approvals = sum(
        1
        for event in approval_events_payload
        if event["kind"] == "human_approval" and event["data"].get("approved")
    )
    customer_rejections = sum(
        1
        for event in approval_events_payload
        if event["kind"] == "human_approval" and not event["data"].get("approved")
    )
    customer_expiries = sum(
        1 for event in approval_events_payload if event["kind"] == "approval_expired"
    )
    timeout_candidates = [
        work_id
        for work_id, label in labels.items()
        if label.get("customer_action") == "none"
    ]
    by_id = {o["work_id"]: o for o in orders}
    timeout_expired = all(
        by_id[work_id]["customer_observed"] == "expired" for work_id in timeout_candidates
    )
    human_waits = [
        o["human_approval_wait_seconds"]
        for o in orders
        if o["human_approval_wait_seconds"] is not None
    ]

    return {
        "condition": condition,
        "provider": provider,
        "model": model,
        "policy_controller_mode": policy.get("controller_mode"),
        "plan": campaign.get("plan_by_condition", {}).get(condition),
        "policy_summary": {
            "context_pressure_low": lower,
            "context_pressure_high": high,
            "context_pressure_hard_high": hard,
            "max_concurrent_leases": policy.get("max_concurrent_leases"),
            "approval_timeout_seconds": policy.get("approval_timeout_seconds"),
            "require_human_approval": policy.get("require_human_approval"),
            "token_budget_tokens": policy.get("token_budget_tokens"),
        },
        "orders": orders,
        "score": {
            "n_orders": len(orders),
            "order_status_match": order_match,
            "order_status_match_rate": round(order_match / max(1, len(orders)), 6),
            "task_status_match": task_match,
            "task_status_match_rate": round(task_match / max(1, len(orders)), 6),
            "final_checked": final_checked,
            "final_correct": final_correct,
            "final_accuracy": round(final_correct / max(1, final_checked), 6),
            "decision_checks_passed": checks_passed,
            "decision_checks_total": len(checks),
            "decisions_correct": checks_passed == len(checks),
            "success_count": success_count,
            "success_rate": round(success_count / max(1, len(orders)), 6),
            "validation_failures": validation_failures,
            "human_gate_matches": sum(1 for o in orders if o["customer_gate_match"]),
            "order_status_counts": dict(order_status_counts),
            "task_status_counts": dict(task_status_counts),
            "customer_observed_counts": dict(customer_counts),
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
            "validation_failures": validation_failures,
            "evidence_items_grounded": int(
                result.metrics.get("evidence_items_grounded", 0)
            ),
            "mean_focus_duty": round(_mean(list(focus_duty.values())), 6),
            "max_window_focus_fraction": {
                k: round(v, 6) for k, v in sorted(max_window_focus.items())
            },
            "mean_window_focus_fraction": round(_mean(focus_samples), 6),
            "max_active_leases": _active_lease_max(ledger),
            "per_step": per_step,
            "per_step_skipped": per_step_skipped,
            "conditional_skips": sum(per_step_skipped.values()),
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
            "human_approval_wait_seconds": {
                "values": human_waits,
                "mean": round(_mean(human_waits), 6),
            },
            "ledger_event_counts": dict(sorted(event_counts.items())),
        },
        "temporal": {
            "durable_human_approval_signals": event_counts.get("human_approval", 0),
            "durable_approval_expiries": event_counts.get("approval_expired", 0),
            "customer_approvals": customer_approvals,
            "customer_rejections": customer_rejections,
            "customer_expiries": customer_expiries,
            "approval_timeout_seconds": policy.get("approval_timeout_seconds"),
            "timeout_candidate": timeout_candidates[0] if timeout_candidates else None,
            "timeout_candidate_expired": timeout_expired,
            "approval_events": approval_events_payload,
            "step_statuses": {
                step_id: {
                    status: sum(
                        1
                        for step in steps
                        if step.get("step_id") == step_id and step.get("status") == status
                    )
                    for status in sorted(
                        {
                            step.get("status")
                            for step in steps
                            if step.get("step_id") == step_id
                        }
                    )
                }
                for step_id in [
                    "triage",
                    "intake",
                    "inventory_plan",
                    "customer_amendment",
                    "fraud_check",
                    "billing",
                    "delivery",
                    "resolution",
                ]
            },
        },
        "loops": response,
        "human_script": {
            "sent_count": len(human_sent),
            "sent": human_sent,
        },
        "workflow_metrics": result.metrics,
    }


def _fmt(value: float, digits: int = 3) -> str:
    return f"{value:.{digits}f}"


def _pct(value: float) -> str:
    return f"{value * 100:.1f}%"


def _write_report(
    eval_dir: Path,
    *,
    eval_id: str,
    provider: str,
    model: str,
    summaries: dict[str, dict[str, Any]],
    campaign: dict[str, Any],
    elapsed_seconds: float,
    gate: dict[str, Any],
) -> None:
    single = summaries["single_agent"]
    base = summaries["temporal_only"]
    org = summaries["attention_org"]
    L: list[str] = []
    add = L.append
    add(f"# OMS order-management campaign — {eval_id}")
    add("")
    add(
        "Adapted from Temporal's official **OMS — Order Management System** reference application "
        "(`temporalio/reference-app-orders-go`, MIT): split shipments per warehouse; out-of-stock "
        "amendment + customer action (amend/cancel/timeout); per-shipment billing (merchandise + 10% "
        "tax + $10 shipping); cumulative per-customer spending limit; maintenance mode; delivery; "
        "order outcomes `completed` / `failed` / `cancelled` / `timedOut`. Records are synthetic; "
        "the official Go/Docker/MongoDB integration tests are not executed by this Python campaign — "
        "the campaign mirrors their order-state semantics locally."
    )
    add("")
    add(f"- scenario: `{campaign.get('scenario')}`; 8 orders; timeout: 8s")
    add(f"- run id: `{eval_id}`; provider/model: `{provider}` / `{model}`")
    add(f"- elapsed: {elapsed_seconds:.1f}s; three conditions: single_agent, temporal_only, attention_org")
    add("")
    add("## Result")
    add("")
    add("| Metric | single_agent | temporal_only | attention_org |")
    add("|---|---:|---:|---:|")
    add(
        f"| Order status correct (completed/failed/cancelled/timedOut) | "
        f"{single['score']['order_status_match']}/8 | {base['score']['order_status_match']}/8 | "
        f"**{org['score']['order_status_match']}/8** |"
    )
    add(
        f"| Task outcome correct (completed/rejected/expired) | {single['score']['task_status_match']}/8 | "
        f"{base['score']['task_status_match']}/8 | **{org['score']['task_status_match']}/8** |"
    )
    add(
        f"| Reached final answers correct | {single['score']['final_correct']}/{single['score']['final_checked']} | "
        f"{base['score']['final_correct']}/{base['score']['final_checked']} | "
        f"**{org['score']['final_correct']}/{org['score']['final_checked']}** |"
    )
    add(
        f"| Decision checks passed | {single['score']['decision_checks_passed']}/{single['score']['decision_checks_total']} | "
        f"{base['score']['decision_checks_passed']}/{base['score']['decision_checks_total']} | "
        f"**{org['score']['decision_checks_passed']}/{org['score']['decision_checks_total']}** |"
    )
    add(
        f"| Customer gates matched | {single['score']['human_gate_matches']}/8 | "
        f"{base['score']['human_gate_matches']}/8 | **{org['score']['human_gate_matches']}/8** |"
    )
    add(
        f"| Validation failures | {single['score']['validation_failures']} | {base['score']['validation_failures']} | "
        f"**{org['score']['validation_failures']}** |"
    )
    add(
        f"| **Success rate** | {_pct(single['score']['success_rate'])} | {_pct(base['score']['success_rate'])} | "
        f"**{_pct(org['score']['success_rate'])}** |"
    )
    add("")
    add("## Attention (actual context pressure)")
    add("")
    add("| Metric | single_agent | temporal_only | attention_org |")
    add("|---|---:|---:|---:|")
    add(
        f"| Peak actual pressure | {_fmt(single['attention']['max_actual_pressure'])} | "
        f"{_fmt(base['attention']['max_actual_pressure'])} | **{_fmt(org['attention']['max_actual_pressure'])}** |"
    )
    add(
        f"| Mean actual pressure | {_fmt(single['attention']['mean_actual_pressure'])} | "
        f"{_fmt(base['attention']['mean_actual_pressure'])} | **{_fmt(org['attention']['mean_actual_pressure'])}** |"
    )
    add(
        f"| Calls above high ({base['policy_summary']['context_pressure_high']}) | "
        f"{single['attention']['calls_over_high']} | {base['attention']['calls_over_high']} | "
        f"{org['attention']['calls_over_high']} |"
    )
    add(
        f"| Calls above hard ({base['policy_summary']['context_pressure_hard_high']}) | "
        f"{single['attention']['calls_over_hard']} | {base['attention']['calls_over_hard']} | "
        f"{org['attention']['calls_over_hard']} |"
    )
    add("")
    add("## Token envelope")
    add("")
    add("| Metric | single_agent | temporal_only | attention_org |")
    add("|---|---:|---:|---:|")
    add(
        f"| Inference calls | {single['attention']['n_infer_calls']} | {base['attention']['n_infer_calls']} | "
        f"{org['attention']['n_infer_calls']} |"
    )
    add(
        f"| Total tokens | {single['tokens']['total_tokens']} | {base['tokens']['total_tokens']} | "
        f"**{org['tokens']['total_tokens']}** |"
    )
    add(
        f"| Extra tokens vs temporal_only | {single['tokens']['total_tokens'] - base['tokens']['total_tokens']:+d} | — | "
        f"**{org['tokens']['total_tokens'] - base['tokens']['total_tokens']:+d}** |"
    )
    add("")
    add("## Control actions (attention_org)")
    add("")
    add("| Action | Count |")
    add("|---|---:|")
    for key in [
        "context_compressed",
        "context_compression_rejected",
        "concurrency_limit_changes",
        "cooldowns",
        "fairness_boost_grants",
        "fairness_guaranteed_grants",
        "quality_guard_engaged",
        "conditional_steps_skipped",
    ]:
        add(f"| {key} | {org['loops']['loop_counts'].get(key, 0)} |")
    add("")
    add("## Per-order outcomes (attention_org)")
    add("")
    add("| Order | Customer | Order status (gold) | Task outcome (gold) | Final answer (gold) | Customer action (gold) | Manager? | Match |")
    add("|---|---|---|---|---|---|---|---|")
    for o in org["orders"]:
        add(
            f"| {o['work_id']} | {o['customer_id']} | {o['observed_order_status']} ({o['expected_order_status']}) | "
            f"{o['task_status']} ({o['expected_task_status']}) | {o['final_answer'] or '—'} "
            f"({o['expected_final_answer'] or '—'}) | {o['customer_observed']} "
            f"({o['expected_customer_action']}) | — | {'yes' if o['success'] else 'NO'} |"
        )
    add("")
    add("## Per-step attention (attention_org)")
    add("")
    add("| Step | Mean | Max | Calls | Skipped |")
    add("|---|---:|---:|---:|---:|")
    for step_id, row in sorted(org["attention"].get("per_step", {}).items()):
        add(
            f"| {step_id} | {_fmt(row['mean'])} | {_fmt(row['max'])} | {int(row['calls'])} | "
            f"{org['attention'].get('per_step_skipped', {}).get(step_id, 0)} |"
        )
    add("")
    add("## Activation / quality gate")
    add("")
    add("```json")
    add(json.dumps(gate, ensure_ascii=False, indent=2))
    add("```")
    add("")
    add("## Notes")
    add("")
    add("- `single_agent` sees the whole order's records and policy; `temporal_only` and `attention_org` use the same 8 orders, gold policy, customer script and quality rules with role-scoped agents.")
    add("- Official OMS integration tests (`Test_Order`, etc.) require Go + Docker + MongoDB; this local machine has Go (unit tests pass) but no Docker/WSL2, so the campaign mirrors official state semantics instead of executing the Go integration suite.")
    add("- All data, policy text, gold labels and customer actions are synthetic; no Go source is copied.")
    add("")
    (eval_dir / "eval_report.md").write_text("\n".join(L) + "\n", encoding="utf-8")


async def run(args: argparse.Namespace) -> None:
    artifact_root = Path(args.artifact_root).resolve()
    if args.run_id:
        if not _RUN_ID_RE.fullmatch(args.run_id):
            raise SystemExit("run-id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
        eval_id = args.run_id
        eval_dir = artifact_root / eval_id
        if eval_dir.exists():
            raise SystemExit(f"evaluation directory already exists: {eval_dir}")
    else:
        eval_id = "eval-oms-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        eval_dir = artifact_root / eval_id
        suffix = 1
        while eval_dir.exists():
            suffix += 1
            eval_id = f"{eval_id}-{suffix}"
            eval_dir = artifact_root / eval_id
    eval_dir.mkdir(parents=True, exist_ok=False)

    orders, campaign = load_oms_campaign(ROOT / "data" / DATA_FILE)
    data_sha256 = hashlib.sha256((ROOT / "data" / DATA_FILE).read_bytes()).hexdigest()
    campaign["data_sha256"] = data_sha256
    campaign["plan_by_condition"] = {
        name: spec["plan"] for name, spec in CONDITIONS.items()
    }
    labels = campaign["labels"]
    plans = {
        name: load_plan(ROOT / "plans" / spec["plan"])
        for name, spec in CONDITIONS.items()
    }
    preflight_policies = {
        name: load_policy(ROOT / "plans" / spec["policy"])
        for name, spec in CONDITIONS.items()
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
        task_queue = "attention-oms-eval-" + uuid.uuid4().hex
        worker = Worker(
            env.client,
            task_queue=task_queue,
            workflows=[AttentionOrgWorkflow],
            activities=[run_agent_step, compress_agent_context, write_run_artifacts],
            max_concurrent_activities=8,
        )
        summaries: dict[str, dict[str, Any]] = {}
        async with worker:
            for condition in ALL_CONDITIONS:
                spec = CONDITIONS[condition]
                base_policy = preflight_policies[condition]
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
                        policy, approval_timeout_seconds=args.approval_timeout_seconds
                    )
                inp = AttentionOrgInput(
                    run_id=condition,
                    work_orders=orders,
                    plan=plans[condition],
                    policy=policy,
                    artifact_root=str(eval_dir),
                )
                workflow_id = f"attention-oms-{eval_id}-{condition}"
                print(
                    f"[{condition}] starting workflow {workflow_id} "
                    f"({len(orders)} orders, plan={plans[condition].name})",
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
                    f"[{condition}] done: order_status={summary['score']['order_status_match']}/8 "
                    f"task={summary['score']['task_status_match']}/8 "
                    f"final={summary['score']['final_correct']}/{summary['score']['final_checked']} "
                    f"success={summary['score']['success_count']}/8 "
                    f"tokens={summary['tokens']['total_tokens']} "
                    f"wall={summary['duration_seconds']:.1f}s "
                    f"peak={summary['attention']['max_actual_pressure']:.3f} "
                    f"mean={summary['attention']['mean_actual_pressure']:.3f}",
                    flush=True,
                )
        elapsed = (datetime.now(timezone.utc) - started).total_seconds()
        actual_model = next(
            (summary["model"] for summary in summaries.values() if summary.get("model")),
            "",
        )
        expected = _expected_human_counts(labels)
        gate = _activation_gate_oms(
            summaries,
            expected["human_signals"],
            expected["expiries"],
            parity_diff,
        )
        payload = {
            "scenario": SCENARIO_NAME,
            "run_id": eval_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "provider": args.provider,
            "model": actual_model or args.model or "policy-default",
            "conditions": ALL_CONDITIONS,
            "activation_gate": gate,
            "campaign": {
                "title": campaign.get("title"),
                "adapted_from": campaign.get("adapted_from"),
                "n_orders": len(orders),
                "expected_human": expected,
                "timeout_candidate": summaries["attention_org"]["temporal"]["timeout_candidate"],
                "customer_action_timeout_seconds": campaign.get("customer_action_timeout_seconds"),
                "data_sha256": data_sha256,
                "rules": campaign.get("rules", {}),
                "labels": labels,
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
            summaries=summaries,
            campaign=campaign,
            elapsed_seconds=elapsed,
            gate=gate,
        )
        print(f"Evaluation directory: {eval_dir}", flush=True)
        print(
            f"Activation gate: valid={gate['valid']} "
            f"static_actions={gate['temporal_only_controller_actions']} "
            f"attention_actions={gate['attention_org_controller_actions']} "
            f"quality={gate['quality_gate_valid']}",
            flush=True,
        )
        if args.provider == "deepseek" and not gate["valid"]:
            raise SystemExit(
                "evaluation written but NOT valid evidence: gate failed; "
                "see activation_gate in eval_summary.json"
            )
    finally:
        await env.shutdown()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the OMS order-management campaign on AttentionOrg v3"
    )
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--provider", default="mock", choices=["mock", "deepseek"])
    parser.add_argument("--model", default=None)
    parser.add_argument("--artifact-root", default=str(ROOT / "runs"))
    parser.add_argument("--timeout-seconds", type=float, default=900.0)
    parser.add_argument("--mock-latency-seconds", type=float, default=0.05)
    parser.add_argument("--human-review-delay-seconds", type=float, default=0.2)
    parser.add_argument("--approval-timeout-seconds", type=float, default=None)
    return parser


if __name__ == "__main__":
    asyncio.run(run(build_parser().parse_args()))
