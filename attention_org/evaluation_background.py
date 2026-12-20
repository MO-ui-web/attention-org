"""Single-scenario evaluation: Background Check campaign (v3).

Adapted from Temporal's official Background Check reference application
(``temporalio/background-checks``): candidate consent is a durable
mid-workflow human gate; the SSN trace and the package tier conditionally
activate federal/state criminal, motor vehicle, and employment verification
checks; an adjudicator applies the policy; a hiring manager approves or
rejects the recommendation at a second durable human gate with a durable
expiry timer.

Two conditions share the same plan, prompts, model, synthetic data, human
script, and Temporal runtime:

- ``temporal_only``: fixed scheduling/concurrency, no attention controller.
- ``attention_org``: the same workflow with the homeostatic controller.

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
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from .activities import compress_agent_context, run_agent_step, write_run_artifacts
from .controller import window_focus_fraction
from .data import load_background_campaign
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
SCENARIO_NAME = "background_check_campaign_v1"
PLAN_FILE = "background_check_org_v3.json"
DATA_FILE = "background_check_campaign_8.json"
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
CONDITIONS = {
    "temporal_only": "policy_background_temporal_only_v3.json",
    "attention_org": "policy_background_homeostatic_v3.json",
}


async def _run_scripted_human(
    handle: Any,
    labels: dict[str, dict[str, Any]],
    *,
    consent_step_id: str,
    final_step_id: str,
    review_delay_seconds: float,
    sent: dict[str, dict[str, Any]],
    errors: list[str],
) -> None:
    """Play both human roles via Temporal Signals.

    - Candidate consent gate: approve = candidate consents; reject = declines;
      no signal = the durable consent timer expires.
    - Hiring manager gate: approve/reject the adjudication; no signal = the
      durable approval timer expires.

    Decisions come from the scenario's gold human script, never from the model
    recommendation. A scripted human never fabricates a decision.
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
            step_id = request.get("step_id")
            if approval_id in sent:
                continue
            label = labels.get(work_id, {})
            if step_id == consent_step_id:
                decision = label.get("consent_decision", "none")
                gate = "consent"
                actor = "scenario-candidate"
            elif step_id == final_step_id:
                decision = label.get("final_decision", "none")
                gate = "hiring_manager"
                actor = "scenario-hiring-manager"
            else:
                errors.append(f"unexpected approval step {step_id!r} for {work_id}")
                continue
            if decision not in {"approved", "rejected"}:
                # Timeout candidate: deliberately leave this approval unanswered.
                continue
            if review_delay_seconds > 0:
                await asyncio.sleep(review_delay_seconds)
            try:
                await handle.signal(
                    "human_approval",
                    {
                        "approval_id": approval_id,
                        "approved": decision == "approved",
                        "note": f"scripted {gate} decision: {decision}",
                        "actor": actor,
                    },
                )
            except Exception as exc:
                errors.append(
                    f"signal failed for {work_id}/{approval_id}: {type(exc).__name__}: {exc}"
                )
                continue
            sent[approval_id] = {
                "work_id": work_id,
                "step_id": step_id,
                "gate": gate,
                "approved": decision == "approved",
                "sent_at": time.time(),
            }
        await asyncio.sleep(0.1)


def _expected_human_counts(labels: dict[str, dict[str, Any]]) -> dict[str, int]:
    consent_signals = sum(
        1 for label in labels.values() if label.get("consent_decision") in {"approved", "rejected"}
    )
    final_signals = sum(
        1 for label in labels.values() if label.get("final_decision") in {"approved", "rejected"}
    )
    consent_expiries = sum(
        1 for label in labels.values() if label.get("consent_decision") == "none"
    )
    final_expiries = sum(
        1 for label in labels.values() if label.get("final_decision") == "none"
    )
    return {
        "human_signals": consent_signals + final_signals,
        "consent_signals": consent_signals,
        "final_signals": final_signals,
        "consent_expiries": consent_expiries,
        "final_expiries": final_expiries,
        "expiries": consent_expiries + final_expiries,
    }


def _activation_gate_background(
    summaries: dict[str, dict[str, Any]],
    expected_human_signals: int,
    expected_consent_expiries: int,
    expected_final_expiries: int,
    parity_diff: dict[str, tuple[Any, Any]],
) -> dict[str, Any]:
    """Evidence-validity + success gate for the Background Check campaign."""

    temporal = summaries["temporal_only"]
    attention = summaries["attention_org"]
    temporal_actions = sum(
        temporal["loops"]["loop_counts"].get(key, 0) for key in CONTROLLER_ACTION_KEYS
    )
    attention_actions = sum(
        attention["loops"]["loop_counts"].get(key, 0) for key in CONTROLLER_ACTION_KEYS
    )
    temporal_human_errors = temporal["human_script"]["errors"]
    attention_human_errors = attention["human_script"]["errors"]
    expected_expiries = expected_consent_expiries + expected_final_expiries

    def _quality(summary: dict[str, Any]) -> dict[str, Any]:
        score = summary["score"]
        return {
            "n_candidates": score["n_candidates"],
            "outcome_match": score["outcome_match"],
            "outcome_match_rate": score["outcome_match_rate"],
            "recommendation_correct": score["recommendation_correct"],
            "recommendation_checked": score["recommendation_checked"],
            "recommendation_accuracy": score["recommendation_accuracy"],
            "success_rate": score["success_rate"],
            "validation_failures": score["validation_failures"],
            "all_outcomes_match": score["outcome_match"] == score["n_candidates"],
            "all_recommendations_correct": (
                score["recommendation_correct"] == score["recommendation_checked"]
            ),
            "zero_validation_failures": score["validation_failures"] == 0,
            "human_gate_matches": score["human_gate_matches"],
            "all_human_gates_match": score["human_gate_matches"] == score["n_candidates"],
        }

    temporal_quality = _quality(temporal)
    attention_quality = _quality(attention)
    temporal_temporal = temporal["temporal"]
    attention_temporal = attention["temporal"]
    gate = {
        "policy_parity_outside_controller_mode": not parity_diff,
        "temporal_only_controller_actions": temporal_actions,
        "temporal_only_zero_controller_actions": temporal_actions == 0,
        "attention_org_controller_actions": attention_actions,
        "attention_org_has_actuation": attention_actions > 0,
        "expected_human_signals": expected_human_signals,
        "temporal_only_human_signals_sent": len(temporal["human_script"]["sent"]),
        "attention_org_human_signals_sent": len(attention["human_script"]["sent"]),
        "human_signals_complete": (
            len(temporal["human_script"]["sent"]) == expected_human_signals
            and len(attention["human_script"]["sent"]) == expected_human_signals
        ),
        "human_script_errors": temporal_human_errors + attention_human_errors,
        "expected_consent_expiries": expected_consent_expiries,
        "expected_final_expiries": expected_final_expiries,
        "expected_approval_expiries": expected_expiries,
        "temporal_only_consent_expiries": temporal_temporal["consent_expiries"],
        "temporal_only_final_expiries": temporal_temporal["final_expiries"],
        "temporal_only_approval_expiries": temporal_temporal["durable_approval_expiries"],
        "attention_org_consent_expiries": attention_temporal["consent_expiries"],
        "attention_org_final_expiries": attention_temporal["final_expiries"],
        "attention_org_approval_expiries": attention_temporal["durable_approval_expiries"],
        "approval_expiries_complete": (
            temporal_temporal["consent_expiries"] == expected_consent_expiries
            and temporal_temporal["final_expiries"] == expected_final_expiries
            and attention_temporal["consent_expiries"] == expected_consent_expiries
            and attention_temporal["final_expiries"] == expected_final_expiries
        ),
        "timeout_candidates_expired_both": (
            temporal_temporal["timeout_candidates_expired"]
            and attention_temporal["timeout_candidates_expired"]
        ),
        "temporal_only_quality": temporal_quality,
        "attention_org_quality": attention_quality,
        "quality_gate_valid": bool(
            temporal_quality["all_outcomes_match"]
            and temporal_quality["all_recommendations_correct"]
            and temporal_quality["all_human_gates_match"]
            and temporal_quality["zero_validation_failures"]
            and attention_quality["all_outcomes_match"]
            and attention_quality["all_recommendations_correct"]
            and attention_quality["all_human_gates_match"]
            and attention_quality["zero_validation_failures"]
        ),
    }
    gate["valid"] = bool(
        gate["policy_parity_outside_controller_mode"]
        and gate["temporal_only_zero_controller_actions"]
        and gate["attention_org_has_actuation"]
        and gate["human_signals_complete"]
        and not gate["human_script_errors"]
        and gate["approval_expiries_complete"]
        and gate["timeout_candidates_expired_both"]
        and gate["quality_gate_valid"]
    )
    return gate


def _gate_state(
    human_events: list[dict[str, Any]],
    step_id: str,
    expected: str | None,
    notification_at: float | None,
) -> dict[str, Any]:
    events = [event for event in human_events if event.get("step_id") == step_id]
    approval_events = [event for event in events if event["kind"] == "human_approval"]
    expiry_events = [event for event in events if event["kind"] == "approval_expired"]
    if approval_events:
        observed = "approved" if approval_events[-1]["data"].get("approved") else "rejected"
    elif expiry_events:
        observed = "expired"
    else:
        observed = "not_reached"
    if expected == "none":
        match = observed == "expired"
    elif expected in {"approved", "rejected"}:
        match = observed == expected
    else:
        match = observed == "not_reached" if expected == "not_reached" else False
    wait = None
    if notification_at is not None and events:
        wait = round(float(events[-1]["at"]) - float(notification_at), 6)
    return {
        "expected": expected,
        "observed": observed,
        "match": match,
        "wait_seconds": wait,
        "approval_count": len(approval_events),
        "expiry_count": len(expiry_events),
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
    final_step_id = campaign.get("final_step_id", "adjudication")
    consent_step_id = campaign.get("consent_step_id", "consent_packet")
    duration = max(1e-9, result.finished_at - result.started_at)

    steps_by_key = {(step["work_id"], step["step_id"]): step for step in steps}
    task_by_work = {task.work_id: task for task in result.task_results}
    approvals_by_work = _approval_events(ledger)
    notifications_by_work: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in ledger:
        if event["kind"] == "human_notification" and event.get("work_id"):
            notifications_by_work[event["work_id"]].append(event)

    candidates: list[dict[str, Any]] = []
    for work_id, label in labels.items():
        task = task_by_work[work_id]
        final_step = steps_by_key.get((work_id, final_step_id), {})
        final_output = final_step.get("output") or {}
        recommendation = final_output.get("answer")
        normalized_recommendation = (
            normalize_answer(recommendation) if recommendation is not None else None
        )
        expected_final_answer = label.get("expected_final_answer")
        reached_adjudication = bool(label.get("reached_adjudication"))
        if expected_final_answer is None:
            recommendation_correct: bool | None = None
        else:
            recommendation_correct = normalized_recommendation == normalize_answer(
                expected_final_answer
            )
        expected_outcome = label.get("expected_outcome")
        outcome_match = task.status == expected_outcome
        human_events = approvals_by_work.get(work_id, [])
        notif = notifications_by_work.get(work_id, [])
        consent_notif_at = next(
            (float(e["at"]) for e in notif if e.get("step_id") == consent_step_id), None
        )
        final_notif_at = next(
            (float(e["at"]) for e in notif if e.get("step_id") == final_step_id), None
        )
        consent_gate = _gate_state(
            human_events, consent_step_id, label.get("consent_decision"), consent_notif_at
        )
        final_gate = _gate_state(
            human_events, final_step_id, label.get("final_decision"), final_notif_at
        )
        waits = [
            gate["wait_seconds"]
            for gate in (consent_gate, final_gate)
            if gate["wait_seconds"] is not None
        ]
        candidates.append(
            {
                "work_id": work_id,
                "tier": label.get("tier"),
                "expected_outcome": expected_outcome,
                "expected_final_answer": expected_final_answer,
                "reached_adjudication": reached_adjudication,
                "recommendation": recommendation,
                "recommendation_correct": recommendation_correct,
                "task_status": task.status,
                "outcome_match": outcome_match,
                "consent_expected": label.get("consent_decision"),
                "consent_observed": consent_gate["observed"],
                "consent_gate_match": consent_gate["match"],
                "final_expected": label.get("final_decision"),
                "final_observed": final_gate["observed"],
                "final_gate_match": final_gate["match"],
                "human_gate_match": consent_gate["match"] and final_gate["match"],
                "human_approval_waits_seconds": waits,
                "recommendation_evidence_count": len(final_output.get("evidence") or []),
                "final_step_status": final_step.get("status"),
                "final_step_error": final_step.get("error"),
                "task_error": task.error,
                "prompt_tokens": task.prompt_tokens,
                "completion_tokens": task.completion_tokens,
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
    response["loop_counts"]["conditional_steps_skipped"] = event_counts.get(
        "step_skipped", 0
    )
    response["loop_counts"]["validation_failures"] = int(
        result.metrics.get("total_validation_failures", 0)
    )

    recommendation_checked = sum(
        1 for c in candidates if c["recommendation_correct"] is not None
    )
    recommendations_correct = sum(
        1 for c in candidates if c["recommendation_correct"] is True
    )
    outcomes_matched = sum(1 for c in candidates if c["outcome_match"])
    success_count = sum(
        1
        for c in candidates
        if c["outcome_match"] and c["recommendation_correct"] is not False
    )
    validation_failures = int(result.metrics.get("total_validation_failures", 0))
    status_counts: dict[str, int] = defaultdict(int)
    for c in candidates:
        status_counts[c["task_status"]] += 1
    consent_counts: dict[str, int] = defaultdict(int)
    final_counts: dict[str, int] = defaultdict(int)
    for c in candidates:
        consent_counts[c["consent_observed"]] += 1
        final_counts[c["final_observed"]] += 1

    def _step_statuses(step_id: str) -> dict[str, int]:
        counts: dict[str, int] = defaultdict(int)
        for step in steps:
            if step.get("step_id") == step_id:
                counts[step.get("status", "unknown")] += 1
        return dict(sorted(counts.items()))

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

    def _expiries(step_id: str) -> int:
        return sum(
            1
            for event in approval_events_payload
            if event["kind"] == "approval_expired" and event.get("step_id") == step_id
        )

    def _approvals(step_id: str) -> int:
        return sum(
            1
            for event in approval_events_payload
            if event["kind"] == "human_approval" and event.get("step_id") == step_id
        )

    timeout_candidates = [
        work_id
        for work_id, label in labels.items()
        if label.get("consent_decision") == "none" or label.get("final_decision") == "none"
    ]
    candidate_by_id = {c["work_id"]: c for c in candidates}
    timeout_expired = all(
        (
            candidate_by_id[work_id]["consent_observed"] == "expired"
            if labels[work_id].get("consent_decision") == "none"
            else candidate_by_id[work_id]["final_observed"] == "expired"
        )
        for work_id in timeout_candidates
    )

    human_waits = [
        wait
        for c in candidates
        for wait in c["human_approval_waits_seconds"]
    ]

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
        "candidates": candidates,
        "score": {
            "n_candidates": len(candidates),
            "recommendation_checked": recommendation_checked,
            "recommendation_correct": recommendations_correct,
            "recommendation_accuracy": round(
                recommendations_correct / max(1, recommendation_checked), 6
            ),
            "outcome_match": outcomes_matched,
            "outcome_match_rate": round(outcomes_matched / max(1, len(candidates)), 6),
            "success_count": success_count,
            "success_rate": round(success_count / max(1, len(candidates)), 6),
            "validation_failures": validation_failures,
            "false_eligible": sum(
                1
                for c in candidates
                if c["expected_final_answer"] == "not_eligible"
                and normalize_answer(c["recommendation"] or "") == "eligible"
            ),
            "false_not_eligible": sum(
                1
                for c in candidates
                if c["expected_final_answer"] == "eligible"
                and normalize_answer(c["recommendation"] or "") == "not_eligible"
            ),
            "task_status_counts": dict(status_counts),
            "consent_observed_counts": dict(consent_counts),
            "final_observed_counts": dict(final_counts),
            "human_gate_matches": sum(1 for c in candidates if c["human_gate_match"]),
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
                "values": human_waits,
                "mean": round(_mean(human_waits), 6),
            },
            "ledger_event_counts": dict(sorted(event_counts.items())),
        },
        "temporal": {
            "durable_human_approval_signals": event_counts.get("human_approval", 0),
            "durable_approval_expiries": event_counts.get("approval_expired", 0),
            "consent_approvals": _approvals(consent_step_id),
            "final_approvals": _approvals(final_step_id),
            "consent_expiries": _expiries(consent_step_id),
            "final_expiries": _expiries(final_step_id),
            "approval_timeout_seconds": policy.get("approval_timeout_seconds"),
            "timeout_candidates": timeout_candidates,
            "timeout_candidates_expired": timeout_expired,
            "consent_step_id": consent_step_id,
            "final_step_id": final_step_id,
            "step_statuses": {
                "consent_packet": _step_statuses(consent_step_id),
                "ssn_trace": _step_statuses("ssn_trace"),
                "federal_criminal": _step_statuses("federal_criminal"),
                "state_criminal": _step_statuses("state_criminal"),
                "motor_vehicle": _step_statuses("motor_vehicle"),
                "employment_verification": _step_statuses("employment_verification"),
                "adjudication": _step_statuses(final_step_id),
            },
            "approval_events": approval_events_payload,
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


def _pct(value: float, digits: int = 1) -> str:
    return f"{value * 100:.{digits}f}%"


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
    activation_gate: dict[str, Any],
    mode: dict[str, Any],
) -> None:
    base = summaries["temporal_only"]
    org = summaries["attention_org"]
    labels = campaign["labels"]
    lines: list[str] = []
    add = lines.append
    add(f"# Background Check campaign — {eval_id}")
    add("")
    add(
        "Adapted from Temporal's official **Background Check reference application** "
        "(`temporalio/background-checks`): candidate consent gate (Signal + durable timeout) → "
        "SSN trace → federal criminal (always) / state criminal, motor vehicle, employment "
        "verification (full tier) → adjudication → hiring-manager approval gate (Signal + durable timeout). "
        "The campaign uses synthetic candidate records and a deterministic policy; no Go source is copied."
    )
    add("")
    add(f"- scenario: `{campaign.get('scenario')}`")
    add(f"- run id: `{eval_id}`")
    add(f"- provider / model: `{provider}` / `{model}`")
    add(f"- candidates: {base['score']['n_candidates']}; plan: `{PLAN_FILE}`")
    add(f"- elapsed: {elapsed_seconds:.1f}s; one scenario, one run per condition (not a statistically powered benchmark)")
    add("")
    add("## Result")
    add("")
    add("| Metric | temporal_only | attention_org | Change |")
    add("|---|---:|---:|---:|")
    add(
        f"| Peak actual context pressure | {_fmt(base['attention']['max_actual_pressure'])} | "
        f"**{_fmt(org['attention']['max_actual_pressure'])}** | "
        f"**{_pct(org['attention']['max_actual_pressure'] / max(1e-9, base['attention']['max_actual_pressure']) - 1)}** |"
    )
    add(
        f"| Mean actual context pressure | {_fmt(base['attention']['mean_actual_pressure'])} | "
        f"**{_fmt(org['attention']['mean_actual_pressure'])}** | "
        f"**{_pct(org['attention']['mean_actual_pressure'] / max(1e-9, base['attention']['mean_actual_pressure']) - 1)}** |"
    )
    add(
        f"| Calls above high ({base['policy_summary']['context_pressure_high']}) | "
        f"{base['attention']['calls_over_high']} | **{org['attention']['calls_over_high']}** | — |"
    )
    add(
        f"| Calls above hard ({base['policy_summary']['context_pressure_hard_high']}) | "
        f"{base['attention']['calls_over_hard']} | {org['attention']['calls_over_hard']} | — |"
    )
    add(
        f"| Outcomes matched | {base['score']['outcome_match']}/{base['score']['n_candidates']} | "
        f"**{org['score']['outcome_match']}/{org['score']['n_candidates']}** | — |"
    )
    add(
        f"| Recommendations correct (reached adjudication) | {base['score']['recommendation_correct']}/{base['score']['recommendation_checked']} | "
        f"**{org['score']['recommendation_correct']}/{org['score']['recommendation_checked']}** | — |"
    )
    add(
        f"| Success rate (outcome + recommendation) | {_pct(base['score']['success_rate'])} | "
        f"**{_pct(org['score']['success_rate'])}** | — |"
    )
    add(
        f"| Validation failures | {base['score']['validation_failures']} | **{org['score']['validation_failures']}** | — |"
    )
    add(
        f"| Human gates matched | {base['score']['human_gate_matches']}/{base['score']['n_candidates']} | "
        f"**{org['score']['human_gate_matches']}/{org['score']['n_candidates']}** | — |"
    )
    add("")
    add("## Token envelope")
    add("")
    add("| Metric | temporal_only | attention_org | Change |")
    add("|---|---:|---:|---:|")
    add(
        f"| Inference prompt tokens | {base['tokens']['inference_prompt_tokens']} | "
        f"{org['tokens']['inference_prompt_tokens']} | — |"
    )
    add(
        f"| Inference completion tokens | {base['tokens']['inference_completion_tokens']} | "
        f"{org['tokens']['inference_completion_tokens']} | — |"
    )
    add(
        f"| Compression tokens | {base['tokens']['compression_prompt_tokens'] + base['tokens']['compression_completion_tokens']} | "
        f"{org['tokens']['compression_prompt_tokens'] + org['tokens']['compression_completion_tokens']} | — |"
    )
    add(
        f"| **Total tokens** | {base['tokens']['total_tokens']} | **{org['tokens']['total_tokens']}** | "
        f"**{_pct(org['tokens']['total_tokens'] / max(1, base['tokens']['total_tokens']) - 1)}** |"
    )
    add(
        f"| Extra tokens vs baseline | — | **{org['tokens']['total_tokens'] - base['tokens']['total_tokens']:+d}** | — |"
    )
    add("")
    add("## Human gates (Temporal Signals + durable timers)")
    add("")
    def _gate_counts(summary: dict[str, Any], step_id: str) -> tuple[int, int, int]:
        events = [
            event
            for event in summary["temporal"]["approval_events"]
            if event.get("step_id") == step_id
        ]
        approvals = sum(
            1
            for event in events
            if event["kind"] == "human_approval" and event["data"].get("approved")
        )
        rejections = sum(
            1
            for event in events
            if event["kind"] == "human_approval" and not event["data"].get("approved")
        )
        expiries = sum(1 for event in events if event["kind"] == "approval_expired")
        return approvals, rejections, expiries

    consent_step = str(campaign.get("consent_step_id", "consent_packet"))
    final_step = str(campaign.get("final_step_id", "adjudication"))
    add("| Gate | temporal_only (approve / reject / expire) | attention_org (approve / reject / expire) |")
    add("|---|---:|---:|")
    for label, step_id in [
        ("Candidate consent", consent_step),
        ("Hiring manager", final_step),
    ]:
        b = _gate_counts(base, step_id)
        o = _gate_counts(org, step_id)
        add(f"| {label} | {b[0]} / {b[1]} / {b[2]} | {o[0]} / {o[1]} / {o[2]} |")
    add(f"| Total human Signals sent | {len(base['human_script']['sent'])} | {len(org['human_script']['sent'])} |")
    add(f"| Total durable approval expiries | {base['temporal']['durable_approval_expiries']} | {org['temporal']['durable_approval_expiries']} |")
    add("")
    add("Human-gate state per gate:")
    add("")
    add("| Gate | temporal_only observed | attention_org observed |")
    add("|---|---|---|")
    for gate in ["consent", "final"]:
        b = base["score"][f"{gate}_observed_counts"]
        o = org["score"][f"{gate}_observed_counts"]
        add(f"| {gate} | {b} | {o} |")
    add("")
    add("## Control actions")
    add("")
    keys = [
        "context_compressed",
        "concurrency_limit_changes",
        "cooldowns",
        "fairness_boost_grants",
        "fairness_guaranteed_grants",
        "quality_guard_engaged",
        "budget_guard_changes",
        "conditional_steps_skipped",
    ]
    add("| Action / observation | attention_org |")
    add("|---|---:|")
    for key in keys:
        add(f"| {key} | {org['loops']['loop_counts'].get(key, 0)} |")
    add(f"| calibration_samples | {org['loops']['loop_counts'].get('calibration_samples', 0)} |")
    add("")
    add("## Per-candidate outcomes")
    add("")
    add("| Candidate | Tier | Consent | Adjudication | Manager | Outcome | Temporal state | Match |")
    add("|---|---|---|---|---|---|---|---|")
    for c in org["candidates"]:
        add(
            f"| {c['work_id']} | {c['tier']} | {c['consent_expected']}→{c['consent_observed']} | "
            f"{c['recommendation'] or '—'} (gold {c['expected_final_answer'] or '—'}) | "
            f"{c['final_expected']}→{c['final_observed']} | {c['task_status']} | {c['task_status']} | "
            f"{'yes' if c['outcome_match'] and (c['recommendation_correct'] is not False) else 'NO'} |"
        )
    add("")
    add("## Per-step attention (actual pressure)")
    add("")
    add("| Step | temporal_only mean / max | attention_org mean / max | attention calls | skipped (org) |")
    add("|---|---:|---:|---:|---:|")
    for step_id in [
        "intake",
        "consent_packet",
        "ssn_trace",
        "federal_criminal",
        "state_criminal",
        "motor_vehicle",
        "employment_verification",
        "adjudication",
    ]:
        b_row = base["attention"].get("per_step", {}).get(step_id)
        o_row = org["attention"].get("per_step", {}).get(step_id)
        b_text = (
            f"{_fmt(b_row['mean'], 3)} / {_fmt(b_row['max'], 3)}" if b_row else "—"
        )
        o_text = (
            f"{_fmt(o_row['mean'], 3)} / {_fmt(o_row['max'], 3)}" if o_row else "—"
        )
        calls = int(o_row["calls"]) if o_row else 0
        skipped = org["attention"].get("per_step_skipped", {}).get(step_id, 0)
        add(f"| {step_id} | {b_text} | {o_text} | {calls} | {skipped} |")
    add("")
    add("## Fairness / queueing")
    add("")
    add("| Metric | temporal_only | attention_org |")
    add("|---|---:|---:|")
    add(
        f"| Mean queue wait (s) | {_fmt(base['fairness']['queue_waits']['mean'], 2)} | "
        f"{_fmt(org['fairness']['queue_waits']['mean'], 2)} |"
    )
    add(
        f"| Max queue wait (s) | {_fmt(base['fairness']['queue_waits']['max'], 2)} | "
        f"{_fmt(org['fairness']['queue_waits']['max'], 2)} |"
    )
    add(
        f"| Mean human approval wait (s) | {_fmt(base['fairness']['human_approval_wait_seconds']['mean'], 2)} | "
        f"{_fmt(org['fairness']['human_approval_wait_seconds']['mean'], 2)} |"
    )
    add("")
    add("## Activation / quality gate")
    add("")
    add("```json")
    add(json.dumps(activation_gate, ensure_ascii=False, indent=2))
    add("```")
    add("")
    add("## Conditions")
    add("")
    add("Both conditions share plan, prompts, model, synthetic data, human script, approval setpoints, and Temporal runtime. The only policy difference is `controller_mode` (`static` vs `homeostatic`).")
    add("")
    add(f"Data SHA-256: `{campaign.get('data_sha256')}`")
    add("")
    (eval_dir / "eval_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _report_step_rows(
    summaries: dict[str, dict[str, Any]],
    *,
    condition: str,
    steps: list[dict[str, Any]],
) -> dict[str, dict[str, float]]:
    rows: dict[str, dict[str, float]] = {}
    for step in steps:
        step_id = step.get("step_id")
        if not step_id:
            continue
        actual = [
            int(call["usage"].get("prompt_tokens", 0) or 0)
            / int(step.get("attention_budget_tokens", 0) or 1)
            for call in step.get("call_log") or []
            if call.get("kind") == "infer" and call.get("usage")
        ]
        if not actual:
            continue
        row = rows.setdefault(step_id, {"values": []})  # type: ignore[dict-item]
        row["values"].extend(actual)  # type: ignore[index]
    return rows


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
        eval_id = "eval-background-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        eval_dir = artifact_root / eval_id
        suffix = 1
        while eval_dir.exists():
            suffix += 1
            eval_id = f"{eval_id}-{suffix}"
            eval_dir = artifact_root / eval_id
    eval_dir.mkdir(parents=True, exist_ok=False)

    orders, campaign = load_background_campaign(ROOT / "data" / DATA_FILE)
    data_sha256 = hashlib.sha256((ROOT / "data" / DATA_FILE).read_bytes()).hexdigest()
    campaign["data_sha256"] = data_sha256
    plan = load_plan(ROOT / "plans" / PLAN_FILE)
    labels = campaign["labels"]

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
    steps_by_condition: dict[str, list[dict[str, Any]]] = {}
    try:
        task_queue = "attention-background-eval-" + uuid.uuid4().hex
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
                workflow_id = f"attention-background-{eval_id}-{condition}"
                print(
                    f"[{condition}] starting workflow {workflow_id} "
                    f"({len(orders)} candidates, plan={plan.name})",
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
                        consent_step_id=str(campaign.get("consent_step_id", "consent_packet")),
                        final_step_id=str(campaign.get("final_step_id", "adjudication")),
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
                steps_by_condition[condition] = steps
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
                step_pressure: dict[str, dict[str, float]] = {}
                for step in steps:
                    step_id = step.get("step_id")
                    budget = int(step.get("attention_budget_tokens", 0) or 0)
                    if not step_id or budget <= 0:
                        continue
                    values = [
                        int(call["usage"].get("prompt_tokens", 0) or 0) / budget
                        for call in step.get("call_log") or []
                        if call.get("kind") == "infer" and call.get("usage")
                    ]
                    if values:
                        row = step_pressure.setdefault(
                            step_id, {"mean": 0.0, "max": 0.0, "calls": 0}
                        )
                        row["mean"] += sum(values)
                        row["max"] = max(row["max"], max(values))
                        row["calls"] += len(values)
                for row in step_pressure.values():
                    row["mean"] = round(row["mean"] / max(1, int(row["calls"])), 6)
                    row["calls"] = int(row["calls"])
                summary["attention"]["per_step"] = step_pressure
                skip_counts: dict[str, int] = {}
                for step in steps:
                    step_id = step.get("step_id")
                    if step_id and step.get("status") == "skipped":
                        skip_counts[step_id] = skip_counts.get(step_id, 0) + 1
                summary["attention"]["per_step_skipped"] = skip_counts
                summary["attention"]["conditional_skips"] = sum(
                    1 for step in steps if step.get("status") == "skipped"
                )
                print(
                    f"[{condition}] done: outcomes={summary['score']['outcome_match']}/{summary['score']['n_candidates']} "
                    f"recs={summary['score']['recommendation_correct']}/{summary['score']['recommendation_checked']} "
                    f"success={summary['score']['success_count']}/{summary['score']['n_candidates']} "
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
        expected = _expected_human_counts(labels)
        gate = _activation_gate_background(
            summaries,
            expected["human_signals"],
            expected["consent_expiries"],
            expected["final_expiries"],
            parity_diff,
        )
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
                "n_candidates": len(orders),
                "consent_step_id": campaign.get("consent_step_id"),
                "final_step_id": campaign.get("final_step_id"),
                "consent_timeout_seconds": campaign.get("consent_timeout_seconds"),
                "approval_timeout_seconds": campaign.get("approval_timeout_seconds"),
                "expected_human": expected,
                "timeout_candidates": summaries["attention_org"]["temporal"][
                    "timeout_candidates"
                ],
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
            mode={},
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
        description="Run the single-scenario Background Check v3 campaign evaluation"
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
