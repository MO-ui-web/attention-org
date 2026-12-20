"""Deterministic attention-control functions.

These functions contain no I/O, no wall-clock access, and no randomness. They
are called from Workflow code and are unit tested independently. The workflow
passes workflow.now() and durable state in explicitly.
"""

from __future__ import annotations

from .models import PolicySpec

FocusInterval = tuple[float, float]


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def pressure_band(pressure: float, policy: PolicySpec) -> str:
    if pressure > policy.context_pressure_hard_high:
        return "critical"
    if pressure > policy.context_pressure_high:
        return "elevated"
    if pressure < policy.context_pressure_low:
        return "underfill"
    return "healthy"


def prediction_ratio(calibration_ratio: float, margin: float) -> float:
    """Conservative multiplier from estimated prompt size to predicted actual.

    Ratios below 1.0 are not allowed to reduce the estimate: an under-estimate
    is the dangerous direction for a safety limit. A small configurable margin
    stays on top of the learned ratio.
    """

    return max(1.0, calibration_ratio) * (1.0 + max(0.0, margin))


def calibrated_pressure(
    estimated_pressure: float,
    calibration_ratio: float,
    margin: float,
) -> float:
    """Predicted provider-actual pressure for one admission decision."""

    return max(0.0, estimated_pressure) * prediction_ratio(
        calibration_ratio, margin
    )


def update_calibration_ratio(
    current: float,
    sample: float,
    alpha: float,
    *,
    min_ratio: float = 0.5,
    max_ratio: float = 2.5,
) -> float:
    """Asymmetric EWMA for provider-actual / estimated prompt tokens.

    Upward corrections are applied immediately (never under-predict after a
    known under-estimate). Downward corrections are smoothed by ``alpha`` so a
    single cheap call does not erase hard-won caution. Values are clamped to a
    finite operating range.
    """

    if sample <= 0:
        return clamp(current, min_ratio, max_ratio)
    if sample >= current:
        return clamp(sample, min_ratio, max_ratio)
    smoothed = (1.0 - alpha) * current + alpha * sample
    return clamp(smoothed, min_ratio, max_ratio)


def quality_failure_rate(
    outcomes: list[bool], window_calls: int
) -> tuple[float, int, int]:
    """Return ``(failure_rate, failures, samples)`` over the trailing window.

    ``outcomes`` contains one boolean per inference outcome (True = valid,
    False = validation or execution failure). Compression calls are not
    counted; they are optimizations, not quality outcomes.
    """

    if window_calls <= 0:
        return 0.0, 0, 0
    recent = outcomes[-window_calls:]
    samples = len(recent)
    failures = sum(1 for ok in recent if not ok)
    return (failures / samples if samples else 0.0), failures, samples


def quality_stress(
    *, failure_rate: float, samples: int, policy: PolicySpec
) -> float:
    """0..1 strength of the outcome/quality guard; requires enough samples."""

    if samples < policy.quality_min_samples:
        return 0.0
    if failure_rate <= policy.quality_failure_high:
        return 0.0
    span = max(1e-9, 1.0 - policy.quality_failure_high)
    return clamp((failure_rate - policy.quality_failure_high) / span, 0.0, 1.0)


def effective_compression_threshold(
    policy: PolicySpec, quality_stress_value: float
) -> float:
    """Lower the compression trigger while the quality guard is engaged."""

    shift = policy.quality_compression_shift * clamp(
        quality_stress_value, 0.0, 1.0
    )
    return max(policy.context_pressure_low, policy.context_pressure_high - shift)


def budget_pressure_ratio(spent_tokens: int, token_budget_tokens: int) -> float:
    if token_budget_tokens <= 0:
        return 0.0
    return max(0.0, float(spent_tokens)) / float(token_budget_tokens)


def budget_band(pressure: float, policy: PolicySpec) -> str:
    """Run-level token budget band; disabled when no budget is configured."""

    if policy.token_budget_tokens <= 0:
        return "disabled"
    if pressure >= policy.budget_pressure_hard:
        return "exhausted"
    if pressure >= policy.budget_pressure_high:
        return "tight"
    return "normal"


def budget_stress(pressure: float, policy: PolicySpec) -> float:
    if policy.token_budget_tokens <= 0:
        return 0.0
    span = max(1e-9, policy.budget_pressure_hard - policy.budget_pressure_high)
    return clamp(
        (pressure - policy.budget_pressure_high) / span,
        0.0,
        1.0,
    )


def budget_allows_admission(
    *,
    spent_tokens: int,
    projected_tokens: int,
    policy: PolicySpec,
) -> bool:
    """Pre-call budget guard for one prospective lease.

    Stops before the hard band and never knowingly projects past the total
    budget. ``projected_tokens`` includes the predicted prompt plus the maximum
    completion allowance. When no budget is configured, admission is allowed.
    """

    if policy.token_budget_tokens <= 0:
        return True
    if spent_tokens >= policy.budget_pressure_hard * policy.token_budget_tokens:
        return False
    return spent_tokens + max(0, projected_tokens) <= policy.token_budget_tokens


def should_expand_context(predicted_pressure: float, policy: PolicySpec) -> bool:
    """Underfill: spare attention can be spent on explicitly allowed enrichment."""

    return predicted_pressure < policy.context_pressure_low


def window_focus_fraction(
    intervals: list[FocusInterval],
    now: float,
    window_seconds: float,
) -> float:
    """Fraction of the trailing window covered by focus intervals.

    Intervals may be closed or still open. An open interval is represented by
    an end equal to ``now``. Overlaps are counted once.
    """

    if window_seconds <= 0:
        return 0.0
    window_start = now - window_seconds
    clipped: list[FocusInterval] = []
    for start, end in intervals:
        s = max(start, window_start)
        e = min(end, now)
        if e > s:
            clipped.append((s, e))
    if not clipped:
        return 0.0
    clipped.sort()
    total = 0.0
    cur_s, cur_e = clipped[0]
    for s, e in clipped[1:]:
        if s <= cur_e:
            cur_e = max(cur_e, e)
        else:
            total += cur_e - cur_s
            cur_s, cur_e = s, e
    total += cur_e - cur_s
    return clamp(total / window_seconds, 0.0, 1.0)


def fairness_boost(wait_seconds: float, policy: PolicySpec) -> float:
    """0..1 ramping boost for a task that has been waiting for an agent."""

    if wait_seconds <= policy.fairness_grace_seconds:
        return 0.0
    span = max(
        1e-9,
        policy.fairness_guarantee_seconds - policy.fairness_grace_seconds,
    )
    return clamp((wait_seconds - policy.fairness_grace_seconds) / span, 0.0, 1.0)


def is_guaranteed_service(wait_seconds: float, policy: PolicySpec) -> bool:
    return wait_seconds >= policy.fairness_guarantee_seconds


def candidate_score(
    *,
    priority: int,
    value: float,
    wait_seconds: float,
    pressure: float,
    focus_fraction: float,
    policy: PolicySpec,
    budget_stress: float = 0.0,
) -> float:
    """Deterministic utility score. Higher means more deserving of focus."""

    score = (
        policy.priority_weight * (float(priority) / 10.0)
        + policy.value_weight * clamp(float(value), 0.0, 1.0)
        + policy.fairness_weight * fairness_boost(wait_seconds, policy)
        + policy.budget_value_weight
        * clamp(budget_stress, 0.0, 1.0)
        * clamp(float(value), 0.0, 1.0)
    )
    if focus_fraction < policy.focus_fraction_low:
        under = (policy.focus_fraction_low - focus_fraction) / max(
            policy.focus_fraction_low, 1e-9
        )
        score += policy.focus_low_weight * clamp(under, 0.0, 1.0)
    over = pressure - policy.context_pressure_high
    if over > 0:
        span = max(1e-9, policy.context_pressure_hard_high - policy.context_pressure_high)
        score -= policy.pressure_penalty * clamp(over / span, 0.0, 1.0)
    return score


def static_sort_key(
    *,
    priority: int,
    value: float,
    ready_at: float,
    work_id: str,
    step_id: str,
) -> tuple:
    """Fixed priority baseline. Earlier readiness then ids break ties."""

    return (-int(priority), -float(value), float(ready_at), work_id, step_id)


def effective_concurrency_limit(
    *,
    base_limit: int,
    active_pressures: list[float],
    policy: PolicySpec,
    quality_stress: float = 0.0,
    budget_stress: float = 0.0,
) -> int:
    """Lower the admission limit for pressure, quality, or budget overload.

    The limit is recomputed from current observations every tick, so it can
    recover when conditions clear. It never cancels an in-flight lease.
    """

    limit = base_limit
    if len(active_pressures) >= 2:
        over = sum(
            1 for p in active_pressures if p > policy.context_pressure_high
        )
        if over * 2 >= len(active_pressures):
            limit -= 1
    if quality_stress > 0:
        limit -= policy.quality_concurrency_cut
    if budget_stress > 0:
        limit -= policy.budget_concurrency_cut
    return max(1, min(base_limit, limit))


def compression_is_worthwhile(
    *,
    upstream_tokens: int,
    attention_budget_tokens: int,
    min_upstream_tokens: int = 250,
    min_upstream_fraction: float = 0.15,
) -> bool:
    """Only spend a compression call when the upstream text is big enough.

    A tiny handoff can become larger after an LLM "compression" call. Require
    meaningful upstream mass before triggering the actuator.

    Defaults keep the v2 behaviour (15% of budget, 250-token floor). A task
    whose handoffs are compact structured cards can lower the floor in its
    policy (v3 Background Check uses 120 tokens / 6%) so the actuator can still
    operate on a medium-sized adjudication handoff.
    """

    if attention_budget_tokens <= 0 or upstream_tokens <= 0:
        return False
    threshold = max(
        int(min_upstream_tokens), int(attention_budget_tokens * min_upstream_fraction)
    )
    return upstream_tokens >= max(1, threshold)


def compression_saved_enough(
    *, before_tokens: int, after_tokens: int, attention_budget_tokens: int
) -> bool:
    saving = before_tokens - after_tokens
    return saving >= max(30, int(attention_budget_tokens * 0.05))


def should_cooldown(
    *,
    focus_fraction: float,
    focus_streak_seconds: float,
    max_focus_streak_seconds: float,
    policy: PolicySpec,
) -> bool:
    return (
        focus_fraction >= policy.focus_fraction_high
        or focus_streak_seconds >= max_focus_streak_seconds
    )


def cooldown_severity(
    *,
    focus_fraction: float,
    focus_streak_seconds: float,
    max_focus_streak_seconds: float,
    policy: PolicySpec,
) -> float:
    """Normalized overshoot of the focus setpoint, 0..1.

    Fraction overshoot is measured against the remaining headroom to 1.0;
    streak overshoot is measured against the configured streak limit.
    """

    fraction_error = 0.0
    if focus_fraction > policy.focus_fraction_high:
        fraction_error = (
            focus_fraction - policy.focus_fraction_high
        ) / max(1e-9, 1.0 - policy.focus_fraction_high)
    streak_error = 0.0
    if (
        max_focus_streak_seconds > 0
        and focus_streak_seconds > max_focus_streak_seconds
    ):
        streak_error = (
            focus_streak_seconds - max_focus_streak_seconds
        ) / max(1e-9, max_focus_streak_seconds)
    return clamp(max(fraction_error, streak_error), 0.0, 1.0)


def cooldown_duration(
    *,
    base_seconds: float,
    severity: float,
    policy: PolicySpec,
) -> float:
    """Negative-feedback cooldown: deeper overshoot restores more rest."""

    if base_seconds <= 0:
        return 0.0
    return base_seconds * (
        1.0 + max(0.0, policy.cooldown_gain) * clamp(severity, 0.0, 1.0)
    )
