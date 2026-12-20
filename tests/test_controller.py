from __future__ import annotations

import unittest
from pathlib import Path

from attention_org.controller import (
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
    is_guaranteed_service,
    pressure_band,
    prediction_ratio,
    quality_failure_rate,
    quality_stress,
    should_cooldown,
    should_expand_context,
    static_sort_key,
    update_calibration_ratio,
    window_focus_fraction,
)
from attention_org.models import PolicySpec
from attention_org.plan import load_policy

ROOT = Path(__file__).resolve().parent.parent


class ControllerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = load_policy(ROOT / "plans" / "policy_homeostatic_v1.json")

    def test_pressure_bands(self) -> None:
        self.assertEqual(pressure_band(0.10, self.policy), "underfill")
        self.assertEqual(pressure_band(0.50, self.policy), "healthy")
        self.assertEqual(pressure_band(0.75, self.policy), "elevated")
        self.assertEqual(pressure_band(0.90, self.policy), "critical")

    def test_fairness_ramps_to_guarantee(self) -> None:
        self.assertEqual(fairness_boost(self.policy.fairness_grace_seconds, self.policy), 0.0)
        self.assertEqual(
            fairness_boost(self.policy.fairness_guarantee_seconds, self.policy), 1.0
        )
        self.assertFalse(is_guaranteed_service(self.policy.fairness_guarantee_seconds - 0.1, self.policy))
        self.assertTrue(is_guaranteed_service(self.policy.fairness_guarantee_seconds, self.policy))

    def test_priority_increases_score(self) -> None:
        low = candidate_score(
            priority=1,
            value=0.5,
            wait_seconds=0.0,
            pressure=0.4,
            focus_fraction=0.5,
            policy=self.policy,
        )
        high = candidate_score(
            priority=10,
            value=1.0,
            wait_seconds=0.0,
            pressure=0.4,
            focus_fraction=0.5,
            policy=self.policy,
        )
        self.assertGreater(high, low)

    def test_starvation_boost_and_pressure_penalty(self) -> None:
        base = candidate_score(
            priority=5,
            value=0.5,
            wait_seconds=0.0,
            pressure=0.4,
            focus_fraction=0.5,
            policy=self.policy,
        )
        waiting = candidate_score(
            priority=5,
            value=0.5,
            wait_seconds=self.policy.fairness_guarantee_seconds,
            pressure=0.4,
            focus_fraction=0.5,
            policy=self.policy,
        )
        overloaded = candidate_score(
            priority=5,
            value=0.5,
            wait_seconds=0.0,
            pressure=0.75,
            focus_fraction=0.5,
            policy=self.policy,
        )
        self.assertGreater(waiting, base)
        self.assertLess(overloaded, base)

    def test_focus_window_overlap_counting(self) -> None:
        fraction = window_focus_fraction(
            [(0.0, 10.0), (5.0, 15.0), (20.0, 30.0)], now=30.0, window_seconds=30.0
        )
        self.assertAlmostEqual(fraction, 25.0 / 30.0, places=6)

    def test_concurrency_limit_drops_when_half_of_active_pressures_are_high(self) -> None:
        okay = effective_concurrency_limit(
            base_limit=4, active_pressures=[0.3, 0.4, 0.5, 0.6], policy=self.policy
        )
        loaded = effective_concurrency_limit(
            base_limit=4, active_pressures=[0.75, 0.76, 0.3, 0.4], policy=self.policy
        )
        self.assertEqual(okay, 4)
        self.assertEqual(loaded, 3)

    def test_cooldown_conditions(self) -> None:
        self.assertTrue(
            should_cooldown(
                focus_fraction=0.9,
                focus_streak_seconds=0.0,
                max_focus_streak_seconds=120.0,
                policy=self.policy,
            )
        )
        self.assertTrue(
            should_cooldown(
                focus_fraction=0.1,
                focus_streak_seconds=120.0,
                max_focus_streak_seconds=120.0,
                policy=self.policy,
            )
        )
        self.assertFalse(
            should_cooldown(
                focus_fraction=0.1,
                focus_streak_seconds=1.0,
                max_focus_streak_seconds=120.0,
                policy=self.policy,
            )
        )

    def test_compression_value_checks(self) -> None:
        self.assertFalse(
            compression_is_worthwhile(upstream_tokens=150, attention_budget_tokens=2000)
        )
        self.assertTrue(
            compression_is_worthwhile(upstream_tokens=600, attention_budget_tokens=2000)
        )
        # v2: supervisor medium-sized handoffs (15% of budget) become compressible.
        self.assertTrue(
            compression_is_worthwhile(upstream_tokens=660, attention_budget_tokens=3700)
        )
        self.assertFalse(
            compression_is_worthwhile(upstream_tokens=500, attention_budget_tokens=3700)
        )
        self.assertFalse(
            compression_saved_enough(
                before_tokens=1000, after_tokens=950, attention_budget_tokens=2000
            )
        )
        self.assertTrue(
            compression_saved_enough(
                before_tokens=1000, after_tokens=700, attention_budget_tokens=2000
            )
        )

    def test_static_sort_key_is_deterministic(self) -> None:
        key_a = static_sort_key(
            priority=5, value=0.5, ready_at=10.0, work_id="b", step_id="s"
        )
        key_b = static_sort_key(
            priority=5, value=0.5, ready_at=10.0, work_id="a", step_id="s"
        )
        self.assertLess(key_b, key_a)

    def test_actual_usage_calibration_is_conservative_and_asymmetric(self) -> None:
        # A low sample never lowers the estimate below 1.0; upward samples apply
        # immediately, downward samples relax through the EWMA.
        self.assertEqual(prediction_ratio(0.8, 0.05), 1.05)
        self.assertAlmostEqual(calibrated_pressure(0.5, 0.8, 0.05), 0.525)
        self.assertEqual(update_calibration_ratio(1.0, 1.6, 0.35), 1.6)
        self.assertAlmostEqual(update_calibration_ratio(1.6, 1.0, 0.35), 1.39)
        self.assertLess(update_calibration_ratio(1.0, 0.9, 0.35), 1.0)

    def test_quality_guard_requires_samples_and_raises_compression_sensitivity(self) -> None:
        rate, failures, samples = quality_failure_rate([True, False, False, True], 6)
        self.assertEqual((failures, samples), (2, 4))
        self.assertAlmostEqual(rate, 0.5)
        stress = quality_stress(failure_rate=rate, samples=samples, policy=self.policy)
        self.assertGreater(stress, 0.0)
        self.assertLess(
            effective_compression_threshold(self.policy, stress),
            self.policy.context_pressure_high,
        )
        # Too few samples -> not engaged.
        self.assertEqual(
            quality_stress(failure_rate=1.0, samples=1, policy=self.policy), 0.0
        )
        # Below threshold -> not engaged.
        self.assertEqual(
            quality_stress(failure_rate=0.1, samples=4, policy=self.policy), 0.0
        )

    def test_concurrency_responds_to_quality_and_budget(self) -> None:
        base = effective_concurrency_limit(
            base_limit=4, active_pressures=[0.2, 0.3], policy=self.policy
        )
        quality = effective_concurrency_limit(
            base_limit=4,
            active_pressures=[0.2, 0.3],
            policy=self.policy,
            quality_stress=0.5,
        )
        budget = effective_concurrency_limit(
            base_limit=4,
            active_pressures=[0.2, 0.3],
            policy=self.policy,
            quality_stress=0.5,
            budget_stress=0.5,
        )
        self.assertEqual((base, quality, budget), (4, 3, 2))

    def test_budget_guard_and_admission(self) -> None:
        policy = PolicySpec(
            token_budget_tokens=1000,
            budget_pressure_high=0.8,
            budget_pressure_hard=0.95,
        )
        self.assertEqual(budget_band(budget_pressure_ratio(500, 1000), policy), "normal")
        self.assertEqual(budget_band(budget_pressure_ratio(850, 1000), policy), "tight")
        self.assertEqual(
            budget_band(budget_pressure_ratio(960, 1000), policy), "exhausted"
        )
        self.assertEqual(budget_stress(0.5, policy), 0.0)
        self.assertGreater(budget_stress(0.9, policy), 0.0)
        self.assertTrue(
            budget_allows_admission(spent_tokens=500, projected_tokens=400, policy=policy)
        )
        self.assertFalse(
            budget_allows_admission(spent_tokens=900, projected_tokens=200, policy=policy)
        )
        self.assertFalse(
            budget_allows_admission(spent_tokens=960, projected_tokens=10, policy=policy)
        )
        disabled = PolicySpec(token_budget_tokens=0)
        self.assertTrue(
            budget_allows_admission(spent_tokens=10**9, projected_tokens=10**9, policy=disabled)
        )

    def test_underfill_expansion_and_cooldown_gain(self) -> None:
        self.assertTrue(should_expand_context(0.19, self.policy))
        self.assertFalse(should_expand_context(0.20, self.policy))
        severity = cooldown_severity(
            focus_fraction=0.925,
            focus_streak_seconds=0.0,
            max_focus_streak_seconds=15.0,
            policy=self.policy,
        )
        self.assertAlmostEqual(severity, 0.5)
        self.assertAlmostEqual(
            cooldown_duration(base_seconds=4.0, severity=severity, policy=self.policy),
            6.0,
        )
        self.assertEqual(
            cooldown_duration(base_seconds=0.0, severity=1.0, policy=self.policy), 0.0
        )


if __name__ == "__main__":
    unittest.main()
