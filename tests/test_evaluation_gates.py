from __future__ import annotations

import unittest
from dataclasses import replace
from pathlib import Path

from attention_org.evaluation import _activation_gate, _policy_parity_diff
from attention_org.plan import load_policy

ROOT = Path(__file__).resolve().parent.parent


def _summary(
    *,
    actions: dict[str, int] | None = None,
    human_sent: int = 7,
    human_errors: list[str] | None = None,
    timeout_expired: bool = True,
) -> dict:
    return {
        "loops": {"loop_counts": dict(actions or {})},
        "human_script": {
            "sent": [{"work_id": f"W{i}"} for i in range(human_sent)],
            "errors": list(human_errors or []),
        },
        "temporal": {"timeout_order_expired": timeout_expired},
    }


def _summaries(
    *,
    temporal_actions: dict[str, int] | None = None,
    attention_actions: dict[str, int] | None = None,
    temporal_human: int = 7,
    attention_human: int = 7,
    temporal_errors: list[str] | None = None,
    attention_errors: list[str] | None = None,
    temporal_expired: bool = True,
    attention_expired: bool = True,
) -> dict:
    return {
        "temporal_only": _summary(
            actions=temporal_actions,
            human_sent=temporal_human,
            human_errors=temporal_errors,
            timeout_expired=temporal_expired,
        ),
        "attention_org": _summary(
            actions=(
                attention_actions
                if attention_actions is not None
                else {"context_compressed": 8, "cooldowns": 5}
            ),
            human_sent=attention_human,
            human_errors=attention_errors,
            timeout_expired=attention_expired,
        ),
    }


class PreflightParityTests(unittest.TestCase):
    def test_only_controller_mode_may_differ(self) -> None:
        temporal = load_policy(ROOT / "plans" / "policy_order_temporal_only_v1.json")
        attention = load_policy(ROOT / "plans" / "policy_order_homeostatic_v1.json")
        self.assertEqual(_policy_parity_diff(temporal, attention), {})
        # The mode is the intended difference; even making the policies equal
        # outside the mode must remain acceptable.
        self.assertEqual(
            _policy_parity_diff(replace(temporal, controller_mode="homeostatic"), attention),
            {},
        )

    def test_any_other_policy_difference_is_reported(self) -> None:
        temporal = load_policy(ROOT / "plans" / "policy_order_temporal_only_v1.json")
        attention = load_policy(ROOT / "plans" / "policy_order_homeostatic_v1.json")
        for changes, key in [
            ({"context_pressure_high": 0.65}, "context_pressure_high"),
            ({"provider": "mock"}, "provider"),
            ({"max_concurrent_leases": 1}, "max_concurrent_leases"),
            ({"token_budget_tokens": 1000}, "token_budget_tokens"),
            ({"approval_timeout_seconds": 30.0}, "approval_timeout_seconds"),
        ]:
            with self.subTest(key=key):
                changed = replace(attention, **changes)
                diff = _policy_parity_diff(temporal, changed)
                self.assertIn(key, diff)
                self.assertEqual(diff[key][0], getattr(temporal, key))
                self.assertEqual(diff[key][1], getattr(changed, key))


class ActivationGateTests(unittest.TestCase):
    def test_valid_when_all_requirements_hold(self) -> None:
        gate = _activation_gate(_summaries(), 7, {})
        self.assertTrue(gate["valid"])
        self.assertEqual(gate["temporal_only_controller_actions"], 0)
        self.assertEqual(gate["attention_org_controller_actions"], 13)
        self.assertTrue(gate["human_signals_complete"])
        self.assertTrue(gate["timeout_order_expired_both"])

    def test_observations_do_not_count_as_controller_actions(self) -> None:
        summaries = _summaries(
            attention_actions={
                "calibration_samples": 48,
                "pressure_overshoots": 2,
                "approval_expiries": 1,
            }
        )
        gate = _activation_gate(summaries, 7, {})
        self.assertEqual(gate["attention_org_controller_actions"], 0)
        self.assertFalse(gate["attention_org_has_actuation"])
        self.assertFalse(gate["valid"])

    def test_each_negative_condition_invalidates_gate(self) -> None:
        cases = {
            "static_controller_action": _summaries(temporal_actions={"cooldowns": 1}),
            "attention_no_action": _summaries(attention_actions={}),
            "temporal_human_incomplete": _summaries(temporal_human=6),
            "attention_human_incomplete": _summaries(attention_human=6),
            "temporal_human_error": _summaries(temporal_errors=["signal failed"]),
            "attention_human_error": _summaries(attention_errors=["signal failed"]),
            "temporal_timeout_not_expired": _summaries(temporal_expired=False),
            "attention_timeout_not_expired": _summaries(attention_expired=False),
        }
        for name, summaries in cases.items():
            with self.subTest(name=name):
                gate = _activation_gate(summaries, 7, {})
                self.assertFalse(gate["valid"], name)
                self.assertIn("valid", gate)

    def test_policy_parity_failure_invalidates_gate(self) -> None:
        gate = _activation_gate(
            _summaries(), 7, {"context_pressure_high": (0.70, 0.65)}
        )
        self.assertFalse(gate["policy_parity_outside_controller_mode"])
        self.assertFalse(gate["valid"])

    def test_expected_human_signal_count_is_used(self) -> None:
        # The same summaries are invalid if the campaign expects 8 human
        # decisions instead of 7; the gate must not hard-code 7.
        self.assertFalse(_activation_gate(_summaries(), 8, {})["valid"])
        self.assertTrue(_activation_gate(_summaries(), 7, {})["valid"])


if __name__ == "__main__":
    unittest.main()
