from __future__ import annotations

import json
import unittest
from dataclasses import replace
from pathlib import Path

from attention_org.controller import compression_is_worthwhile
from attention_org.data import load_background_campaign
from attention_org.evaluation_background import (
    _activation_gate_background,
    _expected_human_counts,
)
from attention_org.plan import PlanError, load_plan, load_policy, validate_plan
from attention_org.rules import SUPPORTED_POSTCONDITIONS

ROOT = Path(__file__).resolve().parent.parent


def _step(plan, step_id):
    return next(step for step in plan.steps if step.id == step_id)


def _replace_step(plan, step_id, **changes):
    return replace(
        plan,
        steps=[
            replace(step, **changes) if step.id == step_id else step
            for step in plan.steps
        ],
    )


class BackgroundPlanDesignTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = load_plan(ROOT / "plans" / "background_check_org_v3.json")
        self.orders, self.campaign = load_background_campaign(
            ROOT / "data" / "background_check_campaign_8.json"
        )
        self.labels = self.campaign["labels"]

    def test_plan_has_two_human_gates_and_conditional_branches(self) -> None:
        self.assertEqual(self.plan.final_step_id, "adjudication")
        gates = {step.id for step in self.plan.steps if step.requires_approval}
        self.assertEqual(gates, {"consent_packet", "adjudication"})
        self.assertFalse(_step(self.plan, "consent_packet").requires_answer)
        self.assertTrue(_step(self.plan, "adjudication").requires_answer)

        self.assertEqual(
            _step(self.plan, "federal_criminal").run_if,
            [{"step": "ssn_trace", "answer_in": ["valid"]}],
        )
        for step_id in ("state_criminal", "motor_vehicle", "employment_verification"):
            self.assertEqual(
                _step(self.plan, step_id).run_if,
                [
                    {"step": "intake", "answer_in": ["full"]},
                    {"step": "ssn_trace", "answer_in": ["valid"]},
                ],
            )
        self.assertEqual(_step(self.plan, "adjudication").run_if, [])
        # All eight steps use the lean contract.
        self.assertTrue(all(step.prompt_profile == "lean" for step in self.plan.steps))

    def test_role_scoped_context(self) -> None:
        self.assertEqual(_step(self.plan, "intake").paragraph_indices, [0])
        self.assertEqual(_step(self.plan, "consent_packet").paragraph_indices, [0, 6])
        self.assertEqual(_step(self.plan, "ssn_trace").paragraph_indices, [1])
        self.assertEqual(_step(self.plan, "federal_criminal").paragraph_indices, [2])
        self.assertEqual(_step(self.plan, "state_criminal").paragraph_indices, [3])
        self.assertEqual(_step(self.plan, "motor_vehicle").paragraph_indices, [4])
        self.assertEqual(
            _step(self.plan, "employment_verification").paragraph_indices, [5]
        )
        self.assertEqual(_step(self.plan, "adjudication").paragraph_indices, [6])
        # The SSN step does not need any upstream card: it only reads P2.
        self.assertEqual(_step(self.plan, "ssn_trace").upstream_fields, [])
        # Adjudication receives compact cards, not full evidence bodies.
        self.assertEqual(
            _step(self.plan, "adjudication").upstream_fields,
            ["summary", "answer", "confidence"],
        )
        self.assertEqual(_step(self.plan, "adjudication").postcondition, "background_adjudication")
        for step_id in (
            "intake",
            "consent_packet",
            "ssn_trace",
            "federal_criminal",
            "state_criminal",
            "motor_vehicle",
            "employment_verification",
            "adjudication",
        ):
            self.assertIn(
                _step(self.plan, step_id).postcondition or "none",
                SUPPORTED_POSTCONDITIONS | {"none"},
            )

    def test_budgets_stay_within_v2_range(self) -> None:
        # v3 is a new task, but budgets must not be inflated past the v2 range.
        v2 = load_plan(ROOT / "plans" / "order_release_org_v2.json")
        v2_max = max(agent.attention_budget_tokens for agent in v2.agents)
        for agent in self.plan.agents:
            self.assertLessEqual(
                agent.attention_budget_tokens,
                v2_max,
                f"agent {agent.id} budget exceeds v2 max",
            )
        self.assertEqual(
            {a.id: a.attention_budget_tokens for a in self.plan.agents},
            {
                "intake": 1900,
                "consent": 2800,
                "ssn_trace": 1900,
                "federal_criminal": 1900,
                "state_criminal": 1900,
                "motor_vehicle": 1900,
                "employment_verification": 1900,
                "adjudicator": 2800,
            },
        )

    def test_data_matches_background_contract(self) -> None:
        self.assertEqual(len(self.orders), 8)
        self.assertEqual(len(self.labels), 8)
        self.assertTrue(all(len(order.paragraphs) == 7 for order in self.orders))
        expected = _expected_human_counts(self.labels)
        self.assertEqual(expected["human_signals"], 12)
        self.assertEqual(expected["consent_signals"], 7)
        self.assertEqual(expected["final_signals"], 5)
        self.assertEqual(expected["consent_expiries"], 1)
        self.assertEqual(expected["final_expiries"], 1)
        self.assertEqual(
            {wid: label["expected_outcome"] for wid, label in self.labels.items()},
            {
                "CAND-1001": "completed",
                "CAND-1002": "completed",
                "CAND-1003": "rejected",
                "CAND-1004": "rejected",
                "CAND-1005": "expired",
                "CAND-1006": "rejected",
                "CAND-1007": "expired",
                "CAND-1008": "rejected",
            },
        )
        self.assertEqual(
            sorted(w for w, l in self.labels.items() if l["reached_adjudication"]),
            ["CAND-1001", "CAND-1002", "CAND-1003", "CAND-1004", "CAND-1005", "CAND-1008"],
        )
        # Hidden labels never leak into agent-visible text.
        forbidden = (
            "expected_outcome",
            "expected_final_answer",
            "consent_decision",
            "final_decision",
            "reached_adjudication",
            "gold",
            "synthetic",
        )
        for order in self.orders:
            visible = " ".join(
                [order.question]
                + [p.title for p in order.paragraphs]
                + [p.text for p in order.paragraphs]
            ).lower()
            for token in forbidden:
                self.assertNotIn(token, visible, f"{token} leaked into {order.work_id}")
        # Invalid SSN candidate settles as not_eligible without running searches.
        self.assertEqual(self.labels["CAND-1004"]["expected_final_answer"], "not_eligible")
        self.assertEqual(self.labels["CAND-1004"]["tier"], "full")

    def test_policy_pair_and_compression_settings(self) -> None:
        temporal = load_policy(ROOT / "plans" / "policy_background_temporal_only_v3.json")
        attention = load_policy(ROOT / "plans" / "policy_background_homeostatic_v3.json")
        self.assertEqual(temporal.controller_mode, "static")
        self.assertEqual(attention.controller_mode, "homeostatic")
        diff = {
            field
            for field in temporal.__dataclass_fields__
            if field != "controller_mode"
            and getattr(temporal, field) != getattr(attention, field)
        }
        self.assertEqual(diff, set())
        self.assertLess(attention.context_pressure_high, 0.55)
        self.assertEqual(attention.approval_timeout_seconds, 8.0)
        self.assertEqual(attention.compression_min_upstream_tokens, 120)
        self.assertEqual(attention.compression_min_upstream_fraction, 0.06)

    def test_v3_compression_floor_can_act_on_compact_adjudication_handoff(self) -> None:
        # Default (v2) floor: a 256-token adjudication handoff is too small.
        self.assertFalse(
            compression_is_worthwhile(upstream_tokens=256, attention_budget_tokens=2800)
        )
        # v3 policy floor: the same handoff is worthwhile.
        self.assertTrue(
            compression_is_worthwhile(
                upstream_tokens=256,
                attention_budget_tokens=2800,
                min_upstream_tokens=120,
                min_upstream_fraction=0.06,
            )
        )
        # Still refuses very small handoffs.
        self.assertFalse(
            compression_is_worthwhile(
                upstream_tokens=100,
                attention_budget_tokens=2800,
                min_upstream_tokens=120,
                min_upstream_fraction=0.06,
            )
        )
        # SSN step's 170-token upstream reaches the v3 floor, but it has no
        # upstream card at all now (minimal context), so no compression applies.
        self.assertEqual(_step(self.plan, "ssn_trace").upstream_fields, [])


class ConditionalPlanValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = load_plan(ROOT / "plans" / "background_check_org_v3.json")

    def _assert_invalid(self, plan, needle: str) -> None:
        with self.assertRaises(PlanError) as ctx:
            validate_plan(plan)
        self.assertIn(needle, str(ctx.exception))

    def test_unknown_condition_step_is_rejected(self) -> None:
        plan = _replace_step(
            self.plan,
            "federal_criminal",
            run_if=[{"step": "missing_step", "answer_in": ["valid"]}],
        )
        self._assert_invalid(plan, "references unknown step")

    def test_condition_must_reference_an_ancestor(self) -> None:
        # adjudication is a descendant, not an ancestor, of federal_criminal.
        plan = _replace_step(
            self.plan,
            "federal_criminal",
            run_if=[{"step": "adjudication", "answer_in": ["eligible"]}],
        )
        self._assert_invalid(plan, "not an ancestor")

    def test_condition_cannot_reference_non_answer_step(self) -> None:
        plan = _replace_step(
            self.plan,
            "federal_criminal",
            run_if=[{"step": "consent_packet", "answer_in": ["approved"]}],
        )
        self._assert_invalid(plan, "produces no answer")

    def test_condition_answers_must_be_allowed(self) -> None:
        plan = _replace_step(
            self.plan,
            "federal_criminal",
            run_if=[{"step": "ssn_trace", "answer_in": ["approved"]}],
        )
        self._assert_invalid(plan, "outside its allowed_answers")

    def test_final_step_cannot_be_conditional(self) -> None:
        plan = _replace_step(
            self.plan,
            "adjudication",
            run_if=[{"step": "intake", "answer_in": ["full"]}],
        )
        self._assert_invalid(plan, "final step must always run")

    def test_requires_approval_must_be_boolean(self) -> None:
        plan = _replace_step(self.plan, "consent_packet", requires_approval="yes")
        self._assert_invalid(plan, "requires_approval must be boolean")


def _summary(
    *,
    actions: dict[str, int] | None = None,
    human_sent: int = 12,
    human_errors: list[str] | None = None,
    consent_expiries: int = 1,
    final_expiries: int = 1,
    outcome_match: int = 8,
    recommendation_correct: int = 6,
    recommendation_checked: int = 6,
    validation_failures: int = 0,
    human_gate_matches: int = 8,
) -> dict:
    return {
        "loops": {"loop_counts": dict(actions or {})},
        "human_script": {
            "sent": [{"work_id": f"W{i}"} for i in range(human_sent)],
            "errors": list(human_errors or []),
        },
        "temporal": {
            "consent_expiries": consent_expiries,
            "final_expiries": final_expiries,
            "durable_approval_expiries": consent_expiries + final_expiries,
            "timeout_candidates_expired": (
                consent_expiries == 1 and final_expiries == 1
            ),
        },
        "score": {
            "n_candidates": 8,
            "outcome_match": outcome_match,
            "outcome_match_rate": outcome_match / 8,
            "recommendation_correct": recommendation_correct,
            "recommendation_checked": recommendation_checked,
            "recommendation_accuracy": recommendation_correct
            / max(1, recommendation_checked),
            "success_rate": min(outcome_match, 8) / 8,
            "validation_failures": validation_failures,
            "human_gate_matches": human_gate_matches,
        },
    }


def _summaries(
    *,
    temporal_actions: dict[str, int] | None = None,
    attention_actions: dict[str, int] | None = None,
    temporal_human: int = 12,
    attention_human: int = 12,
    temporal_errors: list[str] | None = None,
    attention_errors: list[str] | None = None,
    temporal_consent_expiries: int = 1,
    temporal_final_expiries: int = 1,
    attention_consent_expiries: int = 1,
    attention_final_expiries: int = 1,
    temporal_kwargs: dict | None = None,
    attention_kwargs: dict | None = None,
) -> dict:
    return {
        "temporal_only": _summary(
            actions=temporal_actions,
            human_sent=temporal_human,
            human_errors=temporal_errors,
            consent_expiries=temporal_consent_expiries,
            final_expiries=temporal_final_expiries,
            **(temporal_kwargs or {}),
        ),
        "attention_org": _summary(
            actions=(
                attention_actions
                if attention_actions is not None
                else {"context_compressed": 4, "concurrency_limit_changes": 12}
            ),
            human_sent=attention_human,
            human_errors=attention_errors,
            consent_expiries=attention_consent_expiries,
            final_expiries=attention_final_expiries,
            **(attention_kwargs or {}),
        ),
    }


class BackgroundGateTests(unittest.TestCase):
    def test_valid_when_all_requirements_hold(self) -> None:
        gate = _activation_gate_background(_summaries(), 12, 1, 1, {})
        self.assertTrue(gate["valid"])
        self.assertTrue(gate["quality_gate_valid"])
        self.assertEqual(gate["temporal_only_controller_actions"], 0)
        self.assertEqual(gate["attention_org_controller_actions"], 16)
        self.assertTrue(gate["human_signals_complete"])
        self.assertTrue(gate["approval_expiries_complete"])

    def test_each_negative_condition_invalidates_gate(self) -> None:
        cases = {
            "static_controller_action": _summaries(temporal_actions={"cooldowns": 1}),
            "attention_no_action": _summaries(attention_actions={}),
            "temporal_human_incomplete": _summaries(temporal_human=11),
            "attention_human_incomplete": _summaries(attention_human=11),
            "temporal_human_error": _summaries(temporal_errors=["signal failed"]),
            "attention_human_error": _summaries(attention_errors=["signal failed"]),
            "missing_consent_expiry": _summaries(attention_consent_expiries=0),
            "missing_final_expiry": _summaries(temporal_final_expiries=0),
            "extra_expiry": _summaries(attention_final_expiries=2),
            "outcomes_wrong": _summaries(
                attention_kwargs={"outcome_match": 7}
            ),
            "recommendation_wrong": _summaries(
                attention_kwargs={"recommendation_correct": 5}
            ),
            "validation_failure": _summaries(
                temporal_kwargs={"validation_failures": 1}
            ),
            "human_gate_mismatch": _summaries(
                attention_kwargs={"human_gate_matches": 7}
            ),
        }
        for name, summaries in cases.items():
            with self.subTest(name=name):
                gate = _activation_gate_background(summaries, 12, 1, 1, {})
                self.assertFalse(gate["valid"], name)

    def test_policy_parity_failure_invalidates_gate(self) -> None:
        gate = _activation_gate_background(
            _summaries(), 12, 1, 1, {"context_pressure_high": (0.55, 0.40)}
        )
        self.assertFalse(gate["policy_parity_outside_controller_mode"])
        self.assertFalse(gate["valid"])


if __name__ == "__main__":
    unittest.main()
