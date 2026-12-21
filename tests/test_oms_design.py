from __future__ import annotations

import unittest
from dataclasses import replace
from pathlib import Path

from attention_org.data import load_oms_campaign
from attention_org.evaluation_oms import (
    _activation_gate_oms,
    _expected_human_counts,
    _observed_order_status,
)
from attention_org.plan import PlanError, load_plan, load_policy, validate_plan

ROOT = Path(__file__).resolve().parent.parent


def _step(plan, step_id):
    return next(step for step in plan.steps if step.id == step_id)


class OmsDesignTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = load_plan(ROOT / "plans" / "oms_order_org_v3.json")
        self.single = load_plan(ROOT / "plans" / "oms_order_single_v3.json")
        self.orders, self.campaign = load_oms_campaign(
            ROOT / "data" / "oms_order_campaign_8.json"
        )
        self.labels = self.campaign["labels"]

    def test_multi_agent_plan_shape_and_branches(self) -> None:
        self.assertEqual(self.plan.final_step_id, "resolution")
        self.assertEqual(
            [s.id for s in self.plan.steps],
            [
                "intake",
                "inventory_plan",
                "customer_amendment",
                "fraud_check",
                "billing",
                "delivery",
                "resolution",
            ],
        )
        # Only the customer amendment step is a human gate; final resolution
        # completes without a manager gate (matching OMS order semantics).
        gates = {s.id for s in self.plan.steps if s.requires_approval}
        self.assertEqual(gates, {"customer_amendment"})
        self.assertFalse(_step(self.plan, "customer_amendment").requires_answer)
        self.assertTrue(_step(self.plan, "resolution").requires_answer)
        self.assertEqual(
            _step(self.plan, "customer_amendment").run_if,
            [{"step": "inventory_plan", "answer_in": ["needs_amendment"]}],
        )
        for step_id in ("billing", "delivery"):
            self.assertEqual(
                _step(self.plan, step_id).run_if,
                [{"step": "fraud_check", "answer_in": ["allow"]}],
            )
        self.assertEqual(_step(self.plan, "resolution").run_if, [])
        self.assertTrue(all(s.prompt_profile == "lean" for s in self.plan.steps))

    def test_role_scoped_context(self) -> None:
        self.assertEqual(_step(self.plan, "intake").paragraph_indices, [0])
        self.assertEqual(_step(self.plan, "inventory_plan").paragraph_indices, [0])
        self.assertEqual(_step(self.plan, "customer_amendment").paragraph_indices, [0, 2])
        self.assertEqual(_step(self.plan, "fraud_check").paragraph_indices, [0, 1])
        self.assertEqual(_step(self.plan, "billing").paragraph_indices, [0])
        self.assertEqual(_step(self.plan, "delivery").paragraph_indices, [])
        self.assertEqual(_step(self.plan, "resolution").paragraph_indices, [])
        self.assertEqual(_step(self.plan, "fraud_check").upstream_fields, ["summary", "answer", "confidence"])
        self.assertEqual(_step(self.plan, "resolution").upstream_fields, ["summary", "answer", "confidence"])
        for step in self.plan.steps:
            self.assertIn(step.postcondition or "none", {
                "oms_inventory", "oms_fraud", "oms_billing", "oms_delivery",
                "oms_resolution", "none",
            })

    def test_single_agent_plan(self) -> None:
        self.assertEqual(self.single.final_step_id, "resolution")
        self.assertEqual(
            [s.id for s in self.single.steps],
            ["triage", "customer_amendment", "resolution"],
        )
        self.assertEqual([a.id for a in self.single.agents], ["generalist"])
        self.assertEqual(
            _step(self.single, "customer_amendment").run_if,
            [{"step": "triage", "answer_in": ["needs_amendment"]}],
        )
        self.assertTrue(_step(self.single, "customer_amendment").requires_approval)
        self.assertFalse(_step(self.single, "resolution").requires_approval)
        self.assertEqual(_step(self.single, "resolution").paragraph_indices, [0, 1, 2])
        self.assertEqual(_step(self.single, "resolution").postcondition, "oms_single_resolution")
        self.assertEqual(_step(self.single, "triage").postcondition, "oms_triage")
        self.assertLessEqual(
            max(a.attention_budget_tokens for a in self.single.agents), 3700
        )

    def test_budgets_stay_within_v2_range(self) -> None:
        v2 = load_plan(ROOT / "plans" / "order_release_org_v2.json")
        v2_max = max(a.attention_budget_tokens for a in v2.agents)
        for agent in self.plan.agents:
            self.assertLessEqual(agent.attention_budget_tokens, v2_max, agent.id)
        self.assertEqual(
            {a.id: a.attention_budget_tokens for a in self.plan.agents},
            {
                "intake": 2200,
                "inventory": 2400,
                "customer_liaison": 2400,
                "fraud": 2600,
                "billing": 2300,
                "courier": 2400,
                "resolver": 2800,
            },
        )

    def test_policies(self) -> None:
        temporal = load_policy(ROOT / "plans" / "policy_oms_temporal_only_v3.json")
        attention = load_policy(ROOT / "plans" / "policy_oms_homeostatic_v3.json")
        single = load_policy(ROOT / "plans" / "policy_oms_single_v3.json")
        self.assertEqual(temporal.controller_mode, "static")
        self.assertEqual(attention.controller_mode, "homeostatic")
        self.assertEqual(single.controller_mode, "static")
        self.assertEqual(
            {
                field
                for field in temporal.__dataclass_fields__
                if field != "controller_mode"
                and getattr(temporal, field) != getattr(attention, field)
            },
            set(),
        )
        self.assertEqual(attention.approval_timeout_seconds, 8.0)
        self.assertFalse(attention.require_human_approval)
        self.assertFalse(single.require_human_approval)
        self.assertLessEqual(single.context_pressure_high, 0.55)

    def test_data_contract_and_gold(self) -> None:
        self.assertEqual(len(self.orders), 8)
        self.assertTrue(all(len(o.paragraphs) == 3 for o in self.orders))
        expected = _expected_human_counts(self.labels)
        self.assertEqual(expected["human_signals"], 3)
        self.assertEqual(expected["expiries"], 1)
        self.assertEqual(expected["amend"], 2)
        self.assertEqual(expected["cancel"], 1)
        self.assertEqual(expected["none"], 1)
        self.assertEqual(expected["not_required"], 4)
        self.assertEqual(
            {wid: label["expected_order_status"] for wid, label in self.labels.items()},
            {
                "OMS-4001": "completed",
                "OMS-4002": "failed",
                "OMS-4003": "failed",
                "OMS-4004": "failed",
                "OMS-4005": "cancelled",
                "OMS-4006": "completed",
                "OMS-4007": "timedOut",
                "OMS-4008": "completed",
            },
        )
        self.assertEqual(
            {wid: label["expected_task_status"] for wid, label in self.labels.items()},
            {
                "OMS-4001": "completed",
                "OMS-4002": "completed",
                "OMS-4003": "completed",
                "OMS-4004": "completed",
                "OMS-4005": "rejected",
                "OMS-4006": "completed",
                "OMS-4007": "expired",
                "OMS-4008": "completed",
            },
        )
        expected_charges = {
            "OMS-4001": 230,
            "OMS-4002": 350,
            "OMS-4003": 295,
            "OMS-4004": 164,
            "OMS-4005": 185,
            "OMS-4006": 790,
            "OMS-4007": 185,
            "OMS-4008": 240,
        }
        self.assertEqual(
            {wid: label["expected_charges"] for wid, label in self.labels.items()},
            expected_charges,
        )
        self.assertEqual(
            {wid: label["expected_fraud"] for wid, label in self.labels.items()},
            {
                "OMS-4001": "allow",
                "OMS-4002": "block_limit",
                "OMS-4003": "block_limit",
                "OMS-4004": "block_maintenance",
                "OMS-4005": "not_reached",
                "OMS-4006": "allow",
                "OMS-4007": "not_reached",
                "OMS-4008": "allow",
            },
        )
        self.assertEqual(
            {wid: label["customer_action"] for wid, label in self.labels.items()},
            {
                "OMS-4001": "not_required",
                "OMS-4002": "not_required",
                "OMS-4003": "amend",
                "OMS-4004": "not_required",
                "OMS-4005": "cancel",
                "OMS-4006": "not_required",
                "OMS-4007": "none",
                "OMS-4008": "amend",
            },
        )
        forbidden = (
            "expected_order_status",
            "expected_task_status",
            "expected_final_answer",
            "expected_inventory",
            "expected_fraud",
            "expected_billing",
            "expected_delivery",
            "customer_action",
            "expected_shipments",
            "expected_subtotal",
            "expected_charges",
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

    def test_observed_order_status_mapping(self) -> None:
        self.assertEqual(_observed_order_status("completed", "completed"), "completed")
        self.assertEqual(_observed_order_status("completed", "failed"), "failed")
        self.assertEqual(_observed_order_status("rejected", None), "cancelled")
        self.assertEqual(_observed_order_status("expired", None), "timedOut")
        self.assertEqual(_observed_order_status("completed", None), "unknown")

    def test_condition_validation_rejects_bad_run_if(self) -> None:
        plan = replace(
            self.plan,
            steps=[
                replace(
                    s,
                    run_if=[{"step": "resolution", "answer_in": ["completed"]}],
                )
                if s.id == "billing"
                else s
                for s in self.plan.steps
            ],
        )
        with self.assertRaises(PlanError) as ctx:
            validate_plan(plan)
        self.assertIn("not an ancestor", str(ctx.exception))


def _summary(
    *,
    actions: dict[str, int] | None = None,
    human_sent: int = 3,
    human_errors: list[str] | None = None,
    expiries: int = 1,
    timeout_expired: bool = True,
    **overrides,
) -> dict:
    score = {
        "n_orders": 8,
        "order_status_match": 8,
        "order_status_match_rate": 1.0,
        "task_status_match": 8,
        "task_status_match_rate": 1.0,
        "final_checked": 6,
        "final_correct": 6,
        "final_accuracy": 1.0,
        "decision_checks_passed": 13,
        "decision_checks_total": 13,
        "decisions_correct": True,
        "validation_failures": 0,
        "human_gate_matches": 8,
        "success_count": 8,
        "success_rate": 1.0,
    }
    score.update(overrides)
    return {
        "loops": {"loop_counts": dict(actions or {})},
        "human_script": {
            "sent": [{"work_id": f"W{i}"} for i in range(human_sent)],
            "errors": list(human_errors or []),
        },
        "temporal": {
            "customer_expiries": expiries,
            "timeout_candidate_expired": timeout_expired,
        },
        "score": score,
    }


def _summaries(
    *,
    temporal_actions: dict[str, int] | None = None,
    attention_actions: dict[str, int] | None = None,
    single_kwargs: dict | None = None,
    temporal_kwargs: dict | None = None,
    attention_kwargs: dict | None = None,
) -> dict:
    return {
        "single_agent": _summary(**(single_kwargs or {})),
        "temporal_only": _summary(
            actions=temporal_actions, **(temporal_kwargs or {})
        ),
        "attention_org": _summary(
            actions=(
                attention_actions
                if attention_actions is not None
                else {"cooldowns": 1, "context_compressed": 2}
            ),
            **(attention_kwargs or {}),
        ),
    }


class OmsGateTests(unittest.TestCase):
    def test_valid(self) -> None:
        gate = _activation_gate_oms(_summaries(), 3, 1, {})
        self.assertTrue(gate["valid"])
        self.assertTrue(gate["quality_gate_valid"])
        self.assertEqual(gate["temporal_only_controller_actions"], 0)
        self.assertEqual(gate["attention_org_controller_actions"], 3)

    def test_negative_conditions(self) -> None:
        cases = {
            "static_action": _summaries(temporal_actions={"cooldowns": 1}),
            "no_attention_action": _summaries(attention_actions={}),
            "single_human_incomplete": _summaries(
                single_kwargs={"human_sent": 2}
            ),
            "single_error": _summaries(
                single_kwargs={"human_errors": ["signal failed"]}
            ),
            "single_expiry_missing": _summaries(
                single_kwargs={"expiries": 0}
            ),
            "attention_timeout_not_expired": _summaries(
                attention_kwargs={"timeout_expired": False}
            ),
            "attention_task_wrong": _summaries(
                attention_kwargs={"task_status_match": 7}
            ),
            "temporal_validation_failure": _summaries(
                temporal_kwargs={"validation_failures": 1}
            ),
            "attention_recommendation_wrong": _summaries(
                attention_kwargs={"final_correct": 5}
            ),
        }
        for name, summaries in cases.items():
            with self.subTest(name=name):
                self.assertFalse(
                    _activation_gate_oms(summaries, 3, 1, {})["valid"], name
                )

    def test_single_agent_failure_is_reported_not_gate_invalidating(self) -> None:
        summaries = _summaries(
            single_kwargs={"order_status_match": 7, "validation_failures": 2}
        )
        gate = _activation_gate_oms(summaries, 3, 1, {})
        self.assertTrue(gate["valid"])
        self.assertTrue(gate["quality_gate_valid"])
        self.assertFalse(gate["single_agent_quality_gate"])
        self.assertEqual(gate["quality"]["single_agent"]["order_status_match"], 7)

    def test_policy_parity_failure(self) -> None:
        gate = _activation_gate_oms(
            _summaries(), 3, 1, {"context_pressure_high": (0.42, 0.40)}
        )
        self.assertFalse(gate["policy_parity_outside_controller_mode"])
        self.assertFalse(gate["valid"])


if __name__ == "__main__":
    unittest.main()
