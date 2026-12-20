from __future__ import annotations

import unittest
from pathlib import Path

from attention_org.data import load_order_campaign
from attention_org.models import StepOutput, StepSpec
from attention_org.plan import load_plan
from attention_org.rules import (
    order_inventory_expected,
    order_payment_expected,
    order_risk_expected,
    validate_postcondition,
)
from attention_org.validation import OutputValidationError

ROOT = Path(__file__).resolve().parent.parent


def _output(answer: str) -> StepOutput:
    return StepOutput(
        summary="decision",
        evidence=[],
        confidence=0.9,
        open_questions=[],
        answer=answer,
        blocked_reason=None,
    )


class OrderRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.orders, self.campaign = load_order_campaign(
            ROOT / "data" / "order_campaign_8.json"
        )
        self.by_id = {order.work_id: order for order in self.orders}
        self.labels = self.campaign["labels"]
        self.plan = load_plan(ROOT / "plans" / "order_release_org_v2.json")
        self.steps = {step.id: step for step in self.plan.steps}

    def test_rules_recompute_every_gold_label(self) -> None:
        for order in self.orders:
            label = self.labels[order.work_id]
            self.assertEqual(
                order_payment_expected(order), label["payment_expected"], order.work_id
            )
            self.assertEqual(
                order_inventory_expected(order),
                label["inventory_expected"],
                order.work_id,
            )
            self.assertEqual(
                order_risk_expected(order), label["risk_expected"], order.work_id
            )
        self.assertEqual(self.campaign["timeout_order_id"], "ORD-1003")

    def test_payment_postcondition_rejects_wrong_decision(self) -> None:
        order = self.by_id["ORD-1002"]  # expired card
        step = self.steps["payment_check"]
        with self.assertRaises(OutputValidationError) as ctx:
            validate_postcondition(
                _output("pass"),
                step=step,
                work_order=order,
                upstream_handoffs={},
            )
        self.assertEqual(ctx.exception.code, "postcondition")
        validate_postcondition(
            _output("fail"), step=step, work_order=order, upstream_handoffs={}
        )

    def test_supervisor_consistency(self) -> None:
        order = self.by_id["ORD-1004"]  # insufficient stock, valid card
        step = self.steps["supervisor"]
        upstream = {
            "payment_check": _output("pass"),
            "inventory_check": _output("insufficient"),
            "risk_check": _output("high_value"),
        }
        with self.assertRaises(OutputValidationError):
            validate_postcondition(
                _output("approve"),
                step=step,
                work_order=order,
                upstream_handoffs=upstream,
            )
        validate_postcondition(
            _output("reject"),
            step=step,
            work_order=order,
            upstream_handoffs=upstream,
        )
        upstream["inventory_check"] = _output("sufficient")
        validate_postcondition(
            _output("approve"),
            step=step,
            work_order=order,
            upstream_handoffs=upstream,
        )

    def test_plan_declares_exact_answer_tokens_and_postconditions(self) -> None:
        self.assertEqual(self.steps["payment_check"].allowed_answers, ["pass", "fail"])
        self.assertEqual(self.steps["release"].allowed_answers, ["approve", "reject"])
        self.assertEqual(
            self.steps["supervisor"].postcondition, "order_supervisor_consistency"
        )
        self.assertTrue(self.steps["release"].answer_must_be_supported)
        self.assertTrue(self.steps["intake"].block_on_blocked_reason)


if __name__ == "__main__":
    unittest.main()
