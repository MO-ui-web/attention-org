from __future__ import annotations

import unittest
from pathlib import Path

from attention_org.data import load_order_campaign, load_work_orders
from attention_org.models import Paragraph, WorkOrder
from attention_org.plan import PlanError, validate_work_orders

ROOT = Path(__file__).resolve().parent.parent


def _order(**overrides) -> WorkOrder:
    defaults = {
        "work_id": "ORD-TEST-1",
        "question": "Process the order.",
        "paragraphs": [Paragraph("Order record", "Order total: $10.00.")],
        "priority": 5,
        "value": 0.5,
    }
    defaults.update(overrides)
    return WorkOrder(**defaults)


class WorkOrderIntakeTests(unittest.TestCase):
    def test_valid_orders_pass(self) -> None:
        orders = [_order(), _order(work_id="ORD-TEST-2")]
        self.assertEqual(validate_work_orders(orders), orders)
        campaign_orders, _campaign = load_order_campaign(
            ROOT / "data" / "order_campaign_8.json"
        )
        self.assertEqual(len(campaign_orders), 8)
        self.assertEqual(len(load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", 2)), 2)

    def test_invalid_work_orders_are_rejected(self) -> None:
        cases = [
            ({"work_id": "../escape"}, "work_id"),
            ({"work_id": ""}, "work_id"),
            ({"question": "  "}, "question"),
            ({"question": "x" * 4001}, "question"),
            ({"priority": 0}, "priority"),
            ({"priority": 11}, "priority"),
            ({"priority": True}, "priority"),
            ({"value": -0.1}, "value"),
            ({"value": 1.5}, "value"),
            ({"value": float("nan")}, "value"),
            ({"paragraphs": []}, "paragraph"),
            ({"paragraphs": [Paragraph(" ", "text")]}, "title"),
            ({"paragraphs": [Paragraph("title", " ")]}, "text"),
            ({"paragraphs": [Paragraph("title", "x" * 20_001)]}, "text"),
            ({"paragraphs": [Paragraph("title", "x\x00")]}, "NUL"),
        ]
        for changes, expected in cases:
            with self.subTest(changes=changes):
                with self.assertRaises(PlanError) as ctx:
                    validate_work_orders([_order(**changes)])
                self.assertIn(expected.lower(), str(ctx.exception).lower())

    def test_duplicate_ids_and_too_many_paragraphs_are_rejected(self) -> None:
        with self.assertRaises(PlanError):
            validate_work_orders([_order(), _order()])
        too_many = [Paragraph(f"P{i}", "text") for i in range(51)]
        with self.assertRaises(PlanError):
            validate_work_orders([_order(paragraphs=too_many)])


class ScenarioLabelIsolationTests(unittest.TestCase):
    def test_hidden_labels_are_not_in_prompt_paragraphs(self) -> None:
        orders, campaign = load_order_campaign(ROOT / "data" / "order_campaign_8.json")
        hidden = (
            "gold_decision",
            "expected_outcome",
            "human_decision",
            "priority",
            "payment_expected",
            "inventory_expected",
            "risk_expected",
            "synthetic",
        )
        for order in orders:
            joined = "\n".join(p.text for p in order.paragraphs).lower()
            for token in hidden:
                self.assertNotIn(token, joined, f"{order.work_id} leaks {token}")
        self.assertEqual(len(campaign["labels"]), 8)
        self.assertEqual(campaign["timeout_order_id"], "ORD-1003")


if __name__ == "__main__":
    unittest.main()
