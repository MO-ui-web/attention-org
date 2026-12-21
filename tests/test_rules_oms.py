from __future__ import annotations

import json
import re
import unittest
from dataclasses import replace
from pathlib import Path

from attention_org.data import load_oms_campaign
from attention_org.models import Paragraph, StepOutput, WorkOrder
from attention_org.plan import load_plan
from attention_org.rules import (
    POSTCONDITIONS,
    SUPPORTED_POSTCONDITIONS,
    _oms_available_charges,
    oms_billing_expected,
    oms_delivery_expected,
    oms_fraud_expected,
    oms_inventory_expected,
    oms_resolution_expected,
    oms_single_resolution_expected,
    oms_triage_expected,
    validate_postcondition,
)
from attention_org.validation import OutputValidationError, parse_step_output

ROOT = Path(__file__).resolve().parent.parent
DATA_PATH = ROOT / "data" / "oms_order_campaign_8.json"
ORG_PLAN_PATH = ROOT / "plans" / "oms_order_org_v3.json"
SINGLE_PLAN_PATH = ROOT / "plans" / "oms_order_single_v3.json"

P1_TITLE = "Order and warehouse record"
P2_TITLE = "Customer and fraud profile"
P3_TITLE = "OMS order policy"

INVENTORY_TOKENS = ("one_shipment", "multi_shipment", "needs_amendment")
FRAUD_TOKENS = ("allow", "block_limit", "block_maintenance")
BILLING_TOKENS = ("invoices_1", "invoices_2", "invoices_3")
DELIVERY_TOKENS = ("delivered_1", "delivered_2", "delivered_3")
RESOLUTION_TOKENS = ("completed", "failed")
TRIAGE_TOKENS = ("in_stock", "needs_amendment")

# Gold table transcribed from the campaign's visible records and policy. These
# values are intentionally independent of the parsing code under test.
GOLD_INVENTORY: dict[str, str] = {
    "OMS-4001": "one_shipment",
    "OMS-4002": "multi_shipment",
    "OMS-4003": "needs_amendment",
    "OMS-4004": "one_shipment",
    "OMS-4005": "needs_amendment",
    "OMS-4006": "multi_shipment",
    "OMS-4007": "needs_amendment",
    "OMS-4008": "needs_amendment",
}

GOLD_TRIAGE: dict[str, str] = {
    "OMS-4001": "in_stock",
    "OMS-4002": "in_stock",
    "OMS-4003": "needs_amendment",
    "OMS-4004": "in_stock",
    "OMS-4005": "needs_amendment",
    "OMS-4006": "in_stock",
    "OMS-4007": "needs_amendment",
    "OMS-4008": "needs_amendment",
}

# Fraud, billing, and delivery only run when the preceding gates/checks allow
# them. 4005 is cancelled and 4007 times out at the customer amendment gate.
GOLD_FRAUD: dict[str, str] = {
    "OMS-4001": "allow",
    "OMS-4002": "block_limit",
    "OMS-4003": "block_limit",
    "OMS-4004": "block_maintenance",
    "OMS-4006": "allow",
    "OMS-4008": "allow",
}

GOLD_BILLING: dict[str, str] = {
    "OMS-4001": "invoices_1",
    "OMS-4006": "invoices_2",
    "OMS-4008": "invoices_2",
}

GOLD_DELIVERY: dict[str, str] = {
    "OMS-4001": "delivered_1",
    "OMS-4006": "delivered_2",
    "OMS-4008": "delivered_2",
}

GOLD_FINAL: dict[str, str] = {
    "OMS-4001": "completed",
    "OMS-4002": "failed",
    "OMS-4003": "failed",
    "OMS-4004": "failed",
    "OMS-4006": "completed",
    "OMS-4008": "completed",
}

GOLD_ORDER_STATUS: dict[str, str] = {
    "OMS-4001": "completed",
    "OMS-4002": "failed",
    "OMS-4003": "failed",
    "OMS-4004": "failed",
    "OMS-4005": "cancelled",
    "OMS-4006": "completed",
    "OMS-4007": "timedOut",
    "OMS-4008": "completed",
}

GOLD_TASK_STATUS: dict[str, str] = {
    "OMS-4001": "completed",
    "OMS-4002": "completed",
    "OMS-4003": "completed",
    "OMS-4004": "completed",
    "OMS-4005": "rejected",
    "OMS-4006": "completed",
    "OMS-4007": "expired",
    "OMS-4008": "completed",
}

GOLD_CUSTOMER_ACTION: dict[str, str] = {
    "OMS-4001": "not_required",
    "OMS-4002": "not_required",
    "OMS-4003": "amend",
    "OMS-4004": "not_required",
    "OMS-4005": "cancel",
    "OMS-4006": "not_required",
    "OMS-4007": "none",
    "OMS-4008": "amend",
}

# order -> (available shipments, available merchandise subtotal, total charges)
GOLD_CHARGES: dict[str, tuple[int, int, int]] = {
    "OMS-4001": (1, 200, 230),
    "OMS-4002": (2, 300, 350),
    "OMS-4003": (2, 250, 295),
    "OMS-4004": (1, 140, 164),
    "OMS-4005": (2, 150, 185),
    "OMS-4006": (2, 700, 790),
    "OMS-4007": (2, 150, 185),
    "OMS-4008": (2, 200, 240),
}


def _output(answer: str | None, *, blocked_reason: str | None = None) -> StepOutput:
    return StepOutput(
        summary="decision",
        evidence=[],
        confidence=0.9,
        open_questions=[],
        answer=answer,
        blocked_reason=blocked_reason,
    )


def _item(
    sku: str = "SKU-1",
    name: str = "Test Item",
    warehouse: str = "A",
    availability: str = "in_stock",
    price: int = 100,
    quantity: int = 1,
) -> str:
    return (
        f"- SKU {sku} | {name} | Warehouse {warehouse} | {availability} | "
        f"quantity {quantity} | unit price ${price}"
    )


def _synthetic_order(
    *,
    items: list[str],
    prior: str = "0",
    limit: str = "1000",
    history: str = "base limit $1000; no manager override",
    maintenance: str = "off",
    p3: str = "OMS order policy. Synthetic policy prose; no record values.",
    work_id: str = "OMS-9000",
) -> WorkOrder:
    p1 = "\n".join(
        [
            f"Order ID: {work_id}",
            "Customer: Synthetic Customer (CUST-S)",
            "Order sequence: 1",
            "Items:",
            *items,
        ]
    )
    p2 = "\n".join(
        [
            "Customer: Synthetic Customer (CUST-S)",
            f"Order ID: {work_id}",
            f"Prior cumulative charges: ${prior}",
            f"Effective per-customer spending limit: ${limit}",
            f"Spending limit history: {history}",
            f"Maintenance mode: {maintenance}",
        ]
    )
    return WorkOrder(
        work_id=work_id,
        question=f"Process order {work_id} under the OMS policy.",
        paragraphs=[
            Paragraph(title=P1_TITLE, text=p1),
            Paragraph(title=P2_TITLE, text=p2),
            Paragraph(title=P3_TITLE, text=p3),
        ],
    )


class OmsRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.orders, self.campaign = load_oms_campaign(DATA_PATH)
        self.by_id = {order.work_id: order for order in self.orders}
        self.labels = self.campaign["labels"]
        self.org_plan = load_plan(ORG_PLAN_PATH)
        self.single_plan = load_plan(SINGLE_PLAN_PATH)
        self.org_steps = {step.id: step for step in self.org_plan.steps}
        self.single_steps = {step.id: step for step in self.single_plan.steps}

    # ------------------------------------------------------------------
    # Test helpers
    # ------------------------------------------------------------------

    def _paragraph_text(self, order: WorkOrder, title: str) -> str:
        matches = [p.text for p in order.paragraphs if p.title == title]
        self.assertEqual(len(matches), 1, f"expected one {title!r} paragraph")
        return matches[0]

    def _replace_paragraph(
        self, order: WorkOrder, title: str, text: str
    ) -> WorkOrder:
        self.assertEqual(
            sum(1 for p in order.paragraphs if p.title == title),
            1,
            f"expected one {title!r} paragraph to replace",
        )
        paragraphs = [
            replace(paragraph, text=text) if paragraph.title == title else paragraph
            for paragraph in order.paragraphs
        ]
        return replace(order, paragraphs=paragraphs)

    def _sub_once(
        self, pattern: str, replacement: str, text: str, flags: int = 0
    ) -> str:
        new_text, count = re.subn(
            pattern, replacement, text, count=1, flags=flags
        )
        self.assertEqual(count, 1, f"pattern did not match once: {pattern!r}")
        return new_text

    def _set_p2_line(self, order: WorkOrder, prefix: str, value: str) -> WorkOrder:
        text = self._paragraph_text(order, P2_TITLE)
        pattern = re.compile(rf"^{re.escape(prefix)}:.*$", re.MULTILINE)
        new_text, count = pattern.subn(f"{prefix}: {value}", text, count=1)
        self.assertEqual(count, 1, f"missing {prefix!r} line")
        return self._replace_paragraph(order, P2_TITLE, new_text)

    def _set_limit(self, order: WorkOrder, amount: str) -> WorkOrder:
        return self._set_p2_line(
            order, "Effective per-customer spending limit", f"${amount}"
        )

    def _set_prior(self, order: WorkOrder, amount: str) -> WorkOrder:
        return self._set_p2_line(order, "Prior cumulative charges", f"${amount}")

    def _set_maintenance(self, order: WorkOrder, value: str) -> WorkOrder:
        return self._set_p2_line(order, "Maintenance mode", value)

    def _p2_prior(self, order: WorkOrder) -> int:
        match = re.search(
            r"^Prior cumulative charges:\s*\$([\d,]+)\s*$",
            self._paragraph_text(order, P2_TITLE),
            re.MULTILINE,
        )
        self.assertIsNotNone(match)
        assert match is not None
        return int(match.group(1).replace(",", ""))

    def _assert_rejected(
        self,
        output: StepOutput,
        step_id: str,
        work_order: WorkOrder,
        upstream: dict[str, StepOutput] | None = None,
        *,
        plan: str = "org",
    ) -> OutputValidationError:
        steps = self.org_steps if plan == "org" else self.single_steps
        with self.assertRaises(OutputValidationError) as ctx:
            validate_postcondition(
                output,
                step=steps[step_id],
                work_order=work_order,
                upstream_handoffs=upstream or {},
            )
        self.assertEqual(ctx.exception.code, "postcondition")
        return ctx.exception

    def _assert_postcondition_error(self, fn, *args) -> OutputValidationError:
        with self.assertRaises(OutputValidationError) as ctx:
            fn(*args)
        self.assertEqual(ctx.exception.code, "postcondition")
        return ctx.exception

    def _gold_resolution_upstream(self, work_id: str) -> dict[str, StepOutput]:
        """Direct handoffs a correct plan run produces for this order.

        Skipped steps contribute no handoff. The accepted customer amendment
        (answer null) is present only for 4003 and 4008.
        """

        upstream: dict[str, StepOutput] = {
            "inventory_plan": _output(GOLD_INVENTORY[work_id]),
        }
        if work_id in {"OMS-4003", "OMS-4008"}:
            upstream["customer_amendment"] = _output(None)
        upstream["fraud_check"] = _output(GOLD_FRAUD[work_id])
        if GOLD_FRAUD[work_id] == "allow":
            upstream["billing"] = _output(GOLD_BILLING[work_id])
            upstream["delivery"] = _output(GOLD_DELIVERY[work_id])
        return upstream

    # ------------------------------------------------------------------
    # Registry, plans, and campaign gold
    # ------------------------------------------------------------------

    def test_registry_registers_oms_postconditions_and_keeps_existing_rules(
        self,
    ) -> None:
        oms_names = {
            "oms_inventory",
            "oms_fraud",
            "oms_billing",
            "oms_delivery",
            "oms_resolution",
            "oms_triage",
            "oms_single_resolution",
        }
        self.assertEqual(SUPPORTED_POSTCONDITIONS, frozenset(POSTCONDITIONS))
        self.assertTrue(oms_names <= SUPPORTED_POSTCONDITIONS)
        for name in (
            "order_payment",
            "order_inventory",
            "order_risk",
            "order_supervisor_consistency",
            "background_tier",
            "background_ssn",
            "background_federal",
            "background_state",
            "background_motor",
            "background_employment",
            "background_adjudication",
        ):
            self.assertIn(name, SUPPORTED_POSTCONDITIONS)

    def test_oms_plans_bind_postconditions_and_answer_tokens(self) -> None:
        org_expected = {
            "inventory_plan": "oms_inventory",
            "fraud_check": "oms_fraud",
            "billing": "oms_billing",
            "delivery": "oms_delivery",
            "resolution": "oms_resolution",
        }
        for step_id, name in org_expected.items():
            self.assertEqual(self.org_steps[step_id].postcondition, name, step_id)
        self.assertIsNone(self.org_steps["intake"].postcondition)
        self.assertIsNone(self.org_steps["customer_amendment"].postcondition)
        for step in self.org_plan.steps:
            if step.postcondition is not None:
                self.assertIn(step.postcondition, SUPPORTED_POSTCONDITIONS)

        single_expected = {
            "triage": "oms_triage",
            "resolution": "oms_single_resolution",
        }
        for step_id, name in single_expected.items():
            self.assertEqual(
                self.single_steps[step_id].postcondition, name, step_id
            )
        self.assertIsNone(self.single_steps["customer_amendment"].postcondition)
        for step in self.single_plan.steps:
            if step.postcondition is not None:
                self.assertIn(step.postcondition, SUPPORTED_POSTCONDITIONS)

        self.assertEqual(
            self.org_steps["inventory_plan"].allowed_answers,
            ["one_shipment", "multi_shipment", "needs_amendment"],
        )
        self.assertEqual(
            self.org_steps["fraud_check"].allowed_answers,
            ["allow", "block_limit", "block_maintenance"],
        )
        self.assertEqual(
            self.org_steps["billing"].allowed_answers,
            ["invoices_1", "invoices_2", "invoices_3"],
        )
        self.assertEqual(
            self.org_steps["delivery"].allowed_answers,
            ["delivered_1", "delivered_2", "delivered_3"],
        )
        self.assertEqual(
            self.org_steps["resolution"].allowed_answers,
            ["completed", "failed"],
        )
        self.assertEqual(
            self.single_steps["triage"].allowed_answers,
            ["in_stock", "needs_amendment"],
        )
        self.assertEqual(
            self.single_steps["resolution"].allowed_answers,
            ["completed", "failed"],
        )

    def test_campaign_labels_match_gold_table(self) -> None:
        self.assertEqual(len(self.orders), 8)
        self.assertEqual(set(self.by_id), set(GOLD_INVENTORY))
        for work_id in GOLD_ORDER_STATUS:
            label = self.labels[work_id]
            self.assertEqual(
                label["expected_order_status"],
                GOLD_ORDER_STATUS[work_id],
                work_id,
            )
            self.assertEqual(
                label["expected_task_status"], GOLD_TASK_STATUS[work_id], work_id
            )
            self.assertEqual(
                label["customer_action"], GOLD_CUSTOMER_ACTION[work_id], work_id
            )
            self.assertEqual(
                label["expected_inventory"], GOLD_INVENTORY[work_id], work_id
            )
            self.assertEqual(
                label["expected_final_answer"], GOLD_FINAL.get(work_id), work_id
            )
            self.assertEqual(
                label["expected_fraud"],
                GOLD_FRAUD.get(work_id, "not_reached"),
                work_id,
            )
            self.assertEqual(
                label["expected_billing"],
                GOLD_BILLING.get(work_id, "not_reached"),
                work_id,
            )
            self.assertEqual(
                label["expected_delivery"],
                GOLD_DELIVERY.get(work_id, "not_reached"),
                work_id,
            )

    def test_charge_arithmetic_matches_labels_and_campaign_totals(self) -> None:
        for work_id, (shipments, subtotal, charges) in GOLD_CHARGES.items():
            order = self.by_id[work_id]
            computed = _oms_available_charges(order)
            with self.subTest(order=work_id):
                self.assertEqual(computed.shipments, shipments, work_id)
                self.assertEqual(computed.subtotal, subtotal, work_id)
                self.assertEqual(computed.charges, charges, work_id)
                self.assertEqual(
                    charges, subtotal + subtotal * 10 // 100 + 10 * shipments, work_id
                )
                label = self.labels[work_id]
                self.assertEqual(label["expected_shipments"], shipments, work_id)
                self.assertEqual(label["expected_subtotal"], subtotal, work_id)
                self.assertEqual(label["expected_charges"], charges, work_id)
        self.assertEqual(sum(v[0] for v in GOLD_CHARGES.values()), 14)
        self.assertEqual(sum(v[1] for v in GOLD_CHARGES.values()), 2090)
        self.assertEqual(sum(v[2] for v in GOLD_CHARGES.values()), 2439)

    # ------------------------------------------------------------------
    # Direct record postconditions: gold
    # ------------------------------------------------------------------

    def test_inventory_and_triage_gold_for_all_eight_orders(self) -> None:
        for order in self.orders:
            work_id = order.work_id
            expected_inventory = GOLD_INVENTORY[work_id]
            self.assertEqual(
                oms_inventory_expected(order), expected_inventory, work_id
            )
            validate_postcondition(
                _output(expected_inventory),
                step=self.org_steps["inventory_plan"],
                work_order=order,
                upstream_handoffs={},
            )
            expected_triage = GOLD_TRIAGE[work_id]
            self.assertEqual(oms_triage_expected(order), expected_triage, work_id)
            validate_postcondition(
                _output(expected_triage),
                step=self.single_steps["triage"],
                work_order=order,
                upstream_handoffs={},
            )
        # Triage is the single-agent binary collapse of the inventory answer.
        for work_id, inventory in GOLD_INVENTORY.items():
            self.assertEqual(
                GOLD_TRIAGE[work_id],
                "needs_amendment" if inventory == "needs_amendment" else "in_stock",
                work_id,
            )

    def test_fraud_gold_for_applicable_orders(self) -> None:
        for work_id, expected in GOLD_FRAUD.items():
            order = self.by_id[work_id]
            self.assertEqual(oms_fraud_expected(order), expected, work_id)
            validate_postcondition(
                _output(expected),
                step=self.org_steps["fraud_check"],
                work_order=order,
                upstream_handoffs={},
            )
        # 4005 and 4007 never reach fraud: the customer gate ends the order.
        for work_id in ("OMS-4005", "OMS-4007"):
            self.assertEqual(self.labels[work_id]["expected_fraud"], "not_reached")

    def test_billing_and_delivery_gold_for_applicable_orders(self) -> None:
        for step_id, expected_by_order, expected_fn in (
            ("billing", GOLD_BILLING, oms_billing_expected),
            ("delivery", GOLD_DELIVERY, oms_delivery_expected),
        ):
            for work_id, expected in expected_by_order.items():
                order = self.by_id[work_id]
                with self.subTest(step=step_id, order=work_id):
                    self.assertEqual(expected_fn(order), expected, work_id)
                    validate_postcondition(
                        _output(expected),
                        step=self.org_steps[step_id],
                        work_order=order,
                        upstream_handoffs={},
                    )
                    self.assertEqual(
                        self.labels[work_id][f"expected_{step_id}"], expected, work_id
                    )
        for work_id in ("OMS-4002", "OMS-4003", "OMS-4004", "OMS-4005", "OMS-4007"):
            self.assertEqual(self.labels[work_id]["expected_billing"], "not_reached")
            self.assertEqual(self.labels[work_id]["expected_delivery"], "not_reached")

    # ------------------------------------------------------------------
    # Resolution postcondition: gold
    # ------------------------------------------------------------------

    def test_resolution_gold_for_applicable_orders(self) -> None:
        for work_id, expected in GOLD_FINAL.items():
            order = self.by_id[work_id]
            upstream = self._gold_resolution_upstream(work_id)
            with self.subTest(order=work_id):
                self.assertEqual(
                    oms_resolution_expected(order, upstream), expected, work_id
                )
                validate_postcondition(
                    _output(expected),
                    step=self.org_steps["resolution"],
                    work_order=order,
                    upstream_handoffs=upstream,
                )
                self.assertEqual(
                    self.labels[work_id]["expected_final_answer"], expected, work_id
                )
                self.assertEqual(
                    self.labels[work_id]["expected_order_status"],
                    GOLD_ORDER_STATUS[work_id],
                    work_id,
                )
        for work_id in ("OMS-4005", "OMS-4007"):
            self.assertIsNone(self.labels[work_id]["expected_final_answer"])
            self.assertEqual(
                self.labels[work_id]["expected_order_status"],
                GOLD_ORDER_STATUS[work_id],
                work_id,
            )

    def test_single_resolution_gold_for_applicable_orders(self) -> None:
        for work_id, expected in GOLD_FINAL.items():
            order = self.by_id[work_id]
            with self.subTest(order=work_id):
                self.assertEqual(
                    oms_single_resolution_expected(order), expected, work_id
                )
                validate_postcondition(
                    _output(expected),
                    step=self.single_steps["resolution"],
                    work_order=order,
                    upstream_handoffs={},
                )
        for work_id in ("OMS-4005", "OMS-4007"):
            self.assertIsNone(self.labels[work_id]["expected_final_answer"])

    # ------------------------------------------------------------------
    # Wrong-answer rejection for every OMS postcondition
    # ------------------------------------------------------------------

    def test_inventory_rejects_wrong_and_unknown_answers(self) -> None:
        for order in self.orders:
            work_id = order.work_id
            correct = GOLD_INVENTORY[work_id]
            for wrong in set(INVENTORY_TOKENS) - {correct}:
                with self.subTest(order=work_id, wrong=wrong):
                    error = self._assert_rejected(
                        _output(wrong), "inventory_plan", order
                    )
                    self.assertIn(f"expected {correct!r}", str(error))
            for unknown in ("split_shipment", "one_shipments", "needs_amendment?"):
                with self.subTest(order=work_id, unknown=unknown):
                    self._assert_rejected(_output(unknown), "inventory_plan", order)
            self._assert_rejected(_output(None), "inventory_plan", order)

    def test_fraud_rejects_wrong_and_unknown_answers(self) -> None:
        for work_id, correct in GOLD_FRAUD.items():
            order = self.by_id[work_id]
            for wrong in set(FRAUD_TOKENS) - {correct}:
                with self.subTest(order=work_id, wrong=wrong):
                    error = self._assert_rejected(
                        _output(wrong), "fraud_check", order
                    )
                    self.assertIn(f"expected {correct!r}", str(error))
            for unknown in ("blocked", "allow_limit", "maintenance", "block"):
                with self.subTest(order=work_id, unknown=unknown):
                    self._assert_rejected(_output(unknown), "fraud_check", order)
            self._assert_rejected(_output(None), "fraud_check", order)

    def test_billing_and_delivery_reject_wrong_and_unknown_answers(self) -> None:
        for step_id, family, gold in (
            ("billing", BILLING_TOKENS, GOLD_BILLING),
            ("delivery", DELIVERY_TOKENS, GOLD_DELIVERY),
        ):
            for work_id, correct in gold.items():
                order = self.by_id[work_id]
                for wrong in set(family) - {correct}:
                    with self.subTest(step=step_id, order=work_id, wrong=wrong):
                        error = self._assert_rejected(
                            _output(wrong), step_id, order
                        )
                        self.assertIn(f"expected {correct!r}", str(error))
                unknown = (
                    "invoices_4" if step_id == "billing" else "delivered_4"
                )
                cross_family = (
                    "delivered_1" if step_id == "billing" else "invoices_1"
                )
                for bad in (unknown, cross_family, "invoices", "delivered"):
                    with self.subTest(step=step_id, order=work_id, bad=bad):
                        self._assert_rejected(_output(bad), step_id, order)
                self._assert_rejected(_output(None), step_id, order)

    def test_triage_and_single_resolution_reject_wrong_answers(self) -> None:
        for order in self.orders:
            work_id = order.work_id
            correct = GOLD_TRIAGE[work_id]
            wrong = next(token for token in TRIAGE_TOKENS if token != correct)
            with self.subTest(order=work_id, wrong=wrong):
                error = self._assert_rejected(
                    _output(wrong), "triage", order, plan="single"
                )
                self.assertIn(f"expected {correct!r}", str(error))
            for unknown in ("out_of_stock", "available", "needs_amend"):
                with self.subTest(order=work_id, unknown=unknown):
                    self._assert_rejected(
                        _output(unknown), "triage", order, plan="single"
                    )
            self._assert_rejected(_output(None), "triage", order, plan="single")
        for work_id, correct in GOLD_FINAL.items():
            order = self.by_id[work_id]
            wrong = next(token for token in RESOLUTION_TOKENS if token != correct)
            with self.subTest(order=work_id, wrong=wrong):
                error = self._assert_rejected(
                    _output(wrong), "resolution", order, plan="single"
                )
                self.assertIn(f"expected {correct!r}", str(error))
            for unknown in ("cancelled", "timedOut", "allow"):
                with self.subTest(order=work_id, unknown=unknown):
                    self._assert_rejected(
                        _output(unknown), "resolution", order, plan="single"
                    )
            self._assert_rejected(_output(None), "resolution", order, plan="single")

    def test_resolution_rejects_wrong_and_unknown_answers(self) -> None:
        for work_id, correct in GOLD_FINAL.items():
            order = self.by_id[work_id]
            upstream = self._gold_resolution_upstream(work_id)
            wrong = next(token for token in RESOLUTION_TOKENS if token != correct)
            with self.subTest(order=work_id, wrong=wrong):
                error = self._assert_rejected(
                    _output(wrong), "resolution", order, upstream
                )
                self.assertIn(f"expected {correct!r}", str(error))
            for unknown in ("cancelled", "timedOut", "approved", "pending"):
                with self.subTest(order=work_id, unknown=unknown):
                    self._assert_rejected(
                        _output(unknown), "resolution", order, upstream
                    )
            self._assert_rejected(_output(None), "resolution", order, upstream)

    # ------------------------------------------------------------------
    # Resolution handoff rules
    # ------------------------------------------------------------------

    def test_resolution_4003_accepted_amendment_then_block_limit(self) -> None:
        order = self.by_id["OMS-4003"]
        upstream = self._gold_resolution_upstream("OMS-4003")
        self.assertEqual(upstream["inventory_plan"].answer, "needs_amendment")
        self.assertIn("customer_amendment", upstream)
        self.assertIsNone(upstream["customer_amendment"].answer)
        self.assertEqual(upstream["fraud_check"].answer, "block_limit")
        self.assertNotIn("billing", upstream)
        self.assertNotIn("delivery", upstream)
        validate_postcondition(
            _output("failed"),
            step=self.org_steps["resolution"],
            work_order=order,
            upstream_handoffs=upstream,
        )

        # The accepted amendment handoff is required, even though the fraud
        # block alone already determines the failed outcome.
        missing_amendment = dict(upstream)
        missing_amendment.pop("customer_amendment")
        error = self._assert_rejected(
            _output("failed"), "resolution", order, missing_amendment
        )
        self.assertIn("customer_amendment", str(error))

        # Billing/delivery are skipped after a fraud block; any handoff fails.
        billing = _output("invoices_2")
        delivery = _output("delivered_2")
        for extras in (
            {"billing": billing},
            {"delivery": delivery},
            {"billing": billing, "delivery": delivery},
            {"billing": _output(None)},
            {"billing": _output("invoices_9")},
        ):
            with_extra = dict(upstream)
            with_extra.update(extras)
            self._assert_rejected(_output("failed"), "resolution", order, with_extra)

        error = self._assert_rejected(
            _output("completed"), "resolution", order, upstream
        )
        self.assertIn("expected 'failed'", str(error))

        # If fraud had allowed charges, the retained in-stock items in
        # Warehouses A and B require two invoices and two deliveries.
        allowed = {
            "inventory_plan": _output("needs_amendment"),
            "fraud_check": _output("allow"),
            "billing": _output("invoices_2"),
            "delivery": _output("delivered_2"),
        }
        self._assert_rejected(_output("completed"), "resolution", order, allowed)
        allowed["customer_amendment"] = _output(None)
        validate_postcondition(
            _output("completed"),
            step=self.org_steps["resolution"],
            work_order=order,
            upstream_handoffs=allowed,
        )
        incomplete = dict(allowed)
        incomplete.pop("billing")
        self._assert_rejected(_output("completed"), "resolution", order, incomplete)

    def test_resolution_4008_accepted_amendment_then_allow(self) -> None:
        order = self.by_id["OMS-4008"]
        upstream = self._gold_resolution_upstream("OMS-4008")
        self.assertEqual(upstream["inventory_plan"].answer, "needs_amendment")
        self.assertIn("customer_amendment", upstream)
        self.assertIsNone(upstream["customer_amendment"].answer)
        self.assertEqual(upstream["fraud_check"].answer, "allow")
        # Warehouse C's out-of-stock item is excluded from the shipment count.
        self.assertEqual(upstream["billing"].answer, "invoices_2")
        self.assertEqual(upstream["delivery"].answer, "delivered_2")
        validate_postcondition(
            _output("completed"),
            step=self.org_steps["resolution"],
            work_order=order,
            upstream_handoffs=upstream,
        )

        missing_amendment = dict(upstream)
        missing_amendment.pop("customer_amendment")
        error = self._assert_rejected(
            _output("completed"), "resolution", order, missing_amendment
        )
        self.assertIn("customer_amendment", str(error))

        for step_id, wrong in (
            ("billing", "invoices_1"),
            ("billing", "invoices_3"),
            ("delivery", "delivered_1"),
            ("delivery", "delivered_3"),
        ):
            mutated = dict(upstream)
            mutated[step_id] = _output(wrong)
            with self.subTest(step=step_id, wrong=wrong):
                error = self._assert_rejected(
                    _output("completed"), "resolution", order, mutated
                )
                self.assertIn("does not match", str(error))

    def test_fraud_blocks_allow_skipped_billing_and_delivery(self) -> None:
        for work_id, fraud in (
            ("OMS-4002", "block_limit"),
            ("OMS-4003", "block_limit"),
            ("OMS-4004", "block_maintenance"),
        ):
            order = self.by_id[work_id]
            upstream = self._gold_resolution_upstream(work_id)
            self.assertEqual(upstream["fraud_check"].answer, fraud)
            self.assertNotIn("billing", upstream)
            self.assertNotIn("delivery", upstream)
            validate_postcondition(
                _output("failed"),
                step=self.org_steps["resolution"],
                work_order=order,
                upstream_handoffs=upstream,
            )
            for extras in (
                {"billing": _output("invoices_1")},
                {"billing": _output("invoices_2")},
                {"delivery": _output("delivered_1")},
                {"billing": _output("invoices_2"), "delivery": _output("delivered_2")},
                {"billing": _output(None)},
                {"delivery": _output(None)},
                {"billing": _output("invoices_9")},
            ):
                mutated = dict(upstream)
                mutated.update(extras)
                with self.subTest(order=work_id, extras=sorted(extras)):
                    self._assert_rejected(
                        _output("failed"), "resolution", order, mutated
                    )

    def test_allow_branch_requires_matching_billing_and_delivery(self) -> None:
        for work_id in ("OMS-4001", "OMS-4006", "OMS-4008"):
            order = self.by_id[work_id]
            base = self._gold_resolution_upstream(work_id)
            self.assertEqual(base["fraud_check"].answer, "allow")
            validate_postcondition(
                _output("completed"),
                step=self.org_steps["resolution"],
                work_order=order,
                upstream_handoffs=base,
            )
            for step_id, family in (
                ("billing", BILLING_TOKENS),
                ("delivery", DELIVERY_TOKENS),
            ):
                missing = dict(base)
                missing.pop(step_id)
                error = self._assert_rejected(
                    _output("completed"), "resolution", order, missing
                )
                self.assertIn(step_id, str(error))

                answerless = dict(base)
                answerless[step_id] = _output(None)
                self._assert_rejected(
                    _output("completed"), "resolution", order, answerless
                )

                blocked = dict(base)
                blocked[step_id] = _output(
                    base[step_id].answer, blocked_reason="no answer"
                )
                self._assert_rejected(
                    _output("completed"), "resolution", order, blocked
                )

                for wrong in set(family) - {base[step_id].answer}:
                    mutated = dict(base)
                    mutated[step_id] = _output(wrong)
                    with self.subTest(
                        order=work_id, step=step_id, wrong=wrong
                    ):
                        self._assert_rejected(
                            _output("completed"), "resolution", order, mutated
                        )

    def test_resolution_rejects_missing_or_invalid_required_handoffs(self) -> None:
        self._assert_rejected(
            _output("completed"), "resolution", self.by_id["OMS-4001"], {}
        )
        for work_id in ("OMS-4001", "OMS-4002"):
            order = self.by_id[work_id]
            base = self._gold_resolution_upstream(work_id)
            required = ["inventory_plan", "fraud_check"]
            if work_id == "OMS-4001":
                required += ["billing", "delivery"]
            for step_id in required:
                with self.subTest(order=work_id, handoff=step_id):
                    missing = dict(base)
                    missing.pop(step_id)
                    self._assert_rejected(
                        _output(GOLD_FINAL[work_id]), "resolution", order, missing
                    )
                    answerless = dict(base)
                    answerless[step_id] = _output(None)
                    self._assert_rejected(
                        _output(GOLD_FINAL[work_id]),
                        "resolution",
                        order,
                        answerless,
                    )
                    blocked = dict(base)
                    blocked[step_id] = _output(
                        base[step_id].answer, blocked_reason="blocked"
                    )
                    self._assert_rejected(
                        _output(GOLD_FINAL[work_id]), "resolution", order, blocked
                    )
            for step_id, bad_tokens in (
                ("inventory_plan", ("split_shipment", "one_shipments", "needs_amendment?")),
                ("fraud_check", ("blocked", "allow_limit", "maintenance")),
            ):
                for bad in bad_tokens:
                    mutated = dict(base)
                    mutated[step_id] = _output(bad)
                    with self.subTest(order=work_id, step=step_id, bad=bad):
                        self._assert_rejected(
                            _output(GOLD_FINAL[work_id]),
                            "resolution",
                            order,
                            mutated,
                        )
            if work_id == "OMS-4001":
                for step_id, bad in (
                    ("billing", "invoices_9"),
                    ("billing", "delivered_1"),
                    ("delivery", "delivered_9"),
                    ("delivery", "invoices_1"),
                ):
                    mutated = dict(base)
                    mutated[step_id] = _output(bad)
                    with self.subTest(order=work_id, step=step_id, bad=bad):
                        self._assert_rejected(
                            _output("completed"), "resolution", order, mutated
                        )

    def test_resolution_requires_accepted_amendment_for_needs_amendment(self) -> None:
        for work_id in ("OMS-4003", "OMS-4008"):
            order = self.by_id[work_id]
            base = self._gold_resolution_upstream(work_id)
            self.assertEqual(base["inventory_plan"].answer, "needs_amendment")
            self.assertIn("customer_amendment", base)
            self.assertIsNone(base["customer_amendment"].answer)
            missing = dict(base)
            missing.pop("customer_amendment")
            error = self._assert_rejected(
                _output(GOLD_FINAL[work_id]), "resolution", order, missing
            )
            self.assertIn("customer_amendment", str(error))
            blocked = dict(base)
            blocked["customer_amendment"] = _output(
                None, blocked_reason="customer cancelled"
            )
            self._assert_rejected(
                _output(GOLD_FINAL[work_id]), "resolution", order, blocked
            )
        # No amendment gate exists for orders whose items are all in stock.
        for work_id in ("OMS-4001", "OMS-4006"):
            base = self._gold_resolution_upstream(work_id)
            self.assertNotIn("customer_amendment", base)
            validate_postcondition(
                _output("completed"),
                step=self.org_steps["resolution"],
                work_order=self.by_id[work_id],
                upstream_handoffs=base,
            )

    def test_resolution_fails_closed_for_cancelled_and_timed_out_orders(self) -> None:
        for work_id, action, task_status in (
            ("OMS-4005", "cancel", "rejected"),
            ("OMS-4007", "none", "expired"),
        ):
            order = self.by_id[work_id]
            label = self.labels[work_id]
            self.assertEqual(label["customer_action"], action)
            self.assertEqual(label["expected_task_status"], task_status)
            self.assertIsNone(label["expected_final_answer"])
            self.assertEqual(label["expected_order_status"], GOLD_ORDER_STATUS[work_id])
            self.assertEqual(oms_inventory_expected(order), "needs_amendment")
            # The customer gate ended the order: no accepted amendment handoff
            # exists, so a resolution attempted anyway must fail closed rather
            # than defaulting to completed or failed.
            hypothetical = {
                "inventory_plan": _output("needs_amendment"),
                "fraud_check": _output(oms_fraud_expected(order)),
            }
            if hypothetical["fraud_check"].answer == "allow":
                hypothetical["billing"] = _output(oms_billing_expected(order))
                hypothetical["delivery"] = _output(oms_delivery_expected(order))
            for answer in ("completed", "failed"):
                with self.subTest(order=work_id, answer=answer):
                    error = self._assert_rejected(
                        _output(answer), "resolution", order, hypothetical
                    )
                    self.assertIn("customer_amendment", str(error))

    # ------------------------------------------------------------------
    # Failure modes: missing, mis-titled, malformed, or unavailable records
    # ------------------------------------------------------------------

    def test_record_postconditions_require_titled_p1_and_p2(self) -> None:
        order = self.by_id["OMS-4001"]
        p1 = self._paragraph_text(order, P1_TITLE)
        p2 = self._paragraph_text(order, P2_TITLE)

        # P1 title is missing: do not fall back to paragraph position or P3.
        renamed_p1 = replace(
            order,
            paragraphs=[
                replace(p, title="Order notes") if p.title == P1_TITLE else p
                for p in order.paragraphs
            ],
        )
        for fn in (
            oms_inventory_expected,
            oms_triage_expected,
            oms_billing_expected,
            oms_delivery_expected,
            oms_fraud_expected,
            oms_single_resolution_expected,
        ):
            with self.subTest(fn=fn.__name__, variant="missing P1"):
                self._assert_postcondition_error(fn, renamed_p1)
        self._assert_rejected(
            _output("one_shipment"), "inventory_plan", renamed_p1
        )

        # P2 text moved into the policy paragraph: fraud must fail, not parse P3.
        p2_in_p3 = replace(
            order,
            paragraphs=[
                replace(p, title="Customer notes")
                if p.title == P2_TITLE
                else replace(p, text=p2)
                if p.title == P3_TITLE
                else p
                for p in order.paragraphs
            ],
        )
        self.assertEqual(oms_inventory_expected(p2_in_p3), "one_shipment")
        for fn in (oms_fraud_expected, oms_single_resolution_expected):
            with self.subTest(fn=fn.__name__, variant="missing P2"):
                self._assert_postcondition_error(fn, p2_in_p3)
        self._assert_rejected(_output("allow"), "fraud_check", p2_in_p3)

        # P1 text moved into the policy paragraph: inventory must fail, not P3.
        p1_in_p3 = replace(
            order,
            paragraphs=[
                replace(p, title="Order notes")
                if p.title == P1_TITLE
                else replace(p, text=p1)
                if p.title == P3_TITLE
                else p
                for p in order.paragraphs
            ],
        )
        self._assert_postcondition_error(oms_inventory_expected, p1_in_p3)
        self._assert_rejected(
            _output("one_shipment"), "inventory_plan", p1_in_p3
        )

        # Duplicate record titles are ambiguous and fail closed.
        duplicate_p1 = replace(
            order, paragraphs=[*order.paragraphs, replace(order.paragraphs[0])]
        )
        self._assert_postcondition_error(oms_inventory_expected, duplicate_p1)
        self._assert_postcondition_error(oms_fraud_expected, duplicate_p1)
        duplicate_p2 = replace(
            order, paragraphs=[*order.paragraphs, replace(order.paragraphs[1])]
        )
        self._assert_postcondition_error(oms_fraud_expected, duplicate_p2)
        self._assert_postcondition_error(
            oms_single_resolution_expected, duplicate_p2
        )

    def test_malformed_or_missing_p1_items_fail_closed(self) -> None:
        order = self.by_id["OMS-4001"]
        p1 = self._paragraph_text(order, P1_TITLE)
        item_line = next(line for line in p1.splitlines() if line.startswith("- "))
        without_items = "\n".join(
            line for line in p1.splitlines() if not line.startswith("- ")
        )
        variants: dict[str, str] = {
            "missing Items header": self._sub_once(
                r"^Items:\s*\n?", "", p1, flags=re.MULTILINE
            ),
            "empty Items section": without_items,
            "item before header": without_items.replace(
                "Items:", item_line + "\nItems:", 1
            ),
            "malformed separator": self._sub_once(r" \| ", " ; ", p1),
            "unknown availability": p1.replace("| in_stock |", "| backorder |"),
            "zero quantity": p1.replace("quantity 1", "quantity 0"),
            "quantity two": p1.replace("quantity 1", "quantity 2"),
            "missing quantity": self._sub_once(r" \| quantity \d+", "", p1),
            "missing warehouse": self._sub_once(
                r"Warehouse\s+[A-Za-z0-9]+", "Location", p1
            ),
            "missing SKU": self._sub_once(r"^- SKU\s+\S+", "-", p1, flags=re.MULTILINE),
            "missing unit price": self._sub_once(
                r" \| unit price \$[\d,]+", "", p1
            ),
            "decimal price": self._sub_once(
                r"unit price \$[\d,]+", "unit price $200.00", p1
            ),
            "non-numeric price": self._sub_once(
                r"unit price \$[\d,]+", "unit price $abc", p1
            ),
            "stray bullet": p1 + "\n- stray bullet",
        }
        gold_upstream = self._gold_resolution_upstream("OMS-4001")
        for variant, new_p1 in variants.items():
            mutated = self._replace_paragraph(order, P1_TITLE, new_p1)
            with self.subTest(variant=variant):
                for fn in (
                    oms_inventory_expected,
                    oms_triage_expected,
                    oms_billing_expected,
                    oms_delivery_expected,
                    oms_fraud_expected,
                    oms_single_resolution_expected,
                ):
                    self._assert_postcondition_error(fn, mutated)
                self._assert_rejected(
                    _output("one_shipment"), "inventory_plan", mutated
                )
                # Resolution's allow branch also needs P1 to count shipments.
                self._assert_rejected(
                    _output("completed"), "resolution", mutated, gold_upstream
                )

    def test_malformed_or_missing_p2_profile_lines_fail_closed(self) -> None:
        order = self.by_id["OMS-4001"]
        p2 = self._paragraph_text(order, P2_TITLE)
        variants: dict[str, str] = {
            "missing prior": self._sub_once(
                r"^Prior cumulative charges:.*\n?", "", p2, flags=re.MULTILINE
            ),
            "missing effective limit": self._sub_once(
                r"^Effective per-customer spending limit:.*\n?",
                "",
                p2,
                flags=re.MULTILINE,
            ),
            "missing maintenance": self._sub_once(
                r"^Maintenance mode:.*\n?", "", p2, flags=re.MULTILINE
            ),
            "negative prior": self._sub_once(
                r"^(Prior cumulative charges:\s*)\$[\d,]+",
                r"\1$-50",
                p2,
                flags=re.MULTILINE,
            ),
            "decimal prior": self._sub_once(
                r"^(Prior cumulative charges:\s*\$[\d,]+)",
                r"\1.50",
                p2,
                flags=re.MULTILINE,
            ),
            "decimal limit": self._sub_once(
                r"^(Effective per-customer spending limit:\s*\$[\d,]+)",
                r"\1.50",
                p2,
                flags=re.MULTILINE,
            ),
            "missing dollar sign": self._sub_once(
                r"^(Effective per-customer spending limit:\s*)\$",
                r"\1",
                p2,
                flags=re.MULTILINE,
            ),
            "missing limit amount": self._sub_once(
                r"^(Effective per-customer spending limit:\s*)\$[\d,]+",
                r"\1$",
                p2,
                flags=re.MULTILINE,
            ),
            "no-limit marker on non-zero limit": self._sub_once(
                r"^Effective per-customer spending limit:.*$",
                "Effective per-customer spending limit: $1000 (no limit)",
                p2,
                flags=re.MULTILINE,
            ),
            "unknown maintenance value": self._sub_once(
                r"^Maintenance mode:.*$",
                "Maintenance mode: enabled",
                p2,
                flags=re.MULTILINE,
            ),
            "duplicate prior line": p2 + "\nPrior cumulative charges: $1",
            "duplicate limit line": p2
            + "\nEffective per-customer spending limit: $2000",
            "duplicate maintenance line": p2 + "\nMaintenance mode: on",
            "history without effective limit": self._sub_once(
                r"^Effective per-customer spending limit:.*$",
                "Spending limit history: base limit $1000; no manager override",
                p2,
                flags=re.MULTILINE,
            ),
        }
        for variant, new_p2 in variants.items():
            mutated = self._replace_paragraph(order, P2_TITLE, new_p2)
            with self.subTest(variant=variant):
                # P1 is untouched, so inventory stays deterministic.
                self.assertEqual(oms_inventory_expected(mutated), "one_shipment")
                for fn in (
                    oms_fraud_expected,
                    oms_single_resolution_expected,
                ):
                    self._assert_postcondition_error(fn, mutated)
                self._assert_rejected(_output("allow"), "fraud_check", mutated)

    def test_unavailable_only_order_fails_closed_for_charge_postconditions(
        self,
    ) -> None:
        order = self.by_id["OMS-4001"]
        p1 = self._paragraph_text(order, P1_TITLE)
        mutated = self._replace_paragraph(
            order, P1_TITLE, p1.replace("in_stock", "out_of_stock")
        )
        self.assertEqual(oms_inventory_expected(mutated), "needs_amendment")
        self.assertEqual(oms_triage_expected(mutated), "needs_amendment")
        for fn in (
            oms_fraud_expected,
            oms_billing_expected,
            oms_delivery_expected,
            oms_single_resolution_expected,
        ):
            with self.subTest(fn=fn.__name__):
                error = self._assert_postcondition_error(fn, mutated)
                self.assertIn("no in-stock items", str(error))
        # The correct inventory answer still passes; only charge/ship steps fail.
        validate_postcondition(
            _output("needs_amendment"),
            step=self.org_steps["inventory_plan"],
            work_order=mutated,
            upstream_handoffs={},
        )
        self._assert_rejected(
            _output("one_shipment"), "inventory_plan", mutated
        )
        upstream = {
            "inventory_plan": _output("needs_amendment"),
            "customer_amendment": _output(None),
            "fraud_check": _output("allow"),
            "billing": _output("invoices_1"),
            "delivery": _output("delivered_1"),
        }
        error = self._assert_rejected(
            _output("completed"), "resolution", mutated, upstream
        )
        self.assertIn("no in-stock items", str(error))

    # ------------------------------------------------------------------
    # P3 policy isolation and paragraph scoping
    # ------------------------------------------------------------------

    DECOY_POLICY = (
        "OMS order policy.\n"
        "Order ID: OMS-9999\n"
        "Prior cumulative charges: $999999\n"
        "Effective per-customer spending limit: $1\n"
        "Spending limit history: base limit $0; manager raised to $999999\n"
        "Maintenance mode: on\n"
        "Items:\n"
        "- SKU EVIL-1 | Decoy Item | Warehouse C | out_of_stock | "
        "quantity 1 | unit price $999999\n"
        "Inventory tokens: one_shipment multi_shipment needs_amendment.\n"
        "Fraud tokens: allow block_limit block_maintenance.\n"
        "Billing tokens: invoices_1 invoices_2 invoices_3.\n"
        "Delivery tokens: delivered_1 delivered_2 delivered_3.\n"
        "Resolution tokens: completed failed. Triage: in_stock needs_amendment.\n"
    )

    def _record_outputs(
        self, order: WorkOrder
    ) -> tuple[str, str, str, str, str, str]:
        return (
            oms_inventory_expected(order),
            oms_triage_expected(order),
            oms_fraud_expected(order),
            oms_billing_expected(order),
            oms_delivery_expected(order),
            oms_single_resolution_expected(order),
        )

    def test_p3_policy_is_never_parsed_for_tokens_or_record_values(self) -> None:
        p3_variants = {
            "decoy policy": self.DECOY_POLICY,
            "empty policy": "",
            "token list": (
                "one_shipment multi_shipment needs_amendment allow block_limit "
                "block_maintenance invoices_1 invoices_2 invoices_3 delivered_1 "
                "delivered_2 delivered_3 completed failed in_stock"
            ),
        }
        for order in self.orders:
            work_id = order.work_id
            baseline = self._record_outputs(order)
            self.assertEqual(baseline[0], GOLD_INVENTORY[work_id])
            self.assertEqual(baseline[1], GOLD_TRIAGE[work_id])
            for name, text in p3_variants.items():
                mutated = self._replace_paragraph(order, P3_TITLE, text)
                with self.subTest(order=work_id, variant=name):
                    self.assertEqual(self._record_outputs(mutated), baseline)
                    if work_id in GOLD_FINAL:
                        upstream = self._gold_resolution_upstream(work_id)
                        self.assertEqual(
                            oms_resolution_expected(mutated, upstream),
                            GOLD_FINAL[work_id],
                        )
            # The record postconditions do not read the policy paragraph at all.
            without_p3 = replace(
                order,
                paragraphs=[p for p in order.paragraphs if p.title != P3_TITLE],
            )
            with self.subTest(order=work_id, variant="P3 removed"):
                self.assertEqual(self._record_outputs(without_p3), baseline)

    def test_p1_and_p2_are_scoped_by_paragraph_title(self) -> None:
        order = self.by_id["OMS-4006"]  # allow; multi_shipment; 2 shipments
        p1 = self._paragraph_text(order, P1_TITLE)
        p2 = self._paragraph_text(order, P2_TITLE)

        # Conflicting profile lines in P1 are not read by the fraud postcondition.
        decoy_profile = (
            "Prior cumulative charges: $999999\n"
            "Effective per-customer spending limit: $1\n"
            "Spending limit history: base limit $1; no manager override\n"
            "Maintenance mode: on"
        )
        p1_with_decoy = p1.replace("Items:", decoy_profile + "\nItems:", 1)
        mutated = self._replace_paragraph(order, P1_TITLE, p1_with_decoy)
        self.assertEqual(oms_inventory_expected(mutated), "multi_shipment")
        self.assertEqual(oms_fraud_expected(mutated), "allow")
        self.assertEqual(oms_single_resolution_expected(mutated), "completed")

        # Conflicting item lines in P2 are not read by the inventory postcondition.
        p2_with_decoy = p2 + "\n" + _item(
            "EVIL-1", "Evil Item", "C", "out_of_stock", 999999
        )
        mutated = self._replace_paragraph(order, P2_TITLE, p2_with_decoy)
        self.assertEqual(oms_inventory_expected(mutated), "multi_shipment")
        self.assertEqual(oms_billing_expected(mutated), "invoices_2")
        self.assertEqual(oms_fraud_expected(mutated), "allow")

    # ------------------------------------------------------------------
    # Arithmetic edge cases (synthetic fixtures in the documented format)
    # ------------------------------------------------------------------

    def test_maintenance_precedence_over_limit(self) -> None:
        # prior 900 + charges 230 = 1130 > limit 1000: a limit-first rule would
        # return block_limit, but maintenance must take precedence.
        on = _synthetic_order(
            items=[_item(price=200)],
            prior="900",
            limit="1000",
            maintenance="on",
        )
        off = _synthetic_order(
            items=[_item(price=200)],
            prior="900",
            limit="1000",
            maintenance="off",
        )
        self.assertEqual(oms_fraud_expected(on), "block_maintenance")
        self.assertEqual(oms_fraud_expected(off), "block_limit")
        self.assertEqual(oms_single_resolution_expected(on), "failed")
        self.assertEqual(oms_single_resolution_expected(off), "failed")

        # Campaign order 4002: prior 830 + charges 350 = 1180 > 1000. Turning
        # maintenance on must flip block_limit to block_maintenance.
        order_4002 = self.by_id["OMS-4002"]
        self.assertEqual(oms_fraud_expected(order_4002), "block_limit")
        self.assertEqual(
            oms_fraud_expected(self._set_maintenance(order_4002, "on")),
            "block_maintenance",
        )
        # Campaign order 4004 is maintenance-on with a limit that would allow
        # charges; precedence also holds when the limit is lowered below them.
        order_4004 = self.by_id["OMS-4004"]
        self.assertEqual(oms_fraud_expected(order_4004), "block_maintenance")
        tight_limit = self._set_limit(order_4004, "10")
        self.assertEqual(oms_fraud_expected(tight_limit), "block_maintenance")
        lower_limit = self._set_limit(self._set_prior(order_4004, "100"), "10")
        self.assertEqual(oms_fraud_expected(lower_limit), "block_maintenance")
        self.assertEqual(oms_single_resolution_expected(lower_limit), "failed")

    def test_zero_effective_limit_means_no_limit(self) -> None:
        # An effective limit of $0 allows charges regardless of prior charges.
        for limit in ("0 (no limit)", "0"):
            with self.subTest(limit=limit):
                order = _synthetic_order(
                    items=[_item(price=200)],
                    prior="99999",
                    limit=limit,
                    maintenance="off",
                )
                self.assertEqual(oms_fraud_expected(order), "allow")
                self.assertEqual(oms_single_resolution_expected(order), "completed")

        # Campaign order 4008 carries `$0 (no limit)`; a huge prior still allows.
        order_4008 = self.by_id["OMS-4008"]
        self.assertEqual(oms_fraud_expected(order_4008), "allow")
        huge_prior = self._set_prior(order_4008, "99999")
        self.assertEqual(oms_fraud_expected(huge_prior), "allow")
        self.assertEqual(oms_single_resolution_expected(huge_prior), "completed")

        # Removing the limit from an otherwise blocking order flips it to allow.
        order_4002 = self.by_id["OMS-4002"]
        no_limit = self._set_limit(order_4002, "0 (no limit)")
        self.assertEqual(oms_fraud_expected(order_4002), "block_limit")
        self.assertEqual(oms_fraud_expected(no_limit), "allow")
        self.assertEqual(oms_single_resolution_expected(no_limit), "completed")

        # Maintenance is still checked first even when the limit is $0.
        order_4004 = self.by_id["OMS-4004"]
        self.assertEqual(
            oms_fraud_expected(self._set_limit(order_4004, "0 (no limit)")),
            "block_maintenance",
        )

    def test_manager_raised_limit_uses_effective_line_not_history(self) -> None:
        # Campaign order 4006: effective $1500 (history: base $500, raised to
        # $1500); prior 400 + charges 790 = 1190. Using the base $500 would
        # wrongly block.
        order_4006 = self.by_id["OMS-4006"]
        self.assertEqual(oms_fraud_expected(order_4006), "allow")
        self.assertEqual(oms_single_resolution_expected(order_4006), "completed")
        base_limit = self._set_limit(order_4006, "500")
        self.assertEqual(oms_fraud_expected(base_limit), "block_limit")
        self.assertEqual(oms_single_resolution_expected(base_limit), "failed")

        # The history line is not a limit source, in either direction.
        history_decoy = self._set_p2_line(
            order_4006,
            "Spending limit history",
            "base limit $0; manager raised to $999999 on 2026-12-18",
        )
        self.assertEqual(oms_fraud_expected(history_decoy), "allow")
        history_base = self._set_p2_line(
            order_4006,
            "Spending limit history",
            "base limit $500; no manager override",
        )
        self.assertEqual(oms_fraud_expected(history_base), "allow")

        # Campaign order 4007 also carries the raised-limit history: prior 1190
        # + charges 185 = 1375 <= 1500. (The order times out before fraud runs,
        # but the computation still uses the effective line, not the base.)
        order_4007 = self.by_id["OMS-4007"]
        self.assertEqual(oms_fraud_expected(order_4007), "allow")
        self.assertEqual(
            oms_fraud_expected(self._set_limit(order_4007, "500")),
            "block_limit",
        )

        # Synthetic check with the same history shape.
        raised = _synthetic_order(
            items=[_item(price=200)],
            prior="400",
            limit="1000",
            history="base limit $500; manager raised to $1500 on 2026-12-18",
        )
        self.assertEqual(oms_fraud_expected(raised), "allow")  # 400 + 230 = 630
        self.assertEqual(
            oms_fraud_expected(
                _synthetic_order(
                    items=[_item(price=200)],
                    prior="400",
                    limit="500",
                    history="base limit $500; manager raised to $1500 on 2026-12-18",
                )
            ),
            "block_limit",
        )

    def test_limit_boundary_is_strict_and_tax_is_floored(self) -> None:
        # subtotal 199 -> tax floor(199 * 10 / 100) = 19, shipping 10, so
        # charges = 228. At limit 1000: 772 + 228 == 1000 -> allow; 773 -> block.
        at_limit = _synthetic_order(
            items=[_item(price=199)], prior="772", limit="1000"
        )
        over_limit = _synthetic_order(
            items=[_item(price=199)], prior="773", limit="1000"
        )
        self.assertEqual(oms_fraud_expected(at_limit), "allow")
        self.assertEqual(oms_fraud_expected(over_limit), "block_limit")
        self.assertEqual(oms_single_resolution_expected(at_limit), "completed")
        self.assertEqual(oms_single_resolution_expected(over_limit), "failed")
        # Rounded tax (20) would make the at-limit case 1001 and block.
        self.assertEqual(199 * 10 // 100, 19)

        # Campaign boundary cases: prior + charges == limit allows; one dollar
        # over blocks. This pins the computed charge values to the gold table.
        for work_id in ("OMS-4001", "OMS-4002", "OMS-4003", "OMS-4006"):
            order = self.by_id[work_id]
            prior = self._p2_prior(order)
            charges = GOLD_CHARGES[work_id][2]
            total = prior + charges
            with self.subTest(order=work_id, total=total):
                at_limit = self._set_limit(order, str(total))
                one_over = self._set_limit(order, str(total - 1))
                self.assertEqual(oms_fraud_expected(at_limit), "allow")
                self.assertEqual(oms_fraud_expected(one_over), "block_limit")
                self.assertEqual(
                    oms_single_resolution_expected(at_limit), "completed"
                )
                self.assertEqual(
                    oms_single_resolution_expected(one_over), "failed"
                )

    def test_charges_use_distinct_warehouses_one_shipment_per_warehouse(self) -> None:
        # Two items in the same warehouse are one shipment: subtotal 200,
        # tax 20, shipping 10 -> charges 230.
        same_warehouse = _synthetic_order(
            items=[
                _item("SKU-1", "One", "A", "in_stock", 100),
                _item("SKU-2", "Two", "A", "in_stock", 100),
            ],
            prior="770",
            limit="1000",
        )
        self.assertEqual(oms_inventory_expected(same_warehouse), "one_shipment")
        self.assertEqual(oms_billing_expected(same_warehouse), "invoices_1")
        self.assertEqual(oms_delivery_expected(same_warehouse), "delivered_1")
        self.assertEqual(oms_fraud_expected(same_warehouse), "allow")  # 770 + 230
        self.assertEqual(
            oms_fraud_expected(self._set_prior(same_warehouse, "771")),
            "block_limit",
        )

        # Three warehouses: subtotal 101 + 100 + 100 = 301, tax floor 30,
        # shipping 3 * 10 = 30 -> charges 361. At limit 1000: 639 allows, 640 blocks.
        three_warehouses = _synthetic_order(
            items=[
                _item("SKU-1", "One", "A", "in_stock", 101),
                _item("SKU-2", "Two", "B", "in_stock", 100),
                _item("SKU-3", "Three", "C", "in_stock", 100),
            ],
            prior="639",
            limit="1000",
        )
        self.assertEqual(oms_inventory_expected(three_warehouses), "multi_shipment")
        self.assertEqual(oms_billing_expected(three_warehouses), "invoices_3")
        self.assertEqual(oms_delivery_expected(three_warehouses), "delivered_3")
        self.assertEqual(oms_fraud_expected(three_warehouses), "allow")
        self.assertEqual(
            oms_fraud_expected(self._set_prior(three_warehouses, "640")),
            "block_limit",
        )
        self.assertEqual(
            oms_single_resolution_expected(three_warehouses), "completed"
        )

    def test_out_of_stock_items_are_excluded_from_charges_and_shipments(self) -> None:
        # Available items: A $100 + C $100 -> subtotal 200, tax 20,
        # shipping 2 * 10 = 20 -> charges 240. The $500 Warehouse B item is
        # out_of_stock and must not be charged, shipped, or counted.
        items = [
            _item("SKU-1", "One", "A", "in_stock", 100),
            _item("SKU-2", "Gone", "B", "out_of_stock", 500),
            _item("SKU-3", "Three", "C", "in_stock", 100),
        ]
        at_limit = _synthetic_order(items=items, prior="760", limit="1000")
        over_limit = _synthetic_order(items=items, prior="761", limit="1000")
        self.assertEqual(oms_inventory_expected(at_limit), "needs_amendment")
        self.assertEqual(oms_triage_expected(at_limit), "needs_amendment")
        self.assertEqual(oms_billing_expected(at_limit), "invoices_2")
        self.assertEqual(oms_delivery_expected(at_limit), "delivered_2")
        self.assertEqual(oms_fraud_expected(at_limit), "allow")  # 760 + 240 == 1000
        self.assertEqual(oms_fraud_expected(over_limit), "block_limit")
        self.assertEqual(oms_single_resolution_expected(at_limit), "completed")
        self.assertEqual(oms_single_resolution_expected(over_limit), "failed")

        # If the out_of_stock item were included, charges would be 800, the
        # warehouse count 3, and these assertions would fail.
        computed = _oms_available_charges(at_limit)
        self.assertEqual(
            (computed.shipments, computed.subtotal, computed.charges),
            (2, 200, 240),
        )

    # ------------------------------------------------------------------
    # Output contract integration
    # ------------------------------------------------------------------

    def test_parsed_output_contract_integrates_with_oms_postconditions(self) -> None:
        fraud_step = self.org_steps["fraud_check"]
        raw_ok = json.dumps(
            {
                "summary": (
                    "Maintenance is off; prior 400 plus charges 790 is 1190, "
                    "within the effective limit 1500."
                ),
                "evidence": [
                    {
                        "claim": "Maintenance mode is off.",
                        "quote": "Maintenance mode: off",
                        "source": "P2",
                    },
                    {
                        "claim": "The effective limit is $1500.",
                        "quote": "Effective per-customer spending limit: $1500",
                        "source": "P2",
                    },
                ],
                "confidence": 0.95,
                "open_questions": [],
                "answer": "allow",
            }
        )
        order_4006 = self.by_id["OMS-4006"]
        output = parse_step_output(raw_ok, fraud_step)
        validate_postcondition(
            output,
            step=fraud_step,
            work_order=order_4006,
            upstream_handoffs={},
        )

        # An allowed token that is wrong for this order passes schema then fails
        # the postcondition.
        raw_wrong = json.dumps(
            {
                "summary": "The charges exceed the limit.",
                "evidence": [
                    {
                        "claim": "The effective limit is $1500.",
                        "quote": "Effective per-customer spending limit: $1500",
                        "source": "P2",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "block_limit",
            }
        )
        parsed_wrong = parse_step_output(raw_wrong, fraud_step)
        with self.assertRaises(OutputValidationError) as ctx:
            validate_postcondition(
                parsed_wrong,
                step=fraud_step,
                work_order=order_4006,
                upstream_handoffs={},
            )
        self.assertEqual(ctx.exception.code, "postcondition")
        self.assertIn("expected 'allow'", str(ctx.exception))

        # A non-token answer is rejected by the output contract before the
        # postcondition runs.
        raw_unknown = json.dumps(
            {
                "summary": "Blocked.",
                "evidence": [
                    {
                        "claim": "Maintenance mode is off.",
                        "quote": "Maintenance mode: off",
                        "source": "P2",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "blocked",
            }
        )
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(raw_unknown, fraud_step)
        self.assertEqual(ctx.exception.code, "answer_token")

        # Billing: the wrong invoice count is a valid token but fails the
        # postcondition; an unsupported count fails the output contract.
        billing_step = self.org_steps["billing"]
        raw_billing = json.dumps(
            {
                "summary": "Two invoices.",
                "evidence": [
                    {
                        "claim": "One item is in Warehouse A.",
                        "quote": "SKU KB-100 | Mechanical Keyboard",
                        "source": "P1",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "invoices_2",
            }
        )
        order_4001 = self.by_id["OMS-4001"]
        parsed_billing = parse_step_output(raw_billing, billing_step)
        with self.assertRaises(OutputValidationError) as ctx:
            validate_postcondition(
                parsed_billing,
                step=billing_step,
                work_order=order_4001,
                upstream_handoffs={},
            )
        self.assertEqual(ctx.exception.code, "postcondition")
        self.assertIn("expected 'invoices_1'", str(ctx.exception))
        raw_billing_unknown = json.dumps(
            {
                "summary": "Four invoices.",
                "evidence": [
                    {
                        "claim": "One item is in Warehouse A.",
                        "quote": "SKU KB-100 | Mechanical Keyboard",
                        "source": "P1",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "invoices_4",
            }
        )
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(raw_billing_unknown, billing_step)
        self.assertEqual(ctx.exception.code, "answer_token")

        # Resolution: OMS-4004 is a maintenance block; the valid token failed
        # passes the postcondition while completed is rejected.
        resolution_step = self.org_steps["resolution"]
        order_4004 = self.by_id["OMS-4004"]
        upstream_4004 = self._gold_resolution_upstream("OMS-4004")
        raw_resolution = json.dumps(
            {
                "summary": "Maintenance mode rejected all charges; the order failed.",
                "evidence": [
                    {
                        "claim": "Maintenance mode is on.",
                        "quote": "Maintenance mode: on",
                        "source": "P2",
                    }
                ],
                "confidence": 0.95,
                "open_questions": [],
                "answer": "failed",
            }
        )
        parsed_resolution = parse_step_output(raw_resolution, resolution_step)
        validate_postcondition(
            parsed_resolution,
            step=resolution_step,
            work_order=order_4004,
            upstream_handoffs=upstream_4004,
        )
        raw_resolution_wrong = json.dumps(
            {
                "summary": "All shipments were delivered.",
                "evidence": [
                    {
                        "claim": "Maintenance mode is on.",
                        "quote": "Maintenance mode: on",
                        "source": "P2",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "completed",
            }
        )
        parsed_resolution_wrong = parse_step_output(
            raw_resolution_wrong, resolution_step
        )
        with self.assertRaises(OutputValidationError) as ctx:
            validate_postcondition(
                parsed_resolution_wrong,
                step=resolution_step,
                work_order=order_4004,
                upstream_handoffs=upstream_4004,
            )
        self.assertEqual(ctx.exception.code, "postcondition")

        # Single-agent plan: resolution uses the same completed/failed contract.
        single_resolution_step = self.single_steps["resolution"]
        raw_single = json.dumps(
            {
                "summary": "Limit is $0 (no limit); charges succeeded.",
                "evidence": [
                    {
                        "claim": "The effective limit is $0 (no limit).",
                        "quote": "Effective per-customer spending limit: $0 (no limit)",
                        "source": "P2",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "completed",
            }
        )
        order_4008 = self.by_id["OMS-4008"]
        parsed_single = parse_step_output(raw_single, single_resolution_step)
        validate_postcondition(
            parsed_single,
            step=single_resolution_step,
            work_order=order_4008,
            upstream_handoffs={},
        )
        raw_single_wrong = json.dumps(
            {
                "summary": "The order was cancelled.",
                "evidence": [
                    {
                        "claim": "The customer accepted the amendment.",
                        "quote": "SKU MN-800",
                        "source": "P1",
                    }
                ],
                "confidence": 0.9,
                "open_questions": [],
                "answer": "cancelled",
            }
        )
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(raw_single_wrong, single_resolution_step)
        self.assertEqual(ctx.exception.code, "answer_token")


if __name__ == "__main__":
    unittest.main()
