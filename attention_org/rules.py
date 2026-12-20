"""Deterministic postconditions for role decisions.

The model is allowed to reason in free text, but some decisions have exact
policy answers that can be recomputed from the visible records. Plans opt in by
setting ``StepSpec.postcondition`` to a registered name. A mismatch is a
validation failure (repair and quality guard), not a silent wrong release.

These checks are deliberately scenario-specific and deterministic. They verify
policy-rule consistency, not natural-language entailment of every claim.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Callable

from .models import StepOutput, StepSpec, WorkOrder
from .validation import OutputValidationError

Postcondition = Callable[
    [StepOutput, StepSpec, WorkOrder, dict[str, StepOutput]], None
]

_CARD_RE = re.compile(r"Payment card expiration:\s*(\d{2})/(\d{2})")
_CUTOFF_RE = re.compile(r"cutoff is\s*(\d{2})/(\d{2})")
_TOTAL_RE = re.compile(r"Order total:\s*\$([\d,]+\.\d{2})")
_ITEM_RE = re.compile(r"-\s*([^:\n]+): quantity (\d+), unit price")
_STOCK_RE = re.compile(r"-\s*([^:\n]+): (\d+) units available")


def _texts(work_order: WorkOrder) -> list[str]:
    return [paragraph.text for paragraph in work_order.paragraphs]


def order_payment_expected(work_order: WorkOrder) -> str:
    text = "\n".join(_texts(work_order))
    card = _CARD_RE.search(text)
    cutoff = _CUTOFF_RE.search(text)
    if not card or not cutoff:
        raise OutputValidationError(
            "postcondition", "order payment postcondition could not parse card/cutoff"
        )
    card_key = (int(card.group(2)), int(card.group(1)))
    cutoff_key = (int(cutoff.group(2)), int(cutoff.group(1)))
    return "pass" if card_key >= cutoff_key else "fail"


def order_inventory_expected(work_order: WorkOrder) -> str:
    text = "\n".join(_texts(work_order))
    ordered = [
        (name.strip(), int(quantity))
        for name, quantity in _ITEM_RE.findall(text)
    ]
    stock = {
        name.strip(): int(quantity) for name, quantity in _STOCK_RE.findall(text)
    }
    if not ordered or not all(name in stock for name, _ in ordered):
        raise OutputValidationError(
            "postcondition", "order inventory postcondition could not parse items/stock"
        )
    return "sufficient" if all(quantity <= stock[name] for name, quantity in ordered) else "insufficient"


def order_risk_expected(work_order: WorkOrder) -> str:
    text = "\n".join(_texts(work_order))
    match = _TOTAL_RE.search(text)
    if not match:
        raise OutputValidationError(
            "postcondition", "order risk postcondition could not parse order total"
        )
    total = Decimal(match.group(1).replace(",", ""))
    return "high_value" if total > Decimal("10000.00") else "standard"


def _check_answer(output: StepOutput, expected: str, name: str) -> None:
    actual = (output.answer or "").strip().lower()
    if actual != expected:
        raise OutputValidationError(
            "postcondition",
            f"{name} answer {output.answer!r} is inconsistent with the supplied records/policy "
            f"(expected {expected!r})",
        )


def _order_payment(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, order_payment_expected(work_order), "payment_check")


def _order_inventory(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, order_inventory_expected(work_order), "inventory_check")


def _order_risk(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, order_risk_expected(work_order), "risk_check")


def _order_supervisor(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    payment = (upstream.get("payment_check").answer if upstream.get("payment_check") else None)
    inventory = (upstream.get("inventory_check").answer if upstream.get("inventory_check") else None)
    payment = (payment or "").strip().lower()
    inventory = (inventory or "").strip().lower()
    if payment not in {"pass", "fail"} or inventory not in {"sufficient", "insufficient"}:
        raise OutputValidationError(
            "postcondition",
            "supervisor consistency requires valid payment_check and inventory_check upstream answers",
        )
    expected = "approve" if payment == "pass" and inventory == "sufficient" else "reject"
    _check_answer(output, expected, "supervisor")


POSTCONDITIONS: dict[str, Postcondition] = {
    "order_payment": _order_payment,
    "order_inventory": _order_inventory,
    "order_risk": _order_risk,
    "order_supervisor_consistency": _order_supervisor,
}

SUPPORTED_POSTCONDITIONS = frozenset(POSTCONDITIONS)


def validate_postcondition(
    output: StepOutput,
    *,
    step: StepSpec,
    work_order: WorkOrder,
    upstream_handoffs: dict[str, StepOutput],
) -> None:
    if not step.postcondition or output.blocked_reason:
        return
    checker = POSTCONDITIONS.get(step.postcondition)
    if checker is None:
        raise OutputValidationError(
            "postcondition", f"unknown postcondition {step.postcondition!r}"
        )
    checker(output, step, work_order, upstream_handoffs)
