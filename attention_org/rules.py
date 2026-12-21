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
from dataclasses import dataclass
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


# ---------------------------------------------------------------------------
# Background Check campaign
# ---------------------------------------------------------------------------
# Each search record exposes its decision on the first line of its own
# paragraph; following lines are supporting detail. Parsing is scoped to the
# record paragraph (by title, falling back to its campaign position) so policy
# prose or detail lines cannot be mistaken for a decision.

_BACKGROUND_TIER_RE = re.compile(
    r"^Package tier:[ \t]*([A-Za-z_]+)[ \t]*\.?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_BACKGROUND_SSN_RE = re.compile(
    r"^SSN trace for .+? \(SSN ending \d{4}\):[ \t]*([A-Za-z_]+)[ \t]*\.?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_BACKGROUND_FEDERAL_RE = re.compile(
    r"^Federal criminal search for .+?:[ \t]*([A-Za-z_]+)[ \t]*\.?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_BACKGROUND_STATE_RE = re.compile(
    r"^State criminal search for .+? in .+?:[ \t]*([A-Za-z_]+)[ \t]*\.?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_BACKGROUND_MOTOR_RE = re.compile(
    r"^Motor vehicle search for .+? in .+?:[ \t]*([A-Za-z_]+)[ \t]*\.?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_BACKGROUND_EMPLOYMENT_RE = re.compile(
    r"^Employment verification for .+? at .+?:[ \t]*([A-Za-z_]+)[ \t]*\.?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)

_BACKGROUND_TIER_VALUES = frozenset({"standard", "full"})
_BACKGROUND_SSN_VALUES = frozenset({"valid", "invalid"})
_BACKGROUND_FEDERAL_VALUES = frozenset({"clean", "record"})
_BACKGROUND_STATE_VALUES = frozenset({"clean", "record"})
_BACKGROUND_MOTOR_VALUES = frozenset({"clear", "incident"})
_BACKGROUND_EMPLOYMENT_VALUES = frozenset({"verified", "unverified"})
_BACKGROUND_ADJUDICATION_VALUES = frozenset({"eligible", "not_eligible"})

# key -> (paragraph title, paragraph index, decision-line pattern, allowed
# tokens, human-readable label)
_BACKGROUND_RECORD_SPECS = {
    "tier": (
        "Candidate and HR request",
        0,
        _BACKGROUND_TIER_RE,
        _BACKGROUND_TIER_VALUES,
        "package tier",
    ),
    "ssn_trace": (
        "SSN trace record",
        1,
        _BACKGROUND_SSN_RE,
        _BACKGROUND_SSN_VALUES,
        "SSN trace",
    ),
    "federal_criminal": (
        "Federal criminal record",
        2,
        _BACKGROUND_FEDERAL_RE,
        _BACKGROUND_FEDERAL_VALUES,
        "federal criminal",
    ),
    "state_criminal": (
        "State criminal record",
        3,
        _BACKGROUND_STATE_RE,
        _BACKGROUND_STATE_VALUES,
        "state criminal",
    ),
    "motor_vehicle": (
        "Motor vehicle record",
        4,
        _BACKGROUND_MOTOR_RE,
        _BACKGROUND_MOTOR_VALUES,
        "motor vehicle",
    ),
    "employment_verification": (
        "Employment verification record",
        5,
        _BACKGROUND_EMPLOYMENT_RE,
        _BACKGROUND_EMPLOYMENT_VALUES,
        "employment verification",
    ),
}


def _background_title_key(title: str) -> str:
    return " ".join(title.split()).casefold()


def _background_paragraph_text(
    work_order: WorkOrder, title: str, index: int
) -> str:
    paragraphs = work_order.paragraphs
    expected_title = _background_title_key(title)
    if (
        0 <= index < len(paragraphs)
        and _background_title_key(paragraphs[index].title) == expected_title
    ):
        return paragraphs[index].text
    for paragraph in paragraphs:
        if _background_title_key(paragraph.title) == expected_title:
            return paragraph.text
    if 0 <= index < len(paragraphs):
        return paragraphs[index].text
    raise OutputValidationError(
        "postcondition",
        f"background postcondition could not find the {title!r} paragraph",
    )


def _background_record_value(work_order: WorkOrder, key: str) -> str:
    title, index, pattern, allowed, label = _BACKGROUND_RECORD_SPECS[key]
    text = _background_paragraph_text(work_order, title, index)
    match = pattern.search(text)
    if not match:
        raise OutputValidationError(
            "postcondition",
            f"background {label} postcondition could not parse the {label} decision line",
        )
    value = match.group(1).strip().lower()
    if value not in allowed:
        raise OutputValidationError(
            "postcondition",
            f"background {label} postcondition parsed unexpected {label} value {value!r}",
        )
    return value


def background_tier_expected(work_order: WorkOrder) -> str:
    return _background_record_value(work_order, "tier")


def background_ssn_expected(work_order: WorkOrder) -> str:
    return _background_record_value(work_order, "ssn_trace")


def background_federal_expected(work_order: WorkOrder) -> str:
    return _background_record_value(work_order, "federal_criminal")


def background_state_expected(work_order: WorkOrder) -> str:
    return _background_record_value(work_order, "state_criminal")


def background_motor_expected(work_order: WorkOrder) -> str:
    return _background_record_value(work_order, "motor_vehicle")


def background_employment_expected(work_order: WorkOrder) -> str:
    return _background_record_value(work_order, "employment_verification")


def _background_tier(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, background_tier_expected(work_order), "intake")


def _background_ssn(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, background_ssn_expected(work_order), "ssn_trace")


def _background_federal(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, background_federal_expected(work_order), "federal_criminal")


def _background_state(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, background_state_expected(work_order), "state_criminal")


def _background_motor(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, background_motor_expected(work_order), "motor_vehicle")


def _background_employment(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, background_employment_expected(work_order), "employment_verification")


_BACKGROUND_ADJUDICATION_UPSTREAMS = (
    ("intake", _BACKGROUND_TIER_VALUES),
    ("ssn_trace", _BACKGROUND_SSN_VALUES),
    ("federal_criminal", _BACKGROUND_FEDERAL_VALUES),
    ("state_criminal", _BACKGROUND_STATE_VALUES),
    ("motor_vehicle", _BACKGROUND_MOTOR_VALUES),
    ("employment_verification", _BACKGROUND_EMPLOYMENT_VALUES),
)


def _background_upstream_answers(
    upstream_handoffs: dict[str, StepOutput],
) -> dict[str, str | None]:
    """Validate and normalize the direct upstream answers used for adjudication.

    A skipped conditional step contributes no handoff, so a missing output (or
    one without an answer) is represented as ``None``. Any answer that is
    present must still be a valid token for its step.
    """

    values: dict[str, str | None] = {}
    for step_id, allowed in _BACKGROUND_ADJUDICATION_UPSTREAMS:
        output = upstream_handoffs.get(step_id)
        if output is None or not output.answer:
            values[step_id] = None
            continue
        answer = output.answer.strip().lower()
        if answer not in allowed:
            raise OutputValidationError(
                "postcondition",
                f"background adjudication requires a valid {step_id} upstream answer; "
                f"got {output.answer!r}",
            )
        values[step_id] = answer
    return values


def background_adjudication_expected(
    upstream_handoffs: dict[str, StepOutput],
) -> str:
    """Recompute eligibility from the direct upstream handoffs.

    An invalid SSN short-circuits every search, so missing federal/state/motor/
    employment handoffs are legitimate. A standard package legitimately has no
    state/motor/employment handoffs. A full package with a valid SSN requires
    the federal, state, motor, and employment handoffs; a missing required
    handoff is a postcondition failure rather than a silent default.
    """

    values = _background_upstream_answers(upstream_handoffs)
    tier = values["intake"]
    ssn = values["ssn_trace"]
    if tier is None or ssn is None:
        raise OutputValidationError(
            "postcondition",
            "background adjudication requires intake and ssn_trace upstream answers",
        )
    if ssn == "invalid":
        return "not_eligible"
    if values["federal_criminal"] is None:
        raise OutputValidationError(
            "postcondition",
            "background adjudication requires a federal_criminal upstream answer "
            "when the SSN trace is valid",
        )
    if tier == "full":
        missing = [
            step_id
            for step_id in (
                "state_criminal",
                "motor_vehicle",
                "employment_verification",
            )
            if values[step_id] is None
        ]
        if missing:
            raise OutputValidationError(
                "postcondition",
                "background adjudication requires "
                + ", ".join(missing)
                + " upstream answer(s) for a full-tier candidate with a valid SSN",
            )
    if values["federal_criminal"] == "record":
        return "not_eligible"
    if tier == "full" and (
        values["state_criminal"] == "record"
        or values["motor_vehicle"] == "incident"
        or values["employment_verification"] == "unverified"
    ):
        return "not_eligible"
    return "eligible"


def _background_adjudication(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    expected = background_adjudication_expected(upstream)
    if expected not in _BACKGROUND_ADJUDICATION_VALUES:
        raise OutputValidationError(
            "postcondition",
            f"background adjudication computed an unsupported decision {expected!r}",
        )
    _check_answer(output, expected, "adjudication")


# ---------------------------------------------------------------------------
# OMS order campaign
# ---------------------------------------------------------------------------
# Each OMS work order has exactly three visible paragraphs: the order and
# warehouse record (P1), the customer and fraud profile (P2), and the shared OMS
# order policy (P3). Every postcondition below reads P1/P2 by paragraph title
# and only uses those record lines; P3 is policy prose and is never scanned for
# items, limits, maintenance flags, counts, or answer tokens. Malformed or
# missing record lines fail closed instead of falling back to a default.

_OMS_ORDER_TITLE = "Order and warehouse record"
_OMS_PROFILE_TITLE = "Customer and fraud profile"

_OMS_INVENTORY_VALUES = frozenset(
    {"one_shipment", "multi_shipment", "needs_amendment"}
)
_OMS_FRAUD_VALUES = frozenset({"allow", "block_limit", "block_maintenance"})
_OMS_BILLING_VALUES = frozenset({"invoices_1", "invoices_2", "invoices_3"})
_OMS_DELIVERY_VALUES = frozenset({"delivered_1", "delivered_2", "delivered_3"})
_OMS_RESOLUTION_VALUES = frozenset({"completed", "failed"})
_OMS_TRIAGE_VALUES = frozenset({"in_stock", "needs_amendment"})

# One line item in P1:
# - SKU KB-100 | Mechanical Keyboard | Warehouse A | in_stock | quantity 1 | unit price $200
_OMS_ITEM_RE = re.compile(
    r"^-\s*SKU\s+(?P<sku>[A-Za-z0-9][A-Za-z0-9._-]*)\s*"
    r"\|\s*(?P<name>[^|\n]+?)\s*"
    r"\|\s*Warehouse\s+(?P<warehouse>[A-Za-z0-9][A-Za-z0-9 _-]*?)\s*"
    r"\|\s*(?P<availability>in_stock|out_of_stock)\s*"
    r"\|\s*quantity\s+(?P<quantity>\d+)\s*"
    r"\|\s*unit price\s+\$(?P<price>[\d,]+)\s*$",
    re.IGNORECASE,
)
_OMS_ITEMS_HEADER_RE = re.compile(r"^Items:\s*$", re.IGNORECASE)
_OMS_SKU_HINT_RE = re.compile(r"\bSKU\b", re.IGNORECASE)
_OMS_PRIOR_RE = re.compile(
    r"^Prior cumulative charges:[ \t]*\$([\d,]+)[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_OMS_LIMIT_RE = re.compile(
    r"^Effective per-customer spending limit:[ \t]*\$([\d,]+)[ \t]*"
    r"(\(no limit\))?[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)
_OMS_MAINTENANCE_RE = re.compile(
    r"^Maintenance mode:[ \t]*(on|off)[ \t]*\r?$",
    re.MULTILINE | re.IGNORECASE,
)


@dataclass(frozen=True)
class _OmsItem:
    sku: str
    name: str
    warehouse: str
    in_stock: bool
    quantity: int
    unit_price: int


@dataclass(frozen=True)
class _OmsProfile:
    prior_charges: int
    spending_limit: int
    maintenance_on: bool


@dataclass(frozen=True)
class _OmsCharges:
    subtotal: int
    shipments: int
    charges: int


def _oms_title_key(title: str) -> str:
    return " ".join(title.split()).casefold()


def _oms_paragraph_text(work_order: WorkOrder, title: str) -> str:
    """Return the text of the unique paragraph with this visible title.

    Only title-scoped paragraphs are read. In particular, the OMS policy
    paragraph is never searched, so policy prose cannot supply record values.
    """

    expected = _oms_title_key(title)
    matches = [
        paragraph.text
        for paragraph in work_order.paragraphs
        if _oms_title_key(paragraph.title) == expected
    ]
    if len(matches) != 1:
        raise OutputValidationError(
            "postcondition",
            f"OMS postcondition could not find a unique {title!r} paragraph",
        )
    return matches[0]


def _oms_parse_money(value: str, label: str) -> int:
    digits = value.replace(",", "")
    if not digits or not digits.isdigit():
        raise OutputValidationError(
            "postcondition",
            f"OMS {label} is not a whole USD amount: {value!r}",
        )
    return int(digits)


def _oms_p1_items(work_order: WorkOrder) -> list[_OmsItem]:
    """Parse the line items from P1 only.

    The visible record fixes quantity at 1 per line. Any malformed item line,
    stray bullet, missing ``Items:`` section, or unsupported quantity fails
    closed rather than silently dropping an item from the arithmetic.
    """

    text = _oms_paragraph_text(work_order, _OMS_ORDER_TITLE)
    items: list[_OmsItem] = []
    in_items = False
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if not in_items:
            if _OMS_ITEMS_HEADER_RE.match(line):
                in_items = True
                continue
            if line.startswith("-") or "|" in line or _OMS_SKU_HINT_RE.search(line):
                raise OutputValidationError(
                    "postcondition",
                    "OMS order record has an item line before the Items: header",
                )
            continue
        match = _OMS_ITEM_RE.match(line)
        if not match:
            raise OutputValidationError(
                "postcondition",
                f"OMS order record has an unparseable item line: {line!r}",
            )
        quantity = int(match.group("quantity"))
        if quantity != 1:
            raise OutputValidationError(
                "postcondition",
                "OMS order record lines must have quantity 1; "
                f"got {quantity} in {line!r}",
            )
        items.append(
            _OmsItem(
                sku=match.group("sku"),
                name=" ".join(match.group("name").split()),
                warehouse=" ".join(match.group("warehouse").split()).upper(),
                in_stock=match.group("availability").casefold() == "in_stock",
                quantity=quantity,
                unit_price=_oms_parse_money(match.group("price"), "unit price"),
            )
        )
    if not in_items:
        raise OutputValidationError(
            "postcondition", "OMS order record is missing the Items: section"
        )
    if not items:
        raise OutputValidationError(
            "postcondition", "OMS order record contains no items"
        )
    return items


def _oms_p2_profile(work_order: WorkOrder) -> _OmsProfile:
    """Parse the customer profile from P2 only.

    The effective spending limit is taken from its dedicated line; the
    ``Spending limit history`` line is never used as a limit source. Every
    field needed for the charge decision is required exactly once, so a
    missing or duplicated line fails closed.
    """

    text = _oms_paragraph_text(work_order, _OMS_PROFILE_TITLE)

    def _single(pattern: re.Pattern[str], label: str) -> re.Match[str]:
        matches = list(pattern.finditer(text))
        if len(matches) != 1:
            raise OutputValidationError(
                "postcondition",
                f"OMS customer profile postcondition could not parse a unique "
                f"{label} line",
            )
        return matches[0]

    prior_match = _single(_OMS_PRIOR_RE, "prior cumulative charges")
    limit_match = _single(_OMS_LIMIT_RE, "effective spending limit")
    maintenance_match = _single(_OMS_MAINTENANCE_RE, "maintenance mode")

    prior = _oms_parse_money(
        prior_match.group(1), "prior cumulative charges"
    )
    limit = _oms_parse_money(limit_match.group(1), "effective spending limit")
    no_limit_marker = limit_match.group(2)
    if no_limit_marker and limit != 0:
        raise OutputValidationError(
            "postcondition",
            "OMS customer profile marks a non-zero effective spending limit "
            "as (no limit)",
        )
    return _OmsProfile(
        prior_charges=prior,
        spending_limit=limit,
        maintenance_on=maintenance_match.group(1).casefold() == "on",
    )


def _oms_available_charges(work_order: WorkOrder) -> _OmsCharges:
    """Compute per-shipment charges from P1 using in-stock items only.

    ``shipments`` is the number of distinct warehouses holding available items;
    ``charges`` is the merchandise subtotal plus 10% tax (floored to whole USD)
    plus $10 shipping per shipment. Orders with no in-stock item cannot be
    charged or shipped and fail closed.
    """

    items = _oms_p1_items(work_order)
    available = [item for item in items if item.in_stock]
    if not available:
        raise OutputValidationError(
            "postcondition",
            "OMS order has no in-stock items to charge or ship",
        )
    warehouses = {item.warehouse for item in available}
    subtotal = sum(item.unit_price for item in available)
    tax = subtotal * 10 // 100
    shipping = 10 * len(warehouses)
    return _OmsCharges(
        subtotal=subtotal,
        shipments=len(warehouses),
        charges=subtotal + tax + shipping,
    )


def _oms_shipment_count_token(prefix: str, count: int) -> str:
    if not 1 <= count <= 3:
        raise OutputValidationError(
            "postcondition",
            f"OMS postcondition computed {count} available warehouse(s); "
            "only 1-3 shipments are supported",
        )
    return f"{prefix}_{count}"


def oms_inventory_expected(work_order: WorkOrder) -> str:
    items = _oms_p1_items(work_order)
    if any(not item.in_stock for item in items):
        return "needs_amendment"
    warehouses = {item.warehouse for item in items}
    return "one_shipment" if len(warehouses) == 1 else "multi_shipment"


def oms_triage_expected(work_order: WorkOrder) -> str:
    items = _oms_p1_items(work_order)
    return (
        "needs_amendment"
        if any(not item.in_stock for item in items)
        else "in_stock"
    )


def _oms_charge_decision(work_order: WorkOrder) -> str:
    """Apply P2 to P1 charges. Maintenance takes precedence over the limit."""

    charges = _oms_available_charges(work_order)
    profile = _oms_p2_profile(work_order)
    if profile.maintenance_on:
        return "block_maintenance"
    if (
        profile.spending_limit > 0
        and profile.prior_charges + charges.charges > profile.spending_limit
    ):
        return "block_limit"
    return "allow"


def oms_fraud_expected(work_order: WorkOrder) -> str:
    return _oms_charge_decision(work_order)


def oms_single_resolution_expected(work_order: WorkOrder) -> str:
    decision = _oms_charge_decision(work_order)
    if decision in {"block_limit", "block_maintenance"}:
        return "failed"
    return "completed"


def oms_billing_expected(work_order: WorkOrder) -> str:
    charges = _oms_available_charges(work_order)
    return _oms_shipment_count_token("invoices", charges.shipments)


def oms_delivery_expected(work_order: WorkOrder) -> str:
    charges = _oms_available_charges(work_order)
    return _oms_shipment_count_token("delivered", charges.shipments)


def _oms_upstream_answer(
    upstream_handoffs: dict[str, StepOutput],
    step_id: str,
    allowed: frozenset[str],
) -> str | None:
    """Return a normalized direct upstream answer, or ``None`` if absent.

    A skipped conditional step contributes no handoff. Any handoff that is
    present must carry a valid token for its step; invalid tokens fail closed.
    """

    output = upstream_handoffs.get(step_id)
    if output is None or output.blocked_reason or not output.answer:
        return None
    answer = output.answer.strip().lower()
    if answer not in allowed:
        raise OutputValidationError(
            "postcondition",
            f"OMS resolution requires a valid {step_id} upstream answer; "
            f"got {output.answer!r}",
        )
    return answer


def _oms_handoff_present(
    upstream_handoffs: dict[str, StepOutput], step_id: str
) -> bool:
    return upstream_handoffs.get(step_id) is not None


def oms_resolution_expected(
    work_order: WorkOrder,
    upstream_handoffs: dict[str, StepOutput],
) -> str:
    """Recompute the order outcome from the direct upstream handoffs.

    The customer amendment handoff is the marker of an accepted amendment: it
    is required when the inventory plan is ``needs_amendment`` and absent when
    the order never reached that gate. A fraud block short-circuits billing and
    delivery, so both must be absent. With ``allow``, billing and delivery must
    both be present and match the number of warehouses holding available items.
    """

    inventory = _oms_upstream_answer(
        upstream_handoffs, "inventory_plan", _OMS_INVENTORY_VALUES
    )
    if inventory is None:
        raise OutputValidationError(
            "postcondition",
            "OMS resolution requires a valid inventory_plan upstream answer",
        )

    amendment_present = (
        _oms_handoff_present(upstream_handoffs, "customer_amendment")
        and upstream_handoffs["customer_amendment"].blocked_reason is None
    )
    if inventory == "needs_amendment" and not amendment_present:
        raise OutputValidationError(
            "postcondition",
            "OMS resolution requires the accepted customer_amendment handoff "
            "when the inventory plan is needs_amendment",
        )

    fraud = _oms_upstream_answer(
        upstream_handoffs, "fraud_check", _OMS_FRAUD_VALUES
    )
    if fraud is None:
        raise OutputValidationError(
            "postcondition",
            "OMS resolution requires a valid fraud_check upstream answer",
        )

    if fraud in {"block_limit", "block_maintenance"}:
        present = [
            step_id
            for step_id in ("billing", "delivery")
            if _oms_handoff_present(upstream_handoffs, step_id)
        ]
        if present:
            raise OutputValidationError(
                "postcondition",
                "OMS resolution must not receive "
                + " or ".join(present)
                + " handoffs after a fraud block; billing and delivery are skipped",
            )
        return "failed"

    charges = _oms_available_charges(work_order)
    expected_billing = _oms_shipment_count_token("invoices", charges.shipments)
    expected_delivery = _oms_shipment_count_token(
        "delivered", charges.shipments
    )

    billing = _oms_upstream_answer(
        upstream_handoffs, "billing", _OMS_BILLING_VALUES
    )
    if billing is None:
        raise OutputValidationError(
            "postcondition",
            "OMS resolution requires a billing upstream answer when "
            "fraud_check allows the order",
        )
    if billing != expected_billing:
        raise OutputValidationError(
            "postcondition",
            f"OMS resolution billing answer {billing!r} does not match the "
            f"expected per-shipment invoice count {expected_billing!r}",
        )

    delivery = _oms_upstream_answer(
        upstream_handoffs, "delivery", _OMS_DELIVERY_VALUES
    )
    if delivery is None:
        raise OutputValidationError(
            "postcondition",
            "OMS resolution requires a delivery upstream answer when "
            "fraud_check allows the order",
        )
    if delivery != expected_delivery:
        raise OutputValidationError(
            "postcondition",
            f"OMS resolution delivery answer {delivery!r} does not match the "
            f"expected delivery count {expected_delivery!r}",
        )
    return "completed"


def _oms_inventory(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, oms_inventory_expected(work_order), "inventory_plan")


def _oms_fraud(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, oms_fraud_expected(work_order), "fraud_check")


def _oms_billing(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, oms_billing_expected(work_order), "billing")


def _oms_delivery(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    _check_answer(output, oms_delivery_expected(work_order), "delivery")


def _oms_resolution(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    expected = oms_resolution_expected(work_order, upstream)
    if expected not in _OMS_RESOLUTION_VALUES:
        raise OutputValidationError(
            "postcondition",
            f"OMS resolution computed an unsupported outcome {expected!r}",
        )
    _check_answer(output, expected, "resolution")


def _oms_triage(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    expected = oms_triage_expected(work_order)
    if expected not in _OMS_TRIAGE_VALUES:
        raise OutputValidationError(
            "postcondition",
            f"OMS triage computed an unsupported disposition {expected!r}",
        )
    _check_answer(output, expected, "triage")


def _oms_single_resolution(output: StepOutput, step: StepSpec, work_order: WorkOrder, upstream: dict[str, StepOutput]) -> None:
    expected = oms_single_resolution_expected(work_order)
    if expected not in _OMS_RESOLUTION_VALUES:
        raise OutputValidationError(
            "postcondition",
            f"OMS single resolution computed an unsupported outcome {expected!r}",
        )
    _check_answer(output, expected, "resolution")


POSTCONDITIONS: dict[str, Postcondition] = {
    "order_payment": _order_payment,
    "order_inventory": _order_inventory,
    "order_risk": _order_risk,
    "order_supervisor_consistency": _order_supervisor,
    "background_tier": _background_tier,
    "background_ssn": _background_ssn,
    "background_federal": _background_federal,
    "background_state": _background_state,
    "background_motor": _background_motor,
    "background_employment": _background_employment,
    "background_adjudication": _background_adjudication,
    "oms_inventory": _oms_inventory,
    "oms_fraud": _oms_fraud,
    "oms_billing": _oms_billing,
    "oms_delivery": _oms_delivery,
    "oms_resolution": _oms_resolution,
    "oms_triage": _oms_triage,
    "oms_single_resolution": _oms_single_resolution,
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
