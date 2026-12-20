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
