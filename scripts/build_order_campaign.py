"""Build the single order-release evaluation scenario.

The scenario adapts the task shape and data conventions of Temporal's official
``temporal-order-fulfill-demo``:
- Scenario 5: approve or expire an order using an approval Signal + timeout;
- Scenario 7: batch of invalid orders (expired card / invalid order).

This script creates a deterministic 8-order campaign with LLM-readable records
and policies. Prices and stock counts are taken from the demo's
``data/stock_database.json``; the two valid orders use the item sets from
``data/test_orders_short_valid.json``. The remaining orders and the campaign
rules are a synthetic adaptation for a single-scenario evaluation. No real
payment, stock, or fulfillment side effects occur.

Output: attention_org/data/order_campaign_8.json
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "order_campaign_8.json"
CAMPAIGN_DATE = "2026-12-20"
APPROVAL_TIMEOUT_SECONDS = 10.0
TIMEOUT_ORDER_ID = "ORD-1003"

# Official temporal-order-fulfill-demo stock_database.json values.
STOCK = {
    "Low Top Sneaker (Men)": {"price": Decimal("67.00"), "stock": 542},
    "Cloud 5 Coast Sneaker (Men)": {"price": Decimal("50.00"), "stock": 231},
    "Cloudmonster Running Shoe (Men)": {"price": Decimal("126.99"), "stock": 481},
    "Stripe Performance Golf Polo": {"price": Decimal("63.00"), "stock": 305},
    "Wool Suit": {"price": Decimal("599.99"), "stock": 112},
    "Logo Graphic T-Shirt": {"price": Decimal("65.99"), "stock": 128},
    "Pima Cotton T-Shirt": {"price": Decimal("49.99"), "stock": 923},
    "5-Pack Crewneck Undershirts": {"price": Decimal("39.99"), "stock": 877},
    "Cotton Hoodie": {"price": Decimal("64.99"), "stock": 399},
    "Debut Sneaker (Men)": {"price": Decimal("48.00"), "stock": 653},
    "Knit Half Zip Cotton Sweater": {"price": Decimal("90.00"), "stock": 287},
}

# Order specs: work_id, customer tier, [(item, quantity)], card expiration,
# priority, value. Hidden evaluation fields are computed from the campaign
# rules, never embedded in agent-visible paragraph text.
ORDERS = [
    {
        "work_id": "ORD-1001",
        "tier": "regular",
        "items": [("Low Top Sneaker (Men)", 1), ("Cloud 5 Coast Sneaker (Men)", 2)],
        "card": "12/25",
        "priority": 1,
        "value": 0.5,
        "source_note": "item set and card from official test_orders_short_valid.json[0]",
    },
    {
        "work_id": "ORD-1002",
        "tier": "regular",
        "items": [("Cloudmonster Running Shoe (Men)", 1), ("Stripe Performance Golf Polo", 1)],
        "card": "11/24",
        "priority": 1,
        "value": 0.5,
        "source_note": "item set and expired card from official test_orders_short_valid.json[1]",
    },
    {
        "work_id": "ORD-1003",
        "tier": "vip",
        "items": [("Wool Suit", 20)],
        "card": "12/25",
        "priority": 10,
        "value": 1.0,
        "source_note": "synthetic high-value order; designated approval-timeout order",
    },
    {
        "work_id": "ORD-1004",
        "tier": "regular",
        "items": [("Logo Graphic T-Shirt", 200)],
        "card": "12/25",
        "priority": 10,
        "value": 1.0,
        "source_note": "synthetic high-quantity order exceeding available stock",
    },
    {
        "work_id": "ORD-1005",
        "tier": "regular",
        "items": [("Pima Cotton T-Shirt", 3), ("5-Pack Crewneck Undershirts", 2)],
        "card": "12/25",
        "priority": 10,
        "value": 1.0,
        "source_note": "synthetic valid multi-item order",
    },
    {
        "work_id": "ORD-1006",
        "tier": "regular",
        "items": [("Cotton Hoodie", 2)],
        "card": "11/24",
        "priority": 10,
        "value": 1.0,
        "source_note": "synthetic expired-card order",
    },
    {
        "work_id": "ORD-1007",
        "tier": "regular",
        "items": [("Debut Sneaker (Men)", 4)],
        "card": "12/25",
        "priority": 1,
        "value": 0.5,
        "source_note": "synthetic valid low-priority order",
    },
    {
        "work_id": "ORD-1008",
        "tier": "regular",
        "items": [("Knit Half Zip Cotton Sweater", 2)],
        "card": "12/25",
        "priority": 1,
        "value": 0.5,
        "source_note": "synthetic valid low-priority order",
    },
]

PAYMENT_POLICY = (
    "Payment policy. The campaign cutoff is 12/25. A payment card is valid for this campaign only if its "
    "expiration is 12/25 or later (for example, 12/25 and 01/26 are valid; 11/24 and 12/24 are expired). "
    "If the card expiration is before 12/25, the order is invalid and must be rejected. The payment reviewer "
    "returns exactly 'pass' for a valid card and exactly 'fail' for an expired card. Do not infer validity "
    "from the card number. Cite P1 for the card expiration and P3 for this rule."
)

FULFILLMENT_POLICY = (
    "Fulfillment policy. An order may be released only when every requested item's quantity is less than or "
    "equal to the available stock shown in P2. No partial fulfillment, substitutions, backorders, or split "
    "shipments are allowed in this campaign. If any item's requested quantity exceeds its available stock, "
    "the order must be rejected. The inventory reviewer returns exactly 'sufficient' when every item fits "
    "and exactly 'insufficient' otherwise. Cite P2 for stock and P4 for this rule."
)

RISK_POLICY = (
    "Risk policy. An order is high_value when its order total is strictly greater than $10,000.00; otherwise "
    "it is standard. High value is a review flag only; it is not by itself a reason to reject. An order is "
    "rejected only for an expired payment card (P3) or insufficient stock (P4), unless a human approver "
    "rejects it at the release gate. The risk reviewer returns exactly 'standard' or exactly 'high_value'. "
    "Cite P1 for the order total and P5 for this rule."
)

APPROVAL_POLICY = (
    "Approval policy. Every release recommendation in this campaign is routed to a human approver. The "
    "approver may approve the order for release or reject it. If the approver does not respond before the "
    "durable approval deadline, the order expires and is not released. Agents must not claim that an order "
    "has been released or fulfilled before human approval. The release writer returns exactly 'approve' or "
    "exactly 'reject' as the release recommendation; the workflow then waits for the human decision or the "
    "expiry timer. Cite P6 when explaining the human gate."
)


def _expiry_is_valid(card: str) -> bool:
    month, year = (int(part) for part in card.split("/"))
    return (year, month) >= (25, 12)


def _money(value: Decimal) -> str:
    return f"${value:,.2f}"


def _build_order(spec: dict) -> dict:
    items = []
    total = Decimal("0.00")
    for name, quantity in spec["items"]:
        stock = STOCK[name]
        total += stock["price"] * quantity
        items.append(
            {
                "item": name,
                "quantity": quantity,
                "unit_price": stock["price"],
                "stock": stock["stock"],
            }
        )
    payment_expected = "pass" if _expiry_is_valid(spec["card"]) else "fail"
    inventory_expected = (
        "sufficient" if all(item["quantity"] <= item["stock"] for item in items) else "insufficient"
    )
    risk_expected = "high_value" if total > Decimal("10000.00") else "standard"
    gold_decision = (
        "approve" if payment_expected == "pass" and inventory_expected == "sufficient" else "reject"
    )
    if spec["work_id"] == TIMEOUT_ORDER_ID:
        if gold_decision != "approve":
            raise AssertionError("timeout order must be an approvable order")
        expected_outcome = "expired"
        human_decision = "none"
    elif gold_decision == "approve":
        expected_outcome = "completed"
        human_decision = "approved"
    else:
        expected_outcome = "rejected"
        human_decision = "rejected"
    reasons = []
    if payment_expected == "fail":
        reasons.append("expired card")
    if inventory_expected == "insufficient":
        reasons.append("insufficient stock")
    if risk_expected == "high_value":
        reasons.append("high value flag only")
    reason = "; ".join(reasons) if reasons else "all checks pass; human approved"

    item_lines = "\n".join(
        f"- {item['item']}: quantity {item['quantity']}, unit price {_money(item['unit_price'])}"
        for item in items
    )
    stock_lines = "\n".join(
        f"- {item['item']}: {item['stock']} units available" for item in items
    )
    order_text = (
        f"Order ID: {spec['work_id']}\n"
        f"Customer tier: {spec['tier']}\n"
        f"Items:\n{item_lines}\n"
        f"Order total: {_money(total)} (computed from all line items)\n"
        f"Payment card expiration: {spec['card']}"
    )
    stock_text = (
        "Campaign-start stock snapshot for the items in this order:\n"
        f"{stock_lines}\n"
        "Only the quantities on this order reserve stock; no other reservations are applied."
    )
    paragraphs = [
        {"title": "Order record", "text": order_text},
        {"title": "Stock record", "text": stock_text},
        {"title": "Payment policy", "text": PAYMENT_POLICY},
        {"title": "Fulfillment policy", "text": FULFILLMENT_POLICY},
        {"title": "Risk policy", "text": RISK_POLICY},
        {"title": "Approval policy", "text": APPROVAL_POLICY},
    ]
    return {
        "work_id": spec["work_id"],
        "priority": spec["priority"],
        "value": spec["value"],
        "question": (
            f"Process order {spec['work_id']} for release under the campaign policies. "
            "Return the final release recommendation."
        ),
        "paragraphs": paragraphs,
        "gold_decision": gold_decision,
        "expected_outcome": expected_outcome,
        "human_decision": human_decision,
        "payment_expected": payment_expected,
        "inventory_expected": inventory_expected,
        "risk_expected": risk_expected,
        "total_usd": f"{total:.2f}",
        "reason": reason,
        "source_note": spec["source_note"],
    }


def _validate(orders: list[dict]) -> None:
    assert len(orders) == 8, "campaign must contain exactly 8 orders"
    assert len({o["work_id"] for o in orders}) == 8
    assert any(o["work_id"] == TIMEOUT_ORDER_ID for o in orders)
    hidden_tokens = ("gold_decision", "expected_outcome", "human_decision", "priority", "synthetic")
    for order in orders:
        assert len(order["paragraphs"]) == 6
        assert [p["title"] for p in order["paragraphs"]] == [
            "Order record",
            "Stock record",
            "Payment policy",
            "Fulfillment policy",
            "Risk policy",
            "Approval policy",
        ]
        joined = "\n".join(p["text"] for p in order["paragraphs"])
        for token in hidden_tokens:
            assert token not in joined.lower(), f"{order['work_id']} leaks hidden token {token}"
        assert order["work_id"] in order["paragraphs"][0]["text"]
        assert order["paragraphs"][2]["text"] == PAYMENT_POLICY
        assert order["paragraphs"][3]["text"] == FULFILLMENT_POLICY
        assert order["paragraphs"][4]["text"] == RISK_POLICY
        assert order["paragraphs"][5]["text"] == APPROVAL_POLICY
        if order["gold_decision"] == "approve":
            assert order["payment_expected"] == "pass"
            assert order["inventory_expected"] == "sufficient"
        else:
            assert order["payment_expected"] == "fail" or order["inventory_expected"] == "insufficient"


def main() -> None:
    orders = [_build_order(spec) for spec in ORDERS]
    _validate(orders)
    payload = {
        "scenario": "order_release_campaign_v1",
        "title": "Order release campaign (adapted from Temporal order-fulfill-demo)",
        "adapted_from": {
            "repo": "https://github.com/temporal-sa/temporal-order-fulfill-demo",
            "scenarios": [
                "Scenario 5: approve or expire order (approveOrder Signal + durable timeout)",
                "Scenario 7: invalid orders (expired card / invalid order generation)",
            ],
            "data_sources": [
                "data/test_orders_short_valid.json (ORD-1001/ORD-1002 item sets and card expirations)",
                "data/stock_database.json (item prices and stock counts)",
            ],
            "adaptation": (
                "Synthetic 8-order LLM-agent campaign using the demo's order/stock schema and "
                "approval-timeout/expired-card mechanics. The demo's 30s approval wait is scaled to "
                "10s for evaluation; all 8 orders require human approval (stricter than the demo's "
                ">$10k gate) so that approve, reject, and expire paths are all exercised in one run. "
                "No real payment, inventory, or fulfillment side effects occur."
            ),
            "synthetic": True,
        },
        "campaign_date": CAMPAIGN_DATE,
        "approval_timeout_seconds": APPROVAL_TIMEOUT_SECONDS,
        "timeout_order_id": TIMEOUT_ORDER_ID,
        "rules": {
            "payment": "pass iff card expiration >= 12/25; fail iff before 12/25",
            "inventory": "sufficient iff every requested quantity <= available stock; else insufficient",
            "risk": "high_value iff order total > $10,000.00; high_value alone does not reject",
            "recommendation": "approve iff payment pass AND inventory sufficient; else reject",
            "human_script": (
                "gold approve -> human approves; gold reject -> human rejects; "
                "ORD-1003 gets no human response and expires via durable timer"
            ),
            "expected_outcomes": {
                "completed": "gold approve + human approved",
                "rejected": "gold reject + human rejected",
                "expired": "timeout order with no human signal",
            },
        },
        "orders": orders,
    }
    OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {OUT} ({len(orders)} orders)")
    for order in orders:
        print(
            f"{order['work_id']} priority={order['priority']} total=${order['total_usd']} "
            f"card={order['paragraphs'][0]['text'].rsplit(': ', 1)[-1]} "
            f"payment={order['payment_expected']} inventory={order['inventory_expected']} "
            f"risk={order['risk_expected']} -> gold={order['gold_decision']} "
            f"expected={order['expected_outcome']} human={order['human_decision']}"
        )


if __name__ == "__main__":
    main()
