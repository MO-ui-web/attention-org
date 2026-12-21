"""Build the single OMS order-management evaluation scenario.

The scenario adapts the task shape and order-state semantics of Temporal's
official OMS - Order Management System reference application
(``temporalio/reference-app-orders-go``, MIT, Go):
- orders are split into one shipment per warehouse that holds an available item;
- out-of-stock items amend the order and open a durable customer-amendment
  human gate (amend / cancel / timeout);
- per-shipment billing adds 10% sales tax and $10 shipping per shipment, and is
  gated by maintenance mode and a cumulative per-customer spending limit;
- shipments are created only after their charges succeed and are then delivered;
- orders end as completed, failed, cancelled, or timedOut.

This script creates a deterministic 8-order campaign with LLM-readable order
records, customer/fraud profiles, and policy text. All order records, customer
profiles, the policy, gold labels, and the customer-action script are synthetic
data written for this evaluation. No Go source code is copied from the reference
application, and the official Go/Docker/MongoDB integration test suite is not
executed by this Python campaign; the campaign mirrors the reference order-state
semantics locally. No real order, payment, inventory, or shipment side effects
occur.

Output: attention_org/data/oms_order_campaign_8.json
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "oms_order_campaign_8.json"
SCENARIO = "oms_order_campaign_v3"
TITLE = "OMS order management campaign (8 orders)"
CAMPAIGN_DATE = "2026-12-21"
CUSTOMER_ACTION_TIMEOUT_SECONDS = 8.0
RATES = {"currency": "USD", "sales_tax_percent": 10, "shipping_per_shipment_usd": 10}

ADAPTED_FROM = {
    "repo": "https://github.com/temporalio/reference-app-orders-go",
    "name": "OMS - Order Management System reference application",
    "license": "MIT",
    "workflow": (
        "Order accepted -> inventory allocation / split shipments -> customer amendment action "
        "(amend/cancel/timeout) -> per-shipment billing with cumulative spending limit + "
        "maintenance mode -> shipments/delivery -> completed / failed / cancelled / timedOut"
    ),
    "synthetic": True,
    "note": (
        "Scenarios, records, policy text, gold labels and customer-action script are original "
        "synthetic material adapted from the OMS reference application's product requirements and "
        "its Test_Order complex-order integration scenario. No Go source code is copied. The "
        "official Go/Docker/MongoDB integration test suite is not executed by this Python "
        "campaign; this campaign mirrors its order-state semantics locally."
    ),
}

# Exact policy text carried by P3 of every order. The sentences are joined with a
# single space to form the 210-word policy required by the campaign brief. The
# policy intentionally avoids the hidden-label vocabulary; status and action
# words (completed/failed/cancelled/timedOut/amend/cancel) are allowed tokens.
OMS_POLICY_SENTENCES = (
    "OMS order policy.",
    "Inventory is fulfilled from the warehouse that holds each item.",
    "If every item is available, the order ships in one shipment per warehouse.",
    (
        "If any item is unavailable, the order is amended to exclude the unavailable items; "
        "the customer must accept (amend) or cancel the order, and if the customer does not "
        "respond before the timeout the order ends as timedOut."
    ),
    "On cancel or timeout no charges are made and no shipments are created.",
    (
        "After the customer accepts an amended order, or when no amendment is needed, the order "
        "is billed per shipment: each shipment's charge is its merchandise subtotal plus 10% "
        "sales tax on that subtotal plus $10 shipping; the order's total charges are the sum of "
        "its shipment charges."
    ),
    (
        "Before charging, check the customer profile: if maintenance mode is on, all new charges "
        "are rejected and the order fails; otherwise, if the effective per-customer spending "
        "limit is greater than $0 and prior cumulative charges plus this order's total charges "
        "exceed the limit, all charges are rejected and the order fails; otherwise all charges "
        "succeed."
    ),
    (
        "Shipments are created only after their charges succeed and are then delivered; the "
        "order is completed when all its shipments have been delivered."
    ),
    "Order outcomes are completed, failed, cancelled, or timedOut.",
)
OMS_POLICY = " ".join(OMS_POLICY_SENTENCES)

# Deterministic policy summary, customer script, and aggregate expectations. This
# is campaign metadata, not prompt paragraph text.
RULES = {
    "inventory": (
        "each item is fulfilled from the warehouse that holds it; when every item is in stock, "
        "the order ships one shipment per warehouse; any out_of_stock item makes the order need "
        "an amendment"
    ),
    "amendment": (
        "an order with any out_of_stock item is amended to exclude the unavailable items; only "
        "the remaining in_stock items are billed and shipped, and only if the customer accepts "
        "the amendment"
    ),
    "customer_action": (
        "amended orders wait for a scripted customer decision: amend accepts the amended order "
        "and continues to billing, cancel ends the order as cancelled, and no response before "
        "the customer-action timeout ends the order as timedOut; cancel and timeout make no "
        "charges and create no shipments"
    ),
    "customer_action_labels": {
        "not_required": "no amendment was needed; billing proceeds without a customer decision",
        "amend": "the customer accepted the amended order; billing proceeds",
        "cancel": (
            "the customer cancelled the amended order; the order ends cancelled with no charges "
            "or shipments"
        ),
        "none": (
            "the customer did not respond before the timeout; the order ends timedOut with no "
            "charges or shipments"
        ),
    },
    "customer_script": (
        "customer actions: OMS-4003 amend; OMS-4005 cancel; OMS-4007 no response (durable "
        "expiry); OMS-4008 amend; OMS-4001, OMS-4002, OMS-4004, OMS-4006 not_required"
    ),
    "billing": (
        "after the customer accepts an amendment, or when no amendment is needed, each shipment "
        "is charged; shipments are created only after their charges succeed and are then "
        "delivered; the order is completed when all its shipments have been delivered"
    ),
    "charges_formula": (
        "order_charges = sum over shipments of (shipment merchandise subtotal + 10% sales tax "
        "on that subtotal + $10 shipping); one shipment per warehouse holding in_stock items"
    ),
    "maintenance": (
        "if maintenance mode is on, all new charges are rejected and the order fails; "
        "maintenance is checked before the cumulative spending limit"
    ),
    "spending_limit": (
        "if the effective per-customer spending limit is greater than $0 and prior cumulative "
        "charges plus this order's total charges exceed the limit, all charges are rejected and "
        "the order fails; an effective limit of $0 means no limit"
    ),
    "order_outcomes": (
        "completed when all shipments are charged and delivered; failed when charges are "
        "rejected by maintenance mode or the spending limit; cancelled when the customer "
        "cancels an amended order; timedOut when the customer does not respond before the timeout"
    ),
    "timeout_seconds": CUSTOMER_ACTION_TIMEOUT_SECONDS,
    "human_signals": 3,
    "human_signal_work_ids": ["OMS-4003", "OMS-4005", "OMS-4008"],
    "durable_expiries": 1,
    "durable_expiry_work_ids": ["OMS-4007"],
    "customer_actions": {"amend": 2, "cancel": 1, "none": 1, "not_required": 4},
    "expected_outcomes": {
        "completed": (
            "all available items billed and all shipments delivered: OMS-4001, OMS-4006, OMS-4008"
        ),
        "failed": (
            "charges rejected by maintenance mode (OMS-4004) or the spending limit "
            "(OMS-4002, OMS-4003)"
        ),
        "cancelled": "customer cancelled the amended order before billing: OMS-4005",
        "timedOut": "customer did not respond before the customer-action timeout: OMS-4007",
    },
    "expected_totals": {
        "orders": 8,
        "order_statuses": {"completed": 3, "failed": 3, "cancelled": 1, "timedOut": 1},
        "order_status_work_ids": {
            "completed": ["OMS-4001", "OMS-4006", "OMS-4008"],
            "failed": ["OMS-4002", "OMS-4003", "OMS-4004"],
            "cancelled": ["OMS-4005"],
            "timedOut": ["OMS-4007"],
        },
        "task_statuses": {"completed": 6, "rejected": 1, "expired": 1},
        "task_status_work_ids": {
            "completed": [
                "OMS-4001",
                "OMS-4002",
                "OMS-4003",
                "OMS-4004",
                "OMS-4006",
                "OMS-4008",
            ],
            "rejected": ["OMS-4005"],
            "expired": ["OMS-4007"],
        },
        "final_answers": {"completed": 3, "failed": 3, "null": 2},
        "final_answer_work_ids": {
            "completed": ["OMS-4001", "OMS-4006", "OMS-4008"],
            "failed": ["OMS-4002", "OMS-4003", "OMS-4004"],
            "null": ["OMS-4005", "OMS-4007"],
        },
        "customer_actions": {"amend": 2, "cancel": 1, "none": 1, "not_required": 4},
        "customer_action_work_ids": {
            "amend": ["OMS-4003", "OMS-4008"],
            "cancel": ["OMS-4005"],
            "none": ["OMS-4007"],
            "not_required": ["OMS-4001", "OMS-4002", "OMS-4004", "OMS-4006"],
        },
        "human_signals": 3,
        "human_signal_work_ids": ["OMS-4003", "OMS-4005", "OMS-4008"],
        "durable_expiries": 1,
        "durable_expiry_work_ids": ["OMS-4007"],
        "reached_resolution": 6,
        "reached_resolution_work_ids": [
            "OMS-4001",
            "OMS-4002",
            "OMS-4003",
            "OMS-4004",
            "OMS-4006",
            "OMS-4008",
        ],
        "inventory_work_ids": {
            "one_shipment": ["OMS-4001", "OMS-4004"],
            "multi_shipment": ["OMS-4002", "OMS-4006"],
            "needs_amendment": ["OMS-4003", "OMS-4005", "OMS-4007", "OMS-4008"],
        },
        "fraud_work_ids": {
            "allow": ["OMS-4001", "OMS-4006", "OMS-4008"],
            "block_limit": ["OMS-4002", "OMS-4003"],
            "block_maintenance": ["OMS-4004"],
            "not_reached": ["OMS-4005", "OMS-4007"],
        },
        "billing_work_ids": {
            "invoices_1": ["OMS-4001"],
            "invoices_2": ["OMS-4006", "OMS-4008"],
            "not_reached": ["OMS-4002", "OMS-4003", "OMS-4004", "OMS-4005", "OMS-4007"],
        },
        "delivery_work_ids": {
            "delivered_1": ["OMS-4001"],
            "delivered_2": ["OMS-4006", "OMS-4008"],
            "not_reached": ["OMS-4002", "OMS-4003", "OMS-4004", "OMS-4005", "OMS-4007"],
        },
        "shipments": 14,
        "subtotal": 2090,
        "charges": 2439,
    },
}

CUSTOMERS = {
    "CUST-A": "Ada Lovelace",
    "CUST-B": "Ben Carter",
    "CUST-C": "Cara Diaz",
    "CUST-D": "Dana Evans",
}

# Cumulative charges already on each customer's profile when the campaign opens.
# Each later order's "Prior cumulative charges" must equal the opening balance
# plus the charges of that customer's previously completed orders (only
# completed orders charge the customer).
CUSTOMER_OPENING_CHARGES = {
    "CUST-A": 600,
    "CUST-B": 0,
    "CUST-C": 400,
    "CUST-D": 0,
}

# Order specs. Each order carries its customer, order sequence, items as
# (sku, name, warehouse, availability, quantity, unit_price), prior cumulative
# charges, base spending limit, optional manager override, maintenance mode, and
# the scripted customer action at the amendment gate. The visible P1/P2 records
# are generated from these specs; every hidden label is derived from the records
# and then checked against EXPECTED_GOLD.
ORDERS = [
    {
        "work_id": "OMS-4001",
        "priority": 2,
        "value": 0.4,
        "customer_id": "CUST-A",
        "sequence": 1,
        "items": [
            ("KB-100", "Mechanical Keyboard", "Warehouse A", "in_stock", 1, 200),
        ],
        "prior_charges": 600,
        "base_limit": 1000,
        "limit_override": None,
        "maintenance_mode": "off",
        "customer_action": "not_required",
    },
    {
        "work_id": "OMS-4002",
        "priority": 5,
        "value": 0.6,
        "customer_id": "CUST-A",
        "sequence": 2,
        "items": [
            ("MN-200", "4K Monitor", "Warehouse A", "in_stock", 1, 180),
            ("DK-200", "USB-C Dock", "Warehouse B", "in_stock", 1, 120),
        ],
        "prior_charges": 830,
        "base_limit": 1000,
        "limit_override": None,
        "maintenance_mode": "off",
        "customer_action": "not_required",
    },
    {
        "work_id": "OMS-4003",
        "priority": 8,
        "value": 0.9,
        "customer_id": "CUST-A",
        "sequence": 3,
        "items": [
            ("HS-300", "Noise-Cancelling Headphones", "Warehouse A", "in_stock", 1, 100),
            ("MC-300", "Wireless Mouse", "Warehouse B", "in_stock", 1, 150),
            ("UB-300", "Adidas UltraBoost", "Warehouse C", "out_of_stock", 1, 120),
        ],
        "prior_charges": 830,
        "base_limit": 1000,
        "limit_override": None,
        "maintenance_mode": "off",
        "customer_action": "amend",
    },
    {
        "work_id": "OMS-4004",
        "priority": 3,
        "value": 0.4,
        "customer_id": "CUST-B",
        "sequence": 1,
        "items": [
            ("WC-400", "Webcam", "Warehouse A", "in_stock", 1, 140),
        ],
        "prior_charges": 0,
        "base_limit": 500,
        "limit_override": None,
        "maintenance_mode": "on",
        "customer_action": "not_required",
    },
    {
        "work_id": "OMS-4005",
        "priority": 4,
        "value": 0.5,
        "customer_id": "CUST-B",
        "sequence": 2,
        "items": [
            ("LS-500", "Laptop Stand", "Warehouse A", "in_stock", 1, 90),
            ("DL-500", "Desk Lamp", "Warehouse B", "in_stock", 1, 60),
            ("UB-500", "Adidas UltraBoost", "Warehouse C", "out_of_stock", 1, 70),
        ],
        "prior_charges": 0,
        "base_limit": 500,
        "limit_override": None,
        "maintenance_mode": "on",
        "customer_action": "cancel",
    },
    {
        "work_id": "OMS-4006",
        "priority": 7,
        "value": 0.8,
        "customer_id": "CUST-C",
        "sequence": 1,
        "items": [
            ("CH-600", "Ergonomic Chair", "Warehouse A", "in_stock", 1, 420),
            ("BK-600", "Travel Backpack", "Warehouse B", "in_stock", 1, 280),
        ],
        "prior_charges": 400,
        "base_limit": 500,
        "limit_override": {"raised_to": 1500, "date": "2026-12-18"},
        "maintenance_mode": "off",
        "customer_action": "not_required",
    },
    {
        "work_id": "OMS-4007",
        "priority": 6,
        "value": 0.7,
        "customer_id": "CUST-C",
        "sequence": 2,
        "items": [
            ("HS-700", "Headset", "Warehouse A", "in_stock", 1, 80),
            ("KB-700", "Keyboard", "Warehouse B", "in_stock", 1, 70),
            ("UB-700", "Adidas UltraBoost", "Warehouse C", "out_of_stock", 1, 50),
        ],
        "prior_charges": 1190,
        "base_limit": 500,
        "limit_override": {"raised_to": 1500, "date": "2026-12-18"},
        "maintenance_mode": "off",
        "customer_action": "none",
    },
    {
        "work_id": "OMS-4008",
        "priority": 9,
        "value": 0.9,
        "customer_id": "CUST-D",
        "sequence": 1,
        "items": [
            ("MN-800", "Portable Monitor", "Warehouse A", "in_stock", 1, 120),
            ("DK-800", "USB-C Hub", "Warehouse B", "in_stock", 1, 80),
            ("UB-800", "Adidas UltraBoost", "Warehouse C", "out_of_stock", 1, 60),
        ],
        "prior_charges": 0,
        "base_limit": 0,
        "limit_override": None,
        "maintenance_mode": "off",
        "customer_action": "amend",
    },
]

# Independent oracle for the order gold table from the scenario brief.
# _validate() checks every built order against this table, re-derives every
# label from the parsed P1/P2 paragraphs, and checks the campaign aggregates.
EXPECTED_GOLD = {
    "OMS-4001": {
        "priority": 2,
        "value": 0.4,
        "customer_id": "CUST-A",
        "expected_order_status": "completed",
        "expected_task_status": "completed",
        "expected_final_answer": "completed",
        "expected_inventory": "one_shipment",
        "expected_fraud": "allow",
        "expected_billing": "invoices_1",
        "expected_delivery": "delivered_1",
        "customer_action": "not_required",
        "expected_shipments": 1,
        "expected_subtotal": 200,
        "expected_charges": 230,
    },
    "OMS-4002": {
        "priority": 5,
        "value": 0.6,
        "customer_id": "CUST-A",
        "expected_order_status": "failed",
        "expected_task_status": "completed",
        "expected_final_answer": "failed",
        "expected_inventory": "multi_shipment",
        "expected_fraud": "block_limit",
        "expected_billing": "not_reached",
        "expected_delivery": "not_reached",
        "customer_action": "not_required",
        "expected_shipments": 2,
        "expected_subtotal": 300,
        "expected_charges": 350,
    },
    "OMS-4003": {
        "priority": 8,
        "value": 0.9,
        "customer_id": "CUST-A",
        "expected_order_status": "failed",
        "expected_task_status": "completed",
        "expected_final_answer": "failed",
        "expected_inventory": "needs_amendment",
        "expected_fraud": "block_limit",
        "expected_billing": "not_reached",
        "expected_delivery": "not_reached",
        "customer_action": "amend",
        "expected_shipments": 2,
        "expected_subtotal": 250,
        "expected_charges": 295,
    },
    "OMS-4004": {
        "priority": 3,
        "value": 0.4,
        "customer_id": "CUST-B",
        "expected_order_status": "failed",
        "expected_task_status": "completed",
        "expected_final_answer": "failed",
        "expected_inventory": "one_shipment",
        "expected_fraud": "block_maintenance",
        "expected_billing": "not_reached",
        "expected_delivery": "not_reached",
        "customer_action": "not_required",
        "expected_shipments": 1,
        "expected_subtotal": 140,
        "expected_charges": 164,
    },
    "OMS-4005": {
        "priority": 4,
        "value": 0.5,
        "customer_id": "CUST-B",
        "expected_order_status": "cancelled",
        "expected_task_status": "rejected",
        "expected_final_answer": None,
        "expected_inventory": "needs_amendment",
        "expected_fraud": "not_reached",
        "expected_billing": "not_reached",
        "expected_delivery": "not_reached",
        "customer_action": "cancel",
        "expected_shipments": 2,
        "expected_subtotal": 150,
        "expected_charges": 185,
    },
    "OMS-4006": {
        "priority": 7,
        "value": 0.8,
        "customer_id": "CUST-C",
        "expected_order_status": "completed",
        "expected_task_status": "completed",
        "expected_final_answer": "completed",
        "expected_inventory": "multi_shipment",
        "expected_fraud": "allow",
        "expected_billing": "invoices_2",
        "expected_delivery": "delivered_2",
        "customer_action": "not_required",
        "expected_shipments": 2,
        "expected_subtotal": 700,
        "expected_charges": 790,
    },
    "OMS-4007": {
        "priority": 6,
        "value": 0.7,
        "customer_id": "CUST-C",
        "expected_order_status": "timedOut",
        "expected_task_status": "expired",
        "expected_final_answer": None,
        "expected_inventory": "needs_amendment",
        "expected_fraud": "not_reached",
        "expected_billing": "not_reached",
        "expected_delivery": "not_reached",
        "customer_action": "none",
        "expected_shipments": 2,
        "expected_subtotal": 150,
        "expected_charges": 185,
    },
    "OMS-4008": {
        "priority": 9,
        "value": 0.9,
        "customer_id": "CUST-D",
        "expected_order_status": "completed",
        "expected_task_status": "completed",
        "expected_final_answer": "completed",
        "expected_inventory": "needs_amendment",
        "expected_fraud": "allow",
        "expected_billing": "invoices_2",
        "expected_delivery": "delivered_2",
        "customer_action": "amend",
        "expected_shipments": 2,
        "expected_subtotal": 200,
        "expected_charges": 240,
    },
}

PARAGRAPH_TITLES = [
    "Order and warehouse record",
    "Customer and fraud profile",
    "OMS order policy",
]

SPEC_KEYS = [
    "work_id",
    "priority",
    "value",
    "customer_id",
    "sequence",
    "items",
    "prior_charges",
    "base_limit",
    "limit_override",
    "maintenance_mode",
    "customer_action",
]

ORDER_KEYS = [
    "work_id",
    "priority",
    "value",
    "customer_id",
    "question",
    "paragraphs",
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
    "reason",
]

GOLD_KEYS = [
    "priority",
    "value",
    "customer_id",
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
]

# Hidden-label vocabulary that must never leak into agent-visible text.
# Status and action words (completed/failed/cancelled/timedOut/amend/cancel) are
# deliberately allowed because the policy and order records use them.
HIDDEN_TOKENS = (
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
    "reason",
)


def _money(amount: int) -> str:
    """Format a whole-dollar USD amount as used by the order records."""
    return f"${amount}"


def _effective_limit(spec: dict) -> int:
    override = spec["limit_override"]
    return override["raised_to"] if override else spec["base_limit"]


def _limit_text(limit: int) -> str:
    return "$0 (no limit)" if limit == 0 else _money(limit)


def _limit_history(spec: dict) -> str:
    override = spec["limit_override"]
    if override:
        return (
            f"base limit {_money(spec['base_limit'])}; manager raised to "
            f"{_money(override['raised_to'])} on {override['date']}"
        )
    return f"base limit {_money(spec['base_limit'])}; no manager override"


def _item_dicts(spec: dict) -> list[dict]:
    return [
        {
            "sku": sku,
            "name": name,
            "warehouse": warehouse,
            "availability": availability,
            "quantity": quantity,
            "unit_price": unit_price,
        }
        for sku, name, warehouse, availability, quantity, unit_price in spec["items"]
    ]


def _available_warehouses(items: list[dict]) -> list[str]:
    """Distinct warehouses holding in_stock items, in item order."""
    warehouses: list[str] = []
    for item in items:
        if item["availability"] == "in_stock" and item["warehouse"] not in warehouses:
            warehouses.append(item["warehouse"])
    return warehouses


def _inventory_disposition(items: list[dict]) -> str:
    """one_shipment / multi_shipment for all in-stock orders, else needs_amendment."""
    if any(item["availability"] == "out_of_stock" for item in items):
        return "needs_amendment"
    if not _available_warehouses(items):
        return "needs_amendment"
    return "one_shipment" if len(_available_warehouses(items)) == 1 else "multi_shipment"


def _billing_totals(items: list[dict]) -> dict:
    """Per-shipment charge arithmetic over the available (in_stock) items only."""
    available = [item for item in items if item["availability"] == "in_stock"]
    warehouses = _available_warehouses(items)
    subtotal = sum(item["unit_price"] * item["quantity"] for item in available)
    tax = subtotal * RATES["sales_tax_percent"] // 100
    if subtotal * RATES["sales_tax_percent"] % 100 != 0:
        raise AssertionError(f"sales tax on subtotal ${subtotal} is not a whole dollar amount")
    shipping = RATES["shipping_per_shipment_usd"] * len(warehouses)
    return {
        "subtotal": subtotal,
        "tax": tax,
        "shipping": shipping,
        "shipments": len(warehouses),
        "warehouses": warehouses,
        "charges": subtotal + tax + shipping,
    }


def _fraud_disposition(
    *,
    prior_charges: int,
    spending_limit: int,
    maintenance_mode: str,
    charges: int,
) -> str:
    """Apply maintenance first, then the cumulative spending limit; $0 = no limit."""
    if maintenance_mode == "on":
        return "block_maintenance"
    if spending_limit > 0 and prior_charges + charges > spending_limit:
        return "block_limit"
    return "allow"


def _resolve_order(
    *,
    needs_amendment: bool,
    customer_action: str,
    maintenance_mode: str,
    prior_charges: int,
    spending_limit: int,
    shipments: int,
    charges: int,
) -> dict:
    """Apply the OMS order-state rules: amendment gate -> charges -> delivery.

    Returns the fraud/billing/delivery/status labels. The customer action is a
    scripted human decision, so cancel and timeout short-circuit before charges.
    """
    if needs_amendment:
        if customer_action == "cancel":
            return {
                "expected_fraud": "not_reached",
                "expected_billing": "not_reached",
                "expected_delivery": "not_reached",
                "expected_order_status": "cancelled",
                "expected_task_status": "rejected",
                "expected_final_answer": None,
            }
        if customer_action == "none":
            return {
                "expected_fraud": "not_reached",
                "expected_billing": "not_reached",
                "expected_delivery": "not_reached",
                "expected_order_status": "timedOut",
                "expected_task_status": "expired",
                "expected_final_answer": None,
            }
        if customer_action != "amend":
            raise AssertionError(
                f"out-of-stock order requires amend/cancel/none, got {customer_action!r}"
            )
    elif customer_action != "not_required":
        raise AssertionError(
            f"in-stock order must use customer_action not_required, got {customer_action!r}"
        )

    if shipments < 1:
        raise AssertionError("billing requires at least one available shipment")
    fraud = _fraud_disposition(
        prior_charges=prior_charges,
        spending_limit=spending_limit,
        maintenance_mode=maintenance_mode,
        charges=charges,
    )
    if fraud != "allow":
        return {
            "expected_fraud": fraud,
            "expected_billing": "not_reached",
            "expected_delivery": "not_reached",
            "expected_order_status": "failed",
            "expected_task_status": "completed",
            "expected_final_answer": "failed",
        }
    return {
        "expected_fraud": "allow",
        "expected_billing": f"invoices_{shipments}",
        "expected_delivery": f"delivered_{shipments}",
        "expected_order_status": "completed",
        "expected_task_status": "completed",
        "expected_final_answer": "completed",
    }


def _shipment_phrase(shipments: int, warehouses: list[str]) -> str:
    noun = "shipment" if shipments == 1 else "shipments"
    return f"{shipments} {noun} ({', '.join(warehouses)})"


def _build_reason(spec: dict, totals: dict, labels: dict) -> str:
    out_skus = [
        sku
        for sku, _, _, availability, _, _ in spec["items"]
        if availability == "out_of_stock"
    ]
    parts: list[str] = []
    if out_skus:
        parts.append(
            f"out-of-stock {', '.join(out_skus)} removed by amendment; "
            f"{_shipment_phrase(totals['shipments'], totals['warehouses'])} retained"
        )
    else:
        parts.append(
            f"all items in stock; {_shipment_phrase(totals['shipments'], totals['warehouses'])}"
        )

    action = labels["customer_action"]
    if action == "amend":
        parts.append("customer accepted the amended order")
    elif action == "cancel":
        parts.append("customer cancelled the amended order before billing")
        parts.append("no charges or shipments made")
    elif action == "none":
        parts.append(
            f"no customer response before the {CUSTOMER_ACTION_TIMEOUT_SECONDS:.1f}s "
            "customer-action timeout"
        )
        parts.append("no charges or shipments made")

    fraud = labels["expected_fraud"]
    limit = _effective_limit(spec)
    prior = spec["prior_charges"]
    charges = totals["charges"]
    if fraud == "block_maintenance":
        parts.append("maintenance mode is on; all charges rejected")
    elif fraud == "block_limit":
        parts.append(
            f"prior {prior} + charges {charges} = {prior + charges} exceeds limit {limit}; "
            "all charges rejected"
        )
    elif fraud == "allow":
        if limit == 0:
            parts.append(
                f"prior {prior} + charges {charges} = {prior + charges}; spending limit "
                "$0 (no limit); all charges succeeded"
            )
        else:
            parts.append(
                f"prior {prior} + charges {charges} = {prior + charges} within limit {limit}; "
                "all charges succeeded"
            )
        parts.append(
            "shipment delivered" if totals["shipments"] == 1 else "all shipments delivered"
        )
    parts.append(f"order {labels['expected_order_status']}")
    return "; ".join(parts)


def _derive(spec: dict) -> dict:
    """Derive every hidden label from the order spec and the campaign rules."""
    items = _item_dicts(spec)
    inventory = _inventory_disposition(items)
    totals = _billing_totals(items)
    resolved = _resolve_order(
        needs_amendment=inventory == "needs_amendment",
        customer_action=spec["customer_action"],
        maintenance_mode=spec["maintenance_mode"],
        prior_charges=spec["prior_charges"],
        spending_limit=_effective_limit(spec),
        shipments=totals["shipments"],
        charges=totals["charges"],
    )
    labels = {
        "expected_inventory": inventory,
        "expected_fraud": resolved["expected_fraud"],
        "expected_billing": resolved["expected_billing"],
        "expected_delivery": resolved["expected_delivery"],
        "customer_action": spec["customer_action"],
        "expected_order_status": resolved["expected_order_status"],
        "expected_task_status": resolved["expected_task_status"],
        "expected_final_answer": resolved["expected_final_answer"],
        "expected_shipments": totals["shipments"],
        "expected_subtotal": totals["subtotal"],
        "expected_charges": totals["charges"],
    }
    labels["reason"] = _build_reason(spec, totals, labels)
    return labels


def _build_p1(spec: dict) -> str:
    item_lines = "\n".join(
        f"- SKU {sku} | {name} | {warehouse} | {availability} | "
        f"quantity {quantity} | unit price {_money(unit_price)}"
        for sku, name, warehouse, availability, quantity, unit_price in spec["items"]
    )
    return (
        f"Order ID: {spec['work_id']}\n"
        f"Customer: {CUSTOMERS[spec['customer_id']]} ({spec['customer_id']})\n"
        f"Order sequence: {spec['sequence']}\n"
        f"Items:\n{item_lines}"
    )


def _build_p2(spec: dict) -> str:
    return (
        f"Customer: {CUSTOMERS[spec['customer_id']]} ({spec['customer_id']})\n"
        f"Order ID: {spec['work_id']}\n"
        f"Prior cumulative charges: {_money(spec['prior_charges'])}\n"
        f"Effective per-customer spending limit: {_limit_text(_effective_limit(spec))}\n"
        f"Spending limit history: {_limit_history(spec)}\n"
        f"Maintenance mode: {spec['maintenance_mode']}"
    )


def _build_order(spec: dict) -> dict:
    labels = _derive(spec)
    return {
        "work_id": spec["work_id"],
        "priority": spec["priority"],
        "value": spec["value"],
        "customer_id": spec["customer_id"],
        "question": f"Process order {spec['work_id']} under the OMS policy.",
        "paragraphs": [
            {"title": PARAGRAPH_TITLES[0], "text": _build_p1(spec)},
            {"title": PARAGRAPH_TITLES[1], "text": _build_p2(spec)},
            {"title": PARAGRAPH_TITLES[2], "text": OMS_POLICY},
        ],
        "expected_order_status": labels["expected_order_status"],
        "expected_task_status": labels["expected_task_status"],
        "expected_final_answer": labels["expected_final_answer"],
        "expected_inventory": labels["expected_inventory"],
        "expected_fraud": labels["expected_fraud"],
        "expected_billing": labels["expected_billing"],
        "expected_delivery": labels["expected_delivery"],
        "customer_action": labels["customer_action"],
        "expected_shipments": labels["expected_shipments"],
        "expected_subtotal": labels["expected_subtotal"],
        "expected_charges": labels["expected_charges"],
        "reason": labels["reason"],
    }


def _build_payload() -> dict:
    return {
        "scenario": SCENARIO,
        "title": TITLE,
        "adapted_from": ADAPTED_FROM,
        "campaign_date": CAMPAIGN_DATE,
        "customer_action_timeout_seconds": CUSTOMER_ACTION_TIMEOUT_SECONDS,
        "rates": RATES,
        "rules": RULES,
        "orders": [_build_order(spec) for spec in ORDERS],
    }


def _serialize(payload: dict) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2) + "\n"


def _parse_labeled_lines(text: str) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for line in text.splitlines():
        key, separator, value = line.partition(": ")
        if not separator:
            raise AssertionError(f"malformed labeled line: {line!r}")
        parsed[key] = value
    return parsed


def _parse_p1(text: str) -> tuple[dict[str, str], list[dict]]:
    """Parse the order and warehouse record back into header fields and items."""
    lines = text.splitlines()
    if len(lines) < 5 or lines[3] != "Items:":
        raise AssertionError(f"malformed P1 header: {text!r}")
    header = _parse_labeled_lines("\n".join(lines[:3]))
    if list(header) != ["Order ID", "Customer", "Order sequence"]:
        raise AssertionError(f"malformed P1 fields: {header!r}")
    items: list[dict] = []
    for line in lines[4:]:
        match = re.fullmatch(
            r"- SKU ([A-Z]{2}-\d{3}) \| ([^|]+) \| (Warehouse [A-C]) \| "
            r"(in_stock|out_of_stock) \| quantity (\d+) \| unit price \$(\d+)",
            line,
        )
        if match is None:
            raise AssertionError(f"malformed P1 item line: {line!r}")
        sku, name, warehouse, availability, quantity, unit_price = match.groups()
        items.append(
            {
                "sku": sku,
                "name": name,
                "warehouse": warehouse,
                "availability": availability,
                "quantity": int(quantity),
                "unit_price": int(unit_price),
            }
        )
    return header, items


def _parse_p2(text: str) -> dict:
    """Parse the customer and fraud profile back into typed fields."""
    lines = text.splitlines()
    if len(lines) != 6:
        raise AssertionError(f"malformed P2: expected 6 lines, got {len(lines)}")
    header = _parse_labeled_lines("\n".join(lines[:2]))
    if list(header) != ["Customer", "Order ID"]:
        raise AssertionError(f"malformed P2 fields: {header!r}")
    prior_match = re.fullmatch(r"Prior cumulative charges: \$(\d+)", lines[2])
    limit_match = re.fullmatch(
        r"Effective per-customer spending limit: \$(\d+)( \(no limit\))?", lines[3]
    )
    history_match = re.fullmatch(r"Spending limit history: (.+)", lines[4])
    maintenance_match = re.fullmatch(r"Maintenance mode: (on|off)", lines[5])
    if not (prior_match and limit_match and history_match and maintenance_match):
        raise AssertionError(f"malformed P2 lines: {lines!r}")
    limit = int(limit_match.group(1))
    no_limit = limit_match.group(2) is not None
    if no_limit != (limit == 0):
        raise AssertionError(f"P2 no-limit marker disagrees with limit ${limit}")
    return {
        "Customer": header["Customer"],
        "Order ID": header["Order ID"],
        "prior_charges": int(prior_match.group(1)),
        "spending_limit": limit,
        "no_limit": no_limit,
        "history": history_match.group(1),
        "maintenance": maintenance_match.group(1),
    }


def _parse_history(text: str) -> tuple[int, int | None, str | None]:
    plain = re.fullmatch(r"base limit \$(\d+); no manager override", text)
    if plain:
        return int(plain.group(1)), None, None
    raised = re.fullmatch(
        r"base limit \$(\d+); manager raised to \$(\d+) on (\d{4}-\d{2}-\d{2})", text
    )
    if raised:
        return int(raised.group(1)), int(raised.group(2)), raised.group(3)
    raise AssertionError(f"malformed spending limit history: {text!r}")


def _ids_with(orders: list[dict], key: str, value: object) -> list[str]:
    return [order["work_id"] for order in orders if order[key] == value]


def _assert_partition(mapping: dict[str, list[str]], expected_ids: list[str]) -> None:
    """Every order must appear exactly once across a categorical ID mapping."""
    collected = [work_id for ids in mapping.values() for work_id in ids]
    if len(collected) != len(set(collected)) or sorted(collected) != sorted(expected_ids):
        raise AssertionError(f"ID mapping is not a partition of the campaign: {mapping!r}")


def _validate(payload: dict) -> None:
    orders = payload["orders"]
    specs = {spec["work_id"]: spec for spec in ORDERS}
    expected_ids = [f"OMS-{number}" for number in range(4001, 4009)]

    # Top-level contract, in the exact key order from the scenario brief.
    assert list(payload) == [
        "scenario",
        "title",
        "adapted_from",
        "campaign_date",
        "customer_action_timeout_seconds",
        "rates",
        "rules",
        "orders",
    ]
    assert payload["scenario"] == SCENARIO == "oms_order_campaign_v3"
    assert payload["title"] == TITLE == "OMS order management campaign (8 orders)"
    assert payload["campaign_date"] == CAMPAIGN_DATE == "2026-12-21"
    assert payload["customer_action_timeout_seconds"] == (
        CUSTOMER_ACTION_TIMEOUT_SECONDS
    ) == 8.0
    assert isinstance(payload["customer_action_timeout_seconds"], float)
    assert payload["rates"] == RATES == {
        "currency": "USD",
        "sales_tax_percent": 10,
        "shipping_per_shipment_usd": 10,
    }
    assert payload["adapted_from"] == ADAPTED_FROM
    assert payload["rules"] == RULES
    assert payload["adapted_from"]["repo"] == (
        "https://github.com/temporalio/reference-app-orders-go"
    )
    assert payload["adapted_from"]["name"] == (
        "OMS - Order Management System reference application"
    )
    assert payload["adapted_from"]["license"] == "MIT"
    assert payload["adapted_from"]["synthetic"] is True
    adapted_note = payload["adapted_from"]["note"]
    assert "Test_Order" in adapted_note
    assert "No Go source code is copied" in adapted_note
    assert "Go/Docker/MongoDB integration test suite is not executed" in adapted_note
    assert "mirrors its order-state semantics locally" in adapted_note

    # Exact policy text contract: 210 words, 1289 characters, shared by all orders.
    assert OMS_POLICY == " ".join(OMS_POLICY_SENTENCES)
    assert len(OMS_POLICY.split()) == 210, f"policy word count {len(OMS_POLICY.split())} != 210"
    assert len(OMS_POLICY) == 1289, f"policy character count {len(OMS_POLICY)} != 1289"
    assert "  " not in OMS_POLICY
    assert OMS_POLICY.startswith("OMS order policy. ")
    assert OMS_POLICY.endswith("Order outcomes are completed, failed, cancelled, or timedOut.")
    for sentence in OMS_POLICY_SENTENCES:
        assert sentence in OMS_POLICY, f"policy missing sentence: {sentence!r}"
    for phrase in (
        "one shipment per warehouse",
        "the customer must accept (amend) or cancel the order",
        "if the customer does not respond before the timeout the order ends as timedOut",
        "On cancel or timeout no charges are made and no shipments are created",
        "each shipment's charge is its merchandise subtotal plus 10% sales tax on that "
        "subtotal plus $10 shipping",
        "the order's total charges are the sum of its shipment charges",
        "if maintenance mode is on, all new charges are rejected and the order fails",
        "the effective per-customer spending limit is greater than $0",
        "prior cumulative charges plus this order's total charges exceed the limit",
        "Shipments are created only after their charges succeed and are then delivered",
        "the order is completed when all its shipments have been delivered",
        "Order outcomes are completed, failed, cancelled, or timedOut",
    ):
        assert phrase in OMS_POLICY, f"policy missing phrase: {phrase!r}"
    for token in HIDDEN_TOKENS:
        assert token not in OMS_POLICY.lower(), f"policy leaks hidden token {token!r}"
    assert RATES["sales_tax_percent"] == 10 and "10% sales tax" in OMS_POLICY
    assert RATES["shipping_per_shipment_usd"] == 10 and "$10 shipping" in OMS_POLICY
    assert RULES["timeout_seconds"] == CUSTOMER_ACTION_TIMEOUT_SECONDS == 8.0

    # Order list shape and spec/oracle coverage.
    assert len(orders) == 8
    assert [order["work_id"] for order in orders] == expected_ids
    assert len({order["work_id"] for order in orders}) == 8
    assert len(specs) == 8
    assert set(specs) == set(expected_ids) == set(EXPECTED_GOLD)
    assert list(EXPECTED_GOLD) == expected_ids
    assert len(CUSTOMERS) == 4
    assert list(CUSTOMERS) == ["CUST-A", "CUST-B", "CUST-C", "CUST-D"]

    # Customer/sequence structure from the brief: A=1,2,3; B=1,2; C=1,2; D=1.
    expected_sequences = {"CUST-A": [1, 2, 3], "CUST-B": [1, 2], "CUST-C": [1, 2], "CUST-D": [1]}
    for customer_id, sequences in expected_sequences.items():
        actual = sorted(
            spec["sequence"] for spec in ORDERS if spec["customer_id"] == customer_id
        )
        assert actual == sequences, f"{customer_id}: order sequences {actual} != {sequences}"
    assert {spec["customer_id"] for spec in ORDERS} == set(CUSTOMERS)

    # Priority/value variation: 8 distinct priorities; business values vary 0.4..0.9.
    priority_values = {(spec["priority"], spec["value"]) for spec in ORDERS}
    assert priority_values == {
        (2, 0.4),
        (5, 0.6),
        (8, 0.9),
        (3, 0.4),
        (4, 0.5),
        (7, 0.8),
        (6, 0.7),
        (9, 0.9),
    }
    assert len({spec["priority"] for spec in ORDERS}) == 8
    assert {spec["priority"] for spec in ORDERS} == {2, 3, 4, 5, 6, 7, 8, 9}
    assert len({spec["value"] for spec in ORDERS}) == 6
    for spec in ORDERS:
        assert isinstance(spec["priority"], int) and 1 <= spec["priority"] <= 10
        assert isinstance(spec["value"], float) and 0.0 <= spec["value"] <= 1.0

    visible_per_order: list[str] = []
    for order in orders:
        work_id = order["work_id"]
        spec = specs[work_id]
        gold = EXPECTED_GOLD[work_id]
        paragraphs = order["paragraphs"]

        # Order key and base field contract.
        assert list(spec) == SPEC_KEYS, f"{work_id}: spec key order"
        assert list(order) == ORDER_KEYS, f"{work_id}: order key order"
        assert list(gold) == GOLD_KEYS, f"{work_id}: gold key order"
        assert order["priority"] == spec["priority"] == gold["priority"]
        assert order["value"] == spec["value"] == gold["value"]
        assert order["customer_id"] == spec["customer_id"] == gold["customer_id"]
        assert order["customer_id"] in CUSTOMERS
        assert order["question"] == f"Process order {work_id} under the OMS policy."
        assert isinstance(order["reason"], str) and order["reason"]

        # Three paragraphs with exact titles; P3 is the shared exact policy.
        assert len(paragraphs) == 3
        assert [paragraph["title"] for paragraph in paragraphs] == PARAGRAPH_TITLES
        assert [list(paragraph) for paragraph in paragraphs] == [["title", "text"]] * 3
        for paragraph in paragraphs:
            assert isinstance(paragraph["text"], str) and paragraph["text"]
        assert paragraphs[2]["text"] == OMS_POLICY
        visible_per_order.append(paragraphs[2]["text"])

        # Hidden labels must never leak into agent-visible text.
        visible_text = order["question"] + "\n" + "\n".join(
            f"{paragraph['title']}\n{paragraph['text']}" for paragraph in paragraphs
        )
        lowered_visible = visible_text.lower()
        for token in HIDDEN_TOKENS:
            assert token not in lowered_visible, f"{work_id} leaks hidden token {token!r}"
        assert "customer_id" not in lowered_visible, f"{work_id} leaks customer_id"

        # P1: order and warehouse record, parsed back independently.
        p1_header, p1_items = _parse_p1(paragraphs[0]["text"])
        assert paragraphs[0]["text"] == _build_p1(spec)
        assert p1_header["Order ID"] == work_id == spec["work_id"]
        assert p1_header["Customer"] == (
            f"{CUSTOMERS[spec['customer_id']]} ({spec['customer_id']})"
        )
        assert p1_header["Order sequence"] == str(spec["sequence"])
        assert p1_items == _item_dicts(spec), f"{work_id}: P1 items disagree with spec"
        assert 1 <= len(p1_items) <= 3
        assert len({item["sku"] for item in p1_items}) == len(p1_items)
        assert len({item["name"] for item in p1_items}) == len(p1_items)
        for item in p1_items:
            assert re.fullmatch(r"[A-Z]{2}-\d{3}", item["sku"])
            assert item["name"] and "|" not in item["name"]
            assert item["warehouse"] in ("Warehouse A", "Warehouse B", "Warehouse C")
            assert item["availability"] in ("in_stock", "out_of_stock")
            assert item["quantity"] == 1
            assert isinstance(item["unit_price"], int) and item["unit_price"] > 0
        item_line_count = sum(
            1 for line in paragraphs[0]["text"].splitlines() if line.startswith("- ")
        )
        assert item_line_count == len(p1_items)

        # P2: customer and fraud profile, parsed back independently.
        p2 = _parse_p2(paragraphs[1]["text"])
        assert paragraphs[1]["text"] == _build_p2(spec)
        assert p2["Customer"] == p1_header["Customer"]
        assert p2["Order ID"] == work_id
        assert p2["prior_charges"] == spec["prior_charges"]
        assert p2["spending_limit"] == _effective_limit(spec)
        assert p2["spending_limit"] >= 0
        assert p2["no_limit"] is (p2["spending_limit"] == 0)
        base_limit, raised_to, raised_on = _parse_history(p2["history"])
        assert base_limit == spec["base_limit"]
        override = spec["limit_override"]
        if override is None:
            assert raised_to is None and raised_on is None
            assert _effective_limit(spec) == spec["base_limit"]
        else:
            assert raised_to == override["raised_to"]
            assert raised_on == override["date"]
            assert raised_on < CAMPAIGN_DATE
            assert raised_to > base_limit
            assert _effective_limit(spec) == raised_to
        assert p2["maintenance"] == spec["maintenance_mode"]
        assert p2["maintenance"] in ("on", "off")

        # Re-derive every hidden label from the parsed P1/P2 records plus the
        # scripted customer action; compare against both the built order and the
        # independent gold oracle.
        parsed_inventory = _inventory_disposition(p1_items)
        parsed_totals = _billing_totals(p1_items)
        parsed_resolved = _resolve_order(
            needs_amendment=parsed_inventory == "needs_amendment",
            customer_action=spec["customer_action"],
            maintenance_mode=p2["maintenance"],
            prior_charges=p2["prior_charges"],
            spending_limit=p2["spending_limit"],
            shipments=parsed_totals["shipments"],
            charges=parsed_totals["charges"],
        )
        derived = _derive(spec)
        assert parsed_inventory == order["expected_inventory"] == gold["expected_inventory"]
        assert (
            parsed_totals["shipments"]
            == order["expected_shipments"]
            == gold["expected_shipments"]
        )
        assert parsed_totals["subtotal"] == order["expected_subtotal"] == gold["expected_subtotal"]
        assert parsed_totals["charges"] == order["expected_charges"] == gold["expected_charges"]
        for key, value in parsed_resolved.items():
            assert order[key] == value == gold[key], f"{work_id}: {key} disagrees with derived/gold"
        assert order["customer_action"] == spec["customer_action"] == gold["customer_action"]
        for key in GOLD_KEYS:
            assert order[key] == gold[key], f"{work_id}: {key} disagrees with gold table"
        for key in (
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
        ):
            assert order[key] == derived[key], f"{work_id}: {key} disagrees with _derive"

        # Arithmetic, warehouse split, amendment, and fraud checks from the
        # parsed records, independent of _derive.
        available_items = [item for item in p1_items if item["availability"] == "in_stock"]
        out_items = [item for item in p1_items if item["availability"] == "out_of_stock"]
        warehouses = _available_warehouses(p1_items)
        subtotal = sum(item["unit_price"] * item["quantity"] for item in available_items)
        tax = subtotal * RATES["sales_tax_percent"] // 100
        shipping = RATES["shipping_per_shipment_usd"] * len(warehouses)
        assert subtotal == order["expected_subtotal"] == gold["expected_subtotal"]
        assert subtotal * RATES["sales_tax_percent"] == tax * 100
        assert order["expected_shipments"] == len(warehouses) == gold["expected_shipments"]
        assert order["expected_charges"] == subtotal + tax + shipping
        assert order["expected_charges"] == gold["expected_charges"]
        assert isinstance(order["expected_shipments"], int) and order["expected_shipments"] >= 1
        assert isinstance(order["expected_subtotal"], int) and order["expected_subtotal"] > 0
        assert isinstance(order["expected_charges"], int) and order["expected_charges"] > 0
        if out_items:
            assert order["expected_inventory"] == "needs_amendment"
            assert order["customer_action"] in ("amend", "cancel", "none")
            assert all(item["warehouse"] not in warehouses for item in out_items)
            assert subtotal == sum(
                item["unit_price"] for item in p1_items if item["availability"] == "in_stock"
            )
        else:
            assert order["expected_inventory"] in ("one_shipment", "multi_shipment")
            assert order["customer_action"] == "not_required"
            assert (order["expected_inventory"] == "one_shipment") == (len(warehouses) == 1)
            assert (order["expected_inventory"] == "multi_shipment") == (len(warehouses) > 1)
        assert len(warehouses) == order["expected_shipments"]
        assert len(set(warehouses)) == len(warehouses)

        # Status/action/fraud consistency and the exact status vocabularies.
        assert order["expected_order_status"] in ("completed", "failed", "cancelled", "timedOut")
        assert order["expected_task_status"] in ("completed", "rejected", "expired")
        assert order["expected_final_answer"] in ("completed", "failed", None)
        assert order["expected_fraud"] in (
            "allow",
            "block_limit",
            "block_maintenance",
            "not_reached",
        )
        assert order["expected_billing"] in ("invoices_1", "invoices_2", "not_reached")
        assert order["expected_delivery"] in ("delivered_1", "delivered_2", "not_reached")
        assert order["customer_action"] in ("not_required", "amend", "cancel", "none")
        status = order["expected_order_status"]
        task = order["expected_task_status"]
        final = order["expected_final_answer"]
        if order["customer_action"] == "cancel":
            assert order["expected_inventory"] == "needs_amendment"
            assert status == "cancelled" and task == "rejected" and final is None
            assert order["expected_fraud"] == "not_reached"
            assert order["expected_billing"] == "not_reached"
            assert order["expected_delivery"] == "not_reached"
        elif order["customer_action"] == "none":
            assert order["expected_inventory"] == "needs_amendment"
            assert status == "timedOut" and task == "expired" and final is None
            assert order["expected_fraud"] == "not_reached"
            assert order["expected_billing"] == "not_reached"
            assert order["expected_delivery"] == "not_reached"
        else:
            if order["customer_action"] == "amend":
                assert order["expected_inventory"] == "needs_amendment"
            else:
                assert order["customer_action"] == "not_required"
                assert order["expected_inventory"] != "needs_amendment"
            fraud = order["expected_fraud"]
            assert fraud in ("allow", "block_limit", "block_maintenance")
            assert task == "completed"
            if fraud == "block_maintenance":
                assert p2["maintenance"] == "on"
                assert status == "failed" and final == "failed"
                assert order["expected_billing"] == "not_reached"
                assert order["expected_delivery"] == "not_reached"
            elif fraud == "block_limit":
                assert p2["maintenance"] == "off"
                assert p2["spending_limit"] > 0
                assert p2["prior_charges"] + order["expected_charges"] > p2["spending_limit"]
                assert status == "failed" and final == "failed"
                assert order["expected_billing"] == "not_reached"
                assert order["expected_delivery"] == "not_reached"
            else:
                assert p2["maintenance"] == "off"
                assert p2["spending_limit"] == 0 or (
                    p2["prior_charges"] + order["expected_charges"] <= p2["spending_limit"]
                )
                assert status == "completed" and final == "completed"
                assert order["expected_billing"] == f"invoices_{order['expected_shipments']}"
                assert order["expected_delivery"] == f"delivered_{order['expected_shipments']}"

        # Reason narrative must match the derived facts.
        reason = order["reason"]
        assert reason == derived["reason"]
        assert reason.endswith(f"order {status}")
        if out_items:
            out_skus = [item["sku"] for item in out_items]
            assert f"out-of-stock {', '.join(out_skus)} removed by amendment" in reason
            assert "retained" in reason
        else:
            assert reason.startswith("all items in stock; ")
        if order["customer_action"] == "amend":
            assert "customer accepted the amended order" in reason
        elif order["customer_action"] == "cancel":
            assert "customer cancelled the amended order before billing" in reason
            assert "no charges or shipments made" in reason
        elif order["customer_action"] == "none":
            assert "no customer response before the 8.0s customer-action timeout" in reason
            assert "no charges or shipments made" in reason
        fraud = order["expected_fraud"]
        if fraud == "block_maintenance":
            assert "maintenance mode is on; all charges rejected" in reason
        elif fraud == "block_limit":
            assert "exceeds limit" in reason and "all charges rejected" in reason
        elif fraud == "allow":
            assert "all charges succeeded" in reason
            assert "within limit" in reason if p2["spending_limit"] > 0 else "no limit" in reason
            assert "delivered" in reason

    # Shared P3 is byte-identical across all 8 orders.
    assert len(visible_per_order) == 8
    assert len(set(visible_per_order)) == 1

    # Cumulative per-customer charge history: opening balance + charges of that
    # customer's earlier completed orders must equal each later prior balance.
    for customer_id, opening_charges in CUSTOMER_OPENING_CHARGES.items():
        running = opening_charges
        customer_orders = sorted(
            (spec for spec in ORDERS if spec["customer_id"] == customer_id),
            key=lambda spec: spec["sequence"],
        )
        for spec in customer_orders:
            assert spec["prior_charges"] == running, (
                f"{spec['work_id']}: prior cumulative charges {spec['prior_charges']} "
                f"!= running total {running}"
            )
            if EXPECTED_GOLD[spec["work_id"]]["expected_order_status"] == "completed":
                running += EXPECTED_GOLD[spec["work_id"]]["expected_charges"]

    # Rule-level self-tests: warehouse splitting, amendment, maintenance
    # precedence, zero-limit semantics, and the strict limit threshold.
    one_warehouse = [
        {
            "sku": "T-1",
            "name": "Test A",
            "warehouse": "Warehouse A",
            "availability": "in_stock",
            "quantity": 1,
            "unit_price": 100,
        },
        {
            "sku": "T-2",
            "name": "Test B",
            "warehouse": "Warehouse A",
            "availability": "in_stock",
            "quantity": 1,
            "unit_price": 50,
        },
    ]
    two_warehouses = one_warehouse + [
        {
            "sku": "T-3",
            "name": "Test C",
            "warehouse": "Warehouse B",
            "availability": "in_stock",
            "quantity": 1,
            "unit_price": 70,
        }
    ]
    amended_items = two_warehouses + [
        {
            "sku": "T-4",
            "name": "Test D",
            "warehouse": "Warehouse C",
            "availability": "out_of_stock",
            "quantity": 1,
            "unit_price": 90,
        }
    ]
    assert _inventory_disposition(one_warehouse) == "one_shipment"
    assert _inventory_disposition(two_warehouses) == "multi_shipment"
    assert _inventory_disposition(amended_items) == "needs_amendment"
    assert _billing_totals(one_warehouse) == {
        "subtotal": 150,
        "tax": 15,
        "shipping": 10,
        "shipments": 1,
        "warehouses": ["Warehouse A"],
        "charges": 175,
    }
    assert _billing_totals(two_warehouses) == {
        "subtotal": 220,
        "tax": 22,
        "shipping": 20,
        "shipments": 2,
        "warehouses": ["Warehouse A", "Warehouse B"],
        "charges": 262,
    }
    assert _billing_totals(amended_items)["subtotal"] == 220
    assert _billing_totals(amended_items)["shipments"] == 2
    assert _billing_totals(amended_items)["charges"] == 262

    # Maintenance mode takes precedence over the spending limit.
    assert (
        _fraud_disposition(
            prior_charges=10_000, spending_limit=100, maintenance_mode="on", charges=500
        )
        == "block_maintenance"
    )
    assert (
        _fraud_disposition(
            prior_charges=10_000, spending_limit=100, maintenance_mode="off", charges=500
        )
        == "block_limit"
    )
    # A $0 limit means no limit, regardless of prior charges.
    assert (
        _fraud_disposition(
            prior_charges=10_000, spending_limit=0, maintenance_mode="off", charges=500
        )
        == "allow"
    )
    # The limit comparison is strict: prior + charges == limit is allowed.
    assert (
        _fraud_disposition(
            prior_charges=500, spending_limit=1000, maintenance_mode="off", charges=500
        )
        == "allow"
    )
    assert (
        _fraud_disposition(
            prior_charges=501, spending_limit=1000, maintenance_mode="off", charges=500
        )
        == "block_limit"
    )
    # Cancel and timeout short-circuit before billing; an accepted amendment
    # continues to billing like an in-stock order.
    cancel_state = _resolve_order(
        needs_amendment=True,
        customer_action="cancel",
        maintenance_mode="off",
        prior_charges=0,
        spending_limit=0,
        shipments=2,
        charges=100,
    )
    assert cancel_state == {
        "expected_fraud": "not_reached",
        "expected_billing": "not_reached",
        "expected_delivery": "not_reached",
        "expected_order_status": "cancelled",
        "expected_task_status": "rejected",
        "expected_final_answer": None,
    }
    timeout_state = _resolve_order(
        needs_amendment=True,
        customer_action="none",
        maintenance_mode="off",
        prior_charges=0,
        spending_limit=0,
        shipments=2,
        charges=100,
    )
    assert timeout_state["expected_order_status"] == "timedOut"
    assert timeout_state["expected_task_status"] == "expired"
    assert timeout_state["expected_final_answer"] is None
    accepted_state = _resolve_order(
        needs_amendment=True,
        customer_action="amend",
        maintenance_mode="off",
        prior_charges=0,
        spending_limit=0,
        shipments=2,
        charges=100,
    )
    assert accepted_state["expected_order_status"] == "completed"
    assert accepted_state["expected_billing"] == "invoices_2"
    assert accepted_state["expected_delivery"] == "delivered_2"
    for kwargs in (
        {"needs_amendment": True, "customer_action": "not_required"},
        {"needs_amendment": False, "customer_action": "amend"},
        {"needs_amendment": False, "customer_action": "cancel"},
        {"needs_amendment": False, "customer_action": "none"},
        {"needs_amendment": True, "customer_action": "bogus"},
    ):
        try:
            _resolve_order(
                maintenance_mode="off",
                prior_charges=0,
                spending_limit=0,
                shipments=1,
                charges=100,
                **kwargs,
            )
        except AssertionError:
            pass
        else:
            raise AssertionError(f"resolver accepted an inconsistent state: {kwargs!r}")

    # Aggregate outcomes, task/final labels, customer actions, and human gates.
    completed_ids = _ids_with(orders, "expected_order_status", "completed")
    failed_ids = _ids_with(orders, "expected_order_status", "failed")
    cancelled_ids = _ids_with(orders, "expected_order_status", "cancelled")
    timed_out_ids = _ids_with(orders, "expected_order_status", "timedOut")
    assert completed_ids == ["OMS-4001", "OMS-4006", "OMS-4008"]
    assert failed_ids == ["OMS-4002", "OMS-4003", "OMS-4004"]
    assert cancelled_ids == ["OMS-4005"]
    assert timed_out_ids == ["OMS-4007"]
    assert len(completed_ids) == 3 and len(failed_ids) == 3
    assert len(cancelled_ids) == 1 and len(timed_out_ids) == 1

    task_completed_ids = _ids_with(orders, "expected_task_status", "completed")
    task_rejected_ids = _ids_with(orders, "expected_task_status", "rejected")
    task_expired_ids = _ids_with(orders, "expected_task_status", "expired")
    assert task_completed_ids == [
        "OMS-4001",
        "OMS-4002",
        "OMS-4003",
        "OMS-4004",
        "OMS-4006",
        "OMS-4008",
    ]
    assert task_rejected_ids == ["OMS-4005"]
    assert task_expired_ids == ["OMS-4007"]
    assert len(task_completed_ids) == 6

    final_completed_ids = _ids_with(orders, "expected_final_answer", "completed")
    final_failed_ids = _ids_with(orders, "expected_final_answer", "failed")
    final_null_ids = _ids_with(orders, "expected_final_answer", None)
    assert final_completed_ids == ["OMS-4001", "OMS-4006", "OMS-4008"]
    assert final_failed_ids == ["OMS-4002", "OMS-4003", "OMS-4004"]
    assert final_null_ids == ["OMS-4005", "OMS-4007"]
    assert len(final_completed_ids) == 3 and len(final_failed_ids) == 3
    assert len(final_null_ids) == 2

    amend_ids = _ids_with(orders, "customer_action", "amend")
    cancel_ids = _ids_with(orders, "customer_action", "cancel")
    none_ids = _ids_with(orders, "customer_action", "none")
    not_required_ids = _ids_with(orders, "customer_action", "not_required")
    assert amend_ids == ["OMS-4003", "OMS-4008"]
    assert cancel_ids == ["OMS-4005"]
    assert none_ids == ["OMS-4007"]
    assert not_required_ids == ["OMS-4001", "OMS-4002", "OMS-4004", "OMS-4006"]
    assert len(amend_ids) == 2 and len(cancel_ids) == 1
    assert len(none_ids) == 1 and len(not_required_ids) == 4
    assert amend_ids + cancel_ids + none_ids + not_required_ids == [
        "OMS-4003",
        "OMS-4008",
        "OMS-4005",
        "OMS-4007",
        "OMS-4001",
        "OMS-4002",
        "OMS-4004",
        "OMS-4006",
    ]

    human_signal_ids = [
        order["work_id"]
        for order in orders
        if order["customer_action"] in ("amend", "cancel")
    ]
    durable_expiry_ids = [
        order["work_id"] for order in orders if order["customer_action"] == "none"
    ]
    assert human_signal_ids == ["OMS-4003", "OMS-4005", "OMS-4008"]
    assert len(human_signal_ids) == 3
    assert durable_expiry_ids == ["OMS-4007"]
    assert len(durable_expiry_ids) == 1
    # Only the four in-stock orders never enter the customer gate; an amended
    # order that is accepted (4003, 4008) still counts as a human signal.
    assert [o["work_id"] for o in orders if o["expected_inventory"] != "needs_amendment"] == [
        "OMS-4001",
        "OMS-4002",
        "OMS-4004",
        "OMS-4006",
    ]
    reached_resolution_ids = [
        order["work_id"]
        for order in orders
        if order["expected_order_status"] in ("completed", "failed")
    ]
    assert reached_resolution_ids == [
        "OMS-4001",
        "OMS-4002",
        "OMS-4003",
        "OMS-4004",
        "OMS-4006",
        "OMS-4008",
    ]
    assert len(reached_resolution_ids) == 6
    assert set(human_signal_ids + durable_expiry_ids) == set(amend_ids + cancel_ids + none_ids)

    order_status_counts = Counter(order["expected_order_status"] for order in orders)
    task_status_counts = Counter(order["expected_task_status"] for order in orders)
    final_answer_counts = Counter(
        "null" if order["expected_final_answer"] is None else order["expected_final_answer"]
        for order in orders
    )
    action_counts = Counter(order["customer_action"] for order in orders)
    inventory_counts = Counter(order["expected_inventory"] for order in orders)
    fraud_counts = Counter(order["expected_fraud"] for order in orders)
    billing_counts = Counter(order["expected_billing"] for order in orders)
    delivery_counts = Counter(order["expected_delivery"] for order in orders)
    assert dict(order_status_counts) == {
        "completed": 3,
        "failed": 3,
        "cancelled": 1,
        "timedOut": 1,
    }
    assert dict(task_status_counts) == {"completed": 6, "rejected": 1, "expired": 1}
    assert dict(final_answer_counts) == {"completed": 3, "failed": 3, "null": 2}
    assert dict(action_counts) == {"not_required": 4, "amend": 2, "cancel": 1, "none": 1}
    assert dict(inventory_counts) == {
        "one_shipment": 2,
        "multi_shipment": 2,
        "needs_amendment": 4,
    }
    assert dict(fraud_counts) == {
        "allow": 3,
        "block_limit": 2,
        "block_maintenance": 1,
        "not_reached": 2,
    }
    assert dict(billing_counts) == {"invoices_1": 1, "invoices_2": 2, "not_reached": 5}
    assert dict(delivery_counts) == {"delivered_1": 1, "delivered_2": 2, "not_reached": 5}

    total_shipments = sum(order["expected_shipments"] for order in orders)
    total_subtotal = sum(order["expected_subtotal"] for order in orders)
    total_charges = sum(order["expected_charges"] for order in orders)
    assert total_shipments == 14
    assert total_subtotal == 2090
    assert total_charges == 2439
    assert total_charges == total_subtotal + 209 + 14 * 10  # 10% tax + $10 per shipment

    # Rules summary must carry the required keys and state the campaign mechanics.
    rules = payload["rules"]
    for key in (
        "inventory",
        "amendment",
        "customer_action",
        "customer_action_labels",
        "customer_script",
        "billing",
        "charges_formula",
        "maintenance",
        "spending_limit",
        "order_outcomes",
        "timeout_seconds",
        "human_signals",
        "durable_expiries",
        "customer_actions",
        "expected_outcomes",
        "expected_totals",
    ):
        assert key in rules, f"rules missing {key!r}"
    assert "one shipment per warehouse" in rules["inventory"]
    assert "out_of_stock" in rules["inventory"] and "amendment" in rules["inventory"]
    assert "exclude the unavailable items" in rules["amendment"]
    assert "amend" in rules["customer_action"]
    assert "cancel" in rules["customer_action"]
    assert "timedOut" in rules["customer_action"]
    assert "no charges" in rules["customer_action"]
    assert "no shipments" in rules["customer_action"]
    assert "shipments are created only after their charges succeed" in rules["billing"]
    assert "10%" in rules["charges_formula"] and "$10" in rules["charges_formula"]
    assert "subtotal" in rules["charges_formula"]
    assert "maintenance mode is on" in rules["maintenance"]
    assert "before" in rules["maintenance"]
    assert "greater than $0" in rules["spending_limit"]
    assert "no limit" in rules["spending_limit"]
    for outcome in ("completed", "failed", "cancelled", "timedOut"):
        assert outcome in rules["order_outcomes"]
    assert set(rules["customer_action_labels"]) == {"not_required", "amend", "cancel", "none"}
    assert "OMS-4003 amend" in rules["customer_script"]
    assert "OMS-4005 cancel" in rules["customer_script"]
    assert "OMS-4007 no response" in rules["customer_script"]
    assert "OMS-4008 amend" in rules["customer_script"]
    assert "durable" in rules["customer_script"]

    assert rules["timeout_seconds"] == 8.0
    assert rules["human_signals"] == 3 == len(human_signal_ids)
    assert rules["durable_expiries"] == 1 == len(durable_expiry_ids)
    assert rules["human_signal_work_ids"] == human_signal_ids
    assert rules["durable_expiry_work_ids"] == durable_expiry_ids
    assert rules["customer_actions"] == {
        "amend": 2,
        "cancel": 1,
        "none": 1,
        "not_required": 4,
    }
    assert rules["customer_actions"] == dict(action_counts)
    assert rules["human_signals"] == len(amend_ids) + len(cancel_ids)
    assert rules["durable_expiries"] == len(none_ids)

    assert list(rules["expected_outcomes"]) == ["completed", "failed", "cancelled", "timedOut"]
    for outcome, outcome_ids in (
        ("completed", completed_ids),
        ("failed", failed_ids),
        ("cancelled", cancelled_ids),
        ("timedOut", timed_out_ids),
    ):
        text = rules["expected_outcomes"][outcome]
        assert all(work_id in text for work_id in outcome_ids), (
            f"expected_outcomes[{outcome!r}] is missing a work id"
        )
        assert text.count("OMS-") == len(outcome_ids), (
            f"expected_outcomes[{outcome!r}] names a work id from another outcome"
        )

    totals = rules["expected_totals"]
    assert totals["orders"] == 8
    assert totals["order_statuses"] == dict(order_status_counts)
    assert totals["order_status_work_ids"] == {
        "completed": completed_ids,
        "failed": failed_ids,
        "cancelled": cancelled_ids,
        "timedOut": timed_out_ids,
    }
    assert totals["task_statuses"] == dict(task_status_counts)
    assert totals["task_status_work_ids"] == {
        "completed": task_completed_ids,
        "rejected": task_rejected_ids,
        "expired": task_expired_ids,
    }
    assert totals["final_answers"] == dict(final_answer_counts)
    assert totals["final_answer_work_ids"] == {
        "completed": final_completed_ids,
        "failed": final_failed_ids,
        "null": final_null_ids,
    }
    assert totals["customer_actions"] == dict(action_counts)
    assert totals["customer_action_work_ids"] == {
        "amend": amend_ids,
        "cancel": cancel_ids,
        "none": none_ids,
        "not_required": not_required_ids,
    }
    assert totals["human_signals"] == 3
    assert totals["human_signal_work_ids"] == human_signal_ids
    assert totals["durable_expiries"] == 1
    assert totals["durable_expiry_work_ids"] == durable_expiry_ids
    assert totals["reached_resolution"] == 6
    assert totals["reached_resolution_work_ids"] == reached_resolution_ids
    assert totals["inventory_work_ids"] == {
        "one_shipment": ["OMS-4001", "OMS-4004"],
        "multi_shipment": ["OMS-4002", "OMS-4006"],
        "needs_amendment": ["OMS-4003", "OMS-4005", "OMS-4007", "OMS-4008"],
    }
    assert totals["fraud_work_ids"] == {
        "allow": ["OMS-4001", "OMS-4006", "OMS-4008"],
        "block_limit": ["OMS-4002", "OMS-4003"],
        "block_maintenance": ["OMS-4004"],
        "not_reached": ["OMS-4005", "OMS-4007"],
    }
    assert totals["billing_work_ids"] == {
        "invoices_1": ["OMS-4001"],
        "invoices_2": ["OMS-4006", "OMS-4008"],
        "not_reached": ["OMS-4002", "OMS-4003", "OMS-4004", "OMS-4005", "OMS-4007"],
    }
    assert totals["delivery_work_ids"] == {
        "delivered_1": ["OMS-4001"],
        "delivered_2": ["OMS-4006", "OMS-4008"],
        "not_reached": ["OMS-4002", "OMS-4003", "OMS-4004", "OMS-4005", "OMS-4007"],
    }
    assert totals["shipments"] == total_shipments
    assert totals["subtotal"] == total_subtotal
    assert totals["charges"] == total_charges

    # Cross-check every categorical mapping both against the oracle IDs above and
    # as a partition of the eight orders.
    for label_key, mapping in (
        ("expected_order_status", totals["order_status_work_ids"]),
        ("expected_task_status", totals["task_status_work_ids"]),
        ("expected_inventory", totals["inventory_work_ids"]),
        ("expected_fraud", totals["fraud_work_ids"]),
        ("expected_billing", totals["billing_work_ids"]),
        ("expected_delivery", totals["delivery_work_ids"]),
        ("customer_action", totals["customer_action_work_ids"]),
    ):
        _assert_partition(mapping, expected_ids)
        for value, work_ids in mapping.items():
            assert work_ids == _ids_with(orders, label_key, value), (
                f"{label_key}={value!r}: work id list does not match the orders"
            )
    _assert_partition(totals["final_answer_work_ids"], expected_ids)
    assert totals["final_answer_work_ids"]["null"] == _ids_with(
        orders, "expected_final_answer", None
    )
    assert totals["human_signal_work_ids"] == human_signal_ids
    assert totals["durable_expiry_work_ids"] == durable_expiry_ids


def main() -> None:
    payload = _build_payload()
    _validate(payload)
    text = _serialize(payload)

    # Deterministic build: a second independent build must serialize identically.
    rebuilt = _build_payload()
    _validate(rebuilt)
    assert _serialize(rebuilt) == text, "campaign serialization is not deterministic"

    # Byte-stable write: writing the same payload twice must produce equal bytes.
    OUT.write_text(text, encoding="utf-8")
    first = OUT.read_bytes()
    OUT.write_text(text, encoding="utf-8")
    second = OUT.read_bytes()
    assert first == second, "repeated writes are not byte-stable"
    assert not first.startswith(b"\xef\xbb\xbf"), "output must be UTF-8 without BOM"
    assert first.decode("utf-8").replace("\r\n", "\n") == text, (
        "written bytes do not round-trip to the serialized payload"
    )
    assert json.loads(first.decode("utf-8")) == payload, "written JSON does not parse back"

    orders = payload["orders"]
    print(f"wrote {OUT} ({len(orders)} orders, {len(first)} bytes)")
    for order in orders:
        print(
            f"{order['work_id']} priority={order['priority']} value={order['value']} "
            f"customer={order['customer_id']} inventory={order['expected_inventory']} "
            f"action={order['customer_action']} fraud={order['expected_fraud']} "
            f"billing={order['expected_billing']} delivery={order['expected_delivery']} "
            f"order={order['expected_order_status']} task={order['expected_task_status']} "
            f"final={order['expected_final_answer']} shipments={order['expected_shipments']} "
            f"subtotal={order['expected_subtotal']} charges={order['expected_charges']}"
        )
    outcomes = Counter(order["expected_order_status"] for order in orders)
    tasks = Counter(order["expected_task_status"] for order in orders)
    finals = Counter(
        "null" if order["expected_final_answer"] is None else order["expected_final_answer"]
        for order in orders
    )
    actions = Counter(order["customer_action"] for order in orders)
    human_signals = sum(order["customer_action"] in ("amend", "cancel") for order in orders)
    durable_expiries = sum(order["customer_action"] == "none" for order in orders)
    reached = sum(
        order["expected_order_status"] in ("completed", "failed") for order in orders
    )
    print(
        f"order_statuses: completed={outcomes['completed']} failed={outcomes['failed']} "
        f"cancelled={outcomes['cancelled']} timedOut={outcomes['timedOut']}"
    )
    print(
        f"task_statuses: completed={tasks['completed']} rejected={tasks['rejected']} "
        f"expired={tasks['expired']}"
    )
    print(
        f"final_answers: completed={finals['completed']} failed={finals['failed']} "
        f"null={finals['null']}"
    )
    print(
        f"customer_actions: amend={actions['amend']} cancel={actions['cancel']} "
        f"none={actions['none']} not_required={actions['not_required']}"
    )
    print(
        f"human_signals={human_signals} durable_expiries={durable_expiries} "
        f"reached_resolution={reached}"
    )
    print(
        f"shipments={sum(order['expected_shipments'] for order in orders)} "
        f"subtotal={sum(order['expected_subtotal'] for order in orders)} "
        f"charges={sum(order['expected_charges'] for order in orders)}"
    )
    priority_count = len({order["priority"] for order in orders})
    print(
        "self-checks: all passed "
        f"(policy={len(OMS_POLICY.split())} words; priorities={priority_count} distinct)"
    )
    print(f"byte-stable: yes (sha256={hashlib.sha256(first).hexdigest()})")


if __name__ == "__main__":
    main()
