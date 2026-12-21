"""Load the frozen pilot workload into Temporal work orders."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .models import Paragraph, WorkOrder
from .plan import validate_work_orders


def load_hotpotqa_items(path: str | Path) -> list[dict[str, Any]]:
    payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    items = payload.get("items")
    if not isinstance(items, list) or not items:
        raise ValueError("HotpotQA fixture must contain a non-empty items array")
    return items


def make_work_orders(items: list[dict[str, Any]]) -> list[WorkOrder]:
    """Create the deterministic priority schedule used in the pilot.

    The first half (by sorted id) receives priority 10 / value 1.0; the second
    half receives priority 1 / value 0.5. Priority is a load-scheduling
    variable, not a label and not a hint to any agent.
    """

    ordered = sorted(items, key=lambda item: str(item["id"]))
    high_count = len(ordered) // 2
    orders: list[WorkOrder] = []
    for index, item in enumerate(ordered):
        paragraphs = [
            Paragraph(title=str(p["title"]), text=str(p["text"]))
            for p in item["paragraphs"]
        ]
        high = index < high_count
        orders.append(
            WorkOrder(
                work_id=str(item["id"]),
                question=str(item["question"]),
                paragraphs=paragraphs,
                priority=10 if high else 1,
                value=1.0 if high else 0.5,
            )
        )
    return orders


def load_work_orders(path: str | Path, limit: int | None = None) -> list[WorkOrder]:
    orders = make_work_orders(load_hotpotqa_items(path))
    if limit is not None:
        if limit < 1:
            raise ValueError("limit must be positive")
        orders = orders[:limit]
    return validate_work_orders(orders)


def load_order_campaign(
    path: str | Path,
) -> tuple[list[WorkOrder], dict[str, Any]]:
    """Load the single order-release scenario and its hidden evaluation labels.

    The returned ``metadata`` contains the scenario description and per-order
    labels (gold decision, human decision, expected outcome). Those labels are
    never passed to the Workflow or included in agent prompts; only WorkOrder
    fields (question/paragraphs/priority/value) cross the Workflow boundary.
    """

    payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    raw_orders = payload.get("orders")
    if not isinstance(raw_orders, list) or not raw_orders:
        raise ValueError("order campaign must contain a non-empty orders array")
    orders: list[WorkOrder] = []
    labels: dict[str, dict[str, Any]] = {}
    for index, raw in enumerate(raw_orders):
        if not isinstance(raw, dict):
            raise ValueError(f"orders[{index}] must be an object")
        raw_paragraphs = raw.get("paragraphs")
        if not isinstance(raw_paragraphs, list):
            raise ValueError(f"orders[{index}].paragraphs must be an array")
        paragraphs = [
            Paragraph(title=str(p["title"]), text=str(p["text"]))
            for p in raw_paragraphs
        ]
        work_id = str(raw["work_id"])
        orders.append(
            WorkOrder(
                work_id=work_id,
                question=str(raw["question"]),
                paragraphs=paragraphs,
                priority=int(raw["priority"]),
                value=float(raw["value"]),
            )
        )
        labels[work_id] = {
            "gold_decision": raw.get("gold_decision"),
            "expected_outcome": raw.get("expected_outcome"),
            "human_decision": raw.get("human_decision"),
            "payment_expected": raw.get("payment_expected"),
            "inventory_expected": raw.get("inventory_expected"),
            "risk_expected": raw.get("risk_expected"),
            "reason": raw.get("reason", ""),
        }
    validate_work_orders(orders)
    metadata = {
        "scenario": payload.get("scenario", "order_release_campaign_v1"),
        "title": payload.get("title", ""),
        "adapted_from": payload.get("adapted_from", {}),
        "campaign_date": payload.get("campaign_date"),
        "approval_timeout_seconds": payload.get("approval_timeout_seconds"),
        "timeout_order_id": payload.get("timeout_order_id"),
        "rules": payload.get("rules", {}),
        "labels": labels,
    }
    return orders, metadata


def load_oms_campaign(
    path: str | Path,
) -> tuple[list[WorkOrder], dict[str, Any]]:
    """Load the OMS v3 campaign and its hidden evaluation labels.

    Adapted from Temporal's official OMS reference application. Records are
    synthetic. Gold labels and the customer-action script stay outside the
    WorkOrder boundary; agents see only the question and the three visible
    paragraphs (order record, customer/fraud profile, OMS policy).
    """

    payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    raw_orders = payload.get("orders")
    if not isinstance(raw_orders, list) or not raw_orders:
        raise ValueError("OMS campaign must contain a non-empty orders array")
    orders: list[WorkOrder] = []
    labels: dict[str, dict[str, Any]] = {}
    for index, raw in enumerate(raw_orders):
        if not isinstance(raw, dict):
            raise ValueError(f"orders[{index}] must be an object")
        raw_paragraphs = raw.get("paragraphs")
        if not isinstance(raw_paragraphs, list) or len(raw_paragraphs) != 3:
            raise ValueError(
                f"orders[{index}].paragraphs must contain exactly 3 paragraphs"
            )
        paragraphs = [
            Paragraph(title=str(p["title"]), text=str(p["text"]))
            for p in raw_paragraphs
        ]
        work_id = str(raw["work_id"])
        orders.append(
            WorkOrder(
                work_id=work_id,
                question=str(raw["question"]),
                paragraphs=paragraphs,
                priority=int(raw["priority"]),
                value=float(raw["value"]),
            )
        )
        labels[work_id] = {
            "customer_id": raw.get("customer_id"),
            "expected_order_status": raw.get("expected_order_status"),
            "expected_task_status": raw.get("expected_task_status"),
            "expected_final_answer": raw.get("expected_final_answer"),
            "expected_inventory": raw.get("expected_inventory"),
            "expected_fraud": raw.get("expected_fraud"),
            "expected_billing": raw.get("expected_billing"),
            "expected_delivery": raw.get("expected_delivery"),
            "customer_action": raw.get("customer_action"),
            "expected_shipments": raw.get("expected_shipments"),
            "expected_subtotal": raw.get("expected_subtotal"),
            "expected_charges": raw.get("expected_charges"),
            "reason": raw.get("reason", ""),
        }
    validate_work_orders(orders)
    metadata = {
        "scenario": payload.get("scenario", "oms_order_campaign_v3"),
        "title": payload.get("title", ""),
        "adapted_from": payload.get("adapted_from", {}),
        "campaign_date": payload.get("campaign_date"),
        "customer_action_timeout_seconds": payload.get(
            "customer_action_timeout_seconds"
        ),
        "rates": payload.get("rates", {}),
        "rules": payload.get("rules", {}),
        "labels": labels,
    }
    return orders, metadata


def load_background_campaign(
    path: str | Path,
) -> tuple[list[WorkOrder], dict[str, Any]]:
    """Load the Background Check v3 campaign and its hidden evaluation labels.

    Adapted from Temporal's official Background Check reference application.
    Candidate records are synthetic. Gold labels, human-gate script and expected
    outcomes stay outside the WorkOrder boundary; agents see only the campaign
    question and the seven visible paragraphs.
    """

    payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    raw_candidates = payload.get("candidates")
    if not isinstance(raw_candidates, list) or not raw_candidates:
        raise ValueError("background campaign must contain a non-empty candidates array")
    orders: list[WorkOrder] = []
    labels: dict[str, dict[str, Any]] = {}
    for index, raw in enumerate(raw_candidates):
        if not isinstance(raw, dict):
            raise ValueError(f"candidates[{index}] must be an object")
        raw_paragraphs = raw.get("paragraphs")
        if not isinstance(raw_paragraphs, list) or len(raw_paragraphs) != 7:
            raise ValueError(
                f"candidates[{index}].paragraphs must contain exactly 7 paragraphs"
            )
        paragraphs = [
            Paragraph(title=str(p["title"]), text=str(p["text"]))
            for p in raw_paragraphs
        ]
        work_id = str(raw["work_id"])
        orders.append(
            WorkOrder(
                work_id=work_id,
                question=str(raw["question"]),
                paragraphs=paragraphs,
                priority=int(raw["priority"]),
                value=float(raw["value"]),
            )
        )
        labels[work_id] = {
            "tier": raw.get("tier"),
            "expected_outcome": raw.get("expected_outcome"),
            "expected_final_answer": raw.get("expected_final_answer"),
            "consent_decision": raw.get("consent_decision"),
            "final_decision": raw.get("final_decision"),
            "reached_adjudication": raw.get("reached_adjudication"),
            "reason": raw.get("reason", ""),
        }
    validate_work_orders(orders)
    metadata = {
        "scenario": payload.get("scenario", "background_check_campaign_v1"),
        "title": payload.get("title", ""),
        "adapted_from": payload.get("adapted_from", {}),
        "campaign_date": payload.get("campaign_date"),
        "consent_timeout_seconds": payload.get("consent_timeout_seconds"),
        "approval_timeout_seconds": payload.get("approval_timeout_seconds"),
        "final_step_id": payload.get("final_step_id", "adjudication"),
        "consent_step_id": payload.get("consent_step_id", "consent_packet"),
        "rules": payload.get("rules", {}),
        "labels": labels,
    }
    return orders, metadata
