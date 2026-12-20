"""Start one AttentionOrg run on the local Temporal service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

from temporalio.client import Client

from .data import load_background_campaign, load_order_campaign, load_work_orders
from .models import AttentionOrgInput, WorkOrder
from .plan import load_plan, load_policy
from .workflows import AttentionOrgWorkflow

ROOT = Path(__file__).resolve().parent.parent
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _default_run_id() -> str:
    return "run-v1-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")


def _load_orders(path: str, limit: int | None) -> list[WorkOrder]:
    """Load either the default order campaign or the legacy QA fixture."""

    raw = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    if isinstance(raw, dict) and "candidates" in raw:
        orders = load_background_campaign(path)[0]
    elif isinstance(raw, dict) and "orders" in raw:
        orders = load_order_campaign(path)[0]
    else:
        orders = load_work_orders(path)
    if limit is not None:
        if limit < 1:
            raise SystemExit("--limit must be positive")
        orders = orders[:limit]
    return orders


async def main() -> None:
    parser = argparse.ArgumentParser(description="Start an AttentionOrg v1 run")
    parser.add_argument("--run-id", default=_default_run_id())
    parser.add_argument("--workflow-id", default=None)
    parser.add_argument("--server", default=os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    parser.add_argument("--task-queue", default=os.environ.get("TASK_QUEUE", "attention-org-v1"))
    parser.add_argument("--plan", default=str(ROOT / "plans" / "background_check_org_v3.json"))
    parser.add_argument("--policy", default=str(ROOT / "plans" / "policy_background_homeostatic_v3.json"))
    parser.add_argument("--data", default=str(ROOT / "data" / "background_check_campaign_8.json"))
    parser.add_argument("--artifact-root", default=str(ROOT / "runs"))
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--provider", default=None, help="override policy.provider (mock/deepseek)")
    parser.add_argument("--model", default=None, help="override policy.model")
    parser.add_argument("--require-approval", action="store_true")
    parser.add_argument("--approval-timeout-seconds", type=float, default=None)
    parser.add_argument("--wait", action="store_true", help="wait for completion and print summary")
    args = parser.parse_args()

    if not _RUN_ID_RE.fullmatch(args.run_id):
        raise SystemExit("run-id must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}")
    plan = load_plan(args.plan)
    policy = load_policy(args.policy)
    if args.provider:
        policy = replace(policy, provider=args.provider)
    if args.model:
        policy = replace(policy, model=args.model)
    if args.require_approval:
        policy = replace(policy, require_human_approval=True)
    if args.approval_timeout_seconds is not None:
        if args.approval_timeout_seconds < 0:
            raise SystemExit("approval-timeout-seconds must be >= 0")
        policy = replace(policy, approval_timeout_seconds=args.approval_timeout_seconds)
    if policy.provider not in {"mock", "deepseek"}:
        raise SystemExit("provider must be mock or deepseek")

    orders = _load_orders(args.data, args.limit)
    inp = AttentionOrgInput(
        run_id=args.run_id,
        work_orders=orders,
        plan=plan,
        policy=policy,
        artifact_root=str(Path(args.artifact_root).resolve()),
    )
    workflow_id = args.workflow_id or f"attention-org-{args.run_id}"
    client = await Client.connect(args.server)
    handle = await client.start_workflow(
        AttentionOrgWorkflow.run,
        inp,
        id=workflow_id,
        task_queue=args.task_queue,
    )
    print(f"Started workflow {handle.id}", flush=True)
    print(f"Run id: {args.run_id}", flush=True)
    print(f"Plan: {plan.name} ({len(plan.steps)} steps, {len(plan.agents)} agents)", flush=True)
    print(f"Work orders: {len(orders)} | provider={policy.provider} model={policy.model}", flush=True)
    print(
        f"Monitor: http://localhost:8233/namespaces/default/workflows/{handle.id}",
        flush=True,
    )
    if args.wait:
        result = await handle.result()
        print(f"Status: {result.status}", flush=True)
        print(f"Artifacts: {result.artifact_dir}", flush=True)
        print(f"Tasks: {len(result.task_results)} ledger_events={result.ledger_count}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
