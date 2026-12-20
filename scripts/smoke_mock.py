"""Ad-hoc mock smoke run for local development."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from attention_org.activities import (
    compress_agent_context,
    run_agent_step,
    write_run_artifacts,
)
from attention_org.data import load_work_orders
from attention_org.models import AttentionOrgInput
from attention_org.plan import load_plan, load_policy
from attention_org.workflows import AttentionOrgWorkflow

ROOT = Path(__file__).resolve().parent.parent


async def main() -> None:
    plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
    policy = replace(
        load_policy(ROOT / "plans" / "policy_homeostatic_v1.json"),
        provider="mock",
        max_concurrent_leases=2,
        require_human_approval=False,
    )
    orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=2)
    inp = AttentionOrgInput(
        run_id="smoke-mock",
        work_orders=orders,
        plan=plan,
        policy=policy,
        artifact_root=str((ROOT / "runs").resolve()),
    )
    async with await WorkflowEnvironment.start_local(
        download_dest_dir=str(ROOT / ".temporal-cli"),
        dev_server_startup_timeout=timedelta(seconds=180),
    ) as env:
        task_queue = "attention-org-smoke"
        async with Worker(
            env.client,
            task_queue=task_queue,
            workflows=[AttentionOrgWorkflow],
            activities=[run_agent_step, compress_agent_context, write_run_artifacts],
            max_concurrent_activities=4,
        ):
            result = await env.client.execute_workflow(
                AttentionOrgWorkflow.run,
                inp,
                id="attention-org-smoke",
                task_queue=task_queue,
            )
    print("status:", result.status)
    print("tasks:", [(t.work_id, t.status, t.answer) for t in result.task_results])
    print("metrics keys:", sorted(result.metrics))
    print("artifact:", result.artifact_dir)


if __name__ == "__main__":
    asyncio.run(main())
