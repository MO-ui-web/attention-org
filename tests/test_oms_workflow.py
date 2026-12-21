from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
import uuid
from contextlib import AsyncExitStack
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
from attention_org.data import load_oms_campaign
from attention_org.evaluation_oms import _expected_human_counts, _run_scripted_human
from attention_org.models import AttentionOrgInput
from attention_org.plan import load_plan, load_policy
from attention_org.workflows import AttentionOrgWorkflow

ROOT = Path(__file__).resolve().parent.parent


class OmsWorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._old_latency = os.environ.get("MOCK_LATENCY_SECONDS")
        os.environ["MOCK_LATENCY_SECONDS"] = "0.005"
        self._tmp = tempfile.TemporaryDirectory()
        self.artifact_root = Path(self._tmp.name)
        self._stack = AsyncExitStack()
        self.env = await WorkflowEnvironment.start_local(
            download_dest_dir=str(ROOT / ".temporal-cli"),
            dev_server_startup_timeout=timedelta(seconds=180),
        )
        self._stack.push_async_callback(self.env.shutdown)
        self.task_queue = "attention-oms-test-" + uuid.uuid4().hex
        worker = Worker(
            self.env.client,
            task_queue=self.task_queue,
            workflows=[AttentionOrgWorkflow],
            activities=[run_agent_step, compress_agent_context, write_run_artifacts],
            max_concurrent_activities=8,
        )
        await self._stack.enter_async_context(worker)

    async def asyncTearDown(self) -> None:
        await self._stack.aclose()
        self._tmp.cleanup()
        if self._old_latency is None:
            os.environ.pop("MOCK_LATENCY_SECONDS", None)
        else:
            os.environ["MOCK_LATENCY_SECONDS"] = self._old_latency

    async def _run(self, *, plan_file: str, policy_file: str, run_id: str):
        orders, campaign = load_oms_campaign(
            ROOT / "data" / "oms_order_campaign_8.json"
        )
        plan = load_plan(ROOT / "plans" / plan_file)
        policy = replace(
            load_policy(ROOT / "plans" / policy_file),
            provider="mock",
            model="mock",
            approval_timeout_seconds=0.5,
        )
        inp = AttentionOrgInput(
            run_id=run_id,
            work_orders=orders,
            plan=plan,
            policy=policy,
            artifact_root=str(self.artifact_root),
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        sent: dict[str, dict] = {}
        errors: list[str] = []
        human_task = asyncio.create_task(
            _run_scripted_human(
                handle,
                campaign["labels"],
                review_delay_seconds=0.01,
                sent=sent,
                errors=errors,
            )
        )
        try:
            result = await asyncio.wait_for(handle.result(), timeout=60)
        finally:
            human_task.cancel()
            try:
                await human_task
            except (asyncio.CancelledError, Exception):
                pass
        self.assertEqual(errors, [])
        return result, campaign, sent

    @staticmethod
    def _ledger(artifact_root: Path, run_id: str) -> list[dict]:
        return [
            json.loads(line)
            for line in (artifact_root / run_id / "ledger.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]

    def _assert_common(self, result, campaign, sent, artifact_root, run_id, *, multi: bool) -> None:
        labels = campaign["labels"]
        expected = _expected_human_counts(labels)
        self.assertEqual(len(sent), expected["human_signals"])
        self.assertEqual(len(sent), 3)
        tasks = {task.work_id: task for task in result.task_results}
        observed_order: dict[str, str] = {}
        for wid, task in tasks.items():
            label = labels[wid]
            if task.status == "completed":
                order_status = task.answer
            elif task.status == "rejected":
                order_status = "cancelled"
            elif task.status == "expired":
                order_status = "timedOut"
            else:
                order_status = "failed"
            observed_order[wid] = order_status
            self.assertEqual(task.status, label["expected_task_status"], wid)
            self.assertEqual(order_status, label["expected_order_status"], wid)
            if label["expected_final_answer"] is not None:
                self.assertEqual(task.answer, label["expected_final_answer"], wid)
            else:
                self.assertIsNone(task.answer, wid)
        self.assertEqual(
            observed_order,
            {
                "OMS-4001": "completed",
                "OMS-4002": "failed",
                "OMS-4003": "failed",
                "OMS-4004": "failed",
                "OMS-4005": "cancelled",
                "OMS-4006": "completed",
                "OMS-4007": "timedOut",
                "OMS-4008": "completed",
            },
        )
        ledger = self._ledger(artifact_root, run_id)
        approvals = [e for e in ledger if e["kind"] == "human_approval"]
        expiries = [e for e in ledger if e["kind"] == "approval_expired"]
        self.assertEqual(len(approvals), 3)
        self.assertEqual(len(expiries), 1)
        self.assertEqual(
            {e["step_id"] for e in approvals + expiries}, {"customer_amendment"}
        )
        self.assertEqual(expiries[0]["work_id"], "OMS-4007")
        rejected = [e["work_id"] for e in approvals if not e["data"]["approved"]]
        self.assertEqual(rejected, ["OMS-4005"])
        skipped = {
            (e["work_id"], e["step_id"])
            for e in ledger
            if e["kind"] == "step_skipped"
        }
        # In-stock orders never enter the customer gate.
        for wid in ("OMS-4001", "OMS-4002", "OMS-4004", "OMS-4006"):
            self.assertIn((wid, "customer_amendment"), skipped)
        # Customer cancel/timeout end all downstream work.
        downstream = (
            ("fraud_check", "billing", "delivery", "resolution")
            if multi
            else ("resolution",)
        )
        for wid in ("OMS-4005", "OMS-4007"):
            for step_id in downstream:
                self.assertIn((wid, step_id), skipped)
        if multi:
            # Fraud block skips billing and delivery.
            for wid in ("OMS-4002", "OMS-4003", "OMS-4004"):
                for step_id in ("billing", "delivery"):
                    self.assertIn((wid, step_id), skipped)
            # Completed orders bill and deliver two or one shipments.
            for wid, step_id in (
                ("OMS-4001", "billing"),
                ("OMS-4006", "billing"),
                ("OMS-4008", "billing"),
            ):
                self.assertNotIn((wid, step_id), skipped)

    async def test_multi_agent_oms_campaign(self) -> None:
        run_id = "oms-multi-" + uuid.uuid4().hex[:8]
        result, campaign, sent = await self._run(
            plan_file="oms_order_org_v3.json",
            policy_file="policy_oms_homeostatic_v3.json",
            run_id=run_id,
        )
        self._assert_common(
            result, campaign, sent, self.artifact_root, run_id, multi=True
        )
        steps = [
            json.loads(line)
            for line in (self.artifact_root / run_id / "steps.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        by_key = {(s["work_id"], s["step_id"]): s for s in steps}
        self.assertEqual(by_key[("OMS-4001", "inventory_plan")]["output"]["answer"], "one_shipment")
        self.assertEqual(by_key[("OMS-4002", "inventory_plan")]["output"]["answer"], "multi_shipment")
        self.assertEqual(by_key[("OMS-4003", "inventory_plan")]["output"]["answer"], "needs_amendment")
        self.assertEqual(by_key[("OMS-4003", "fraud_check")]["output"]["answer"], "block_limit")
        self.assertEqual(by_key[("OMS-4004", "fraud_check")]["output"]["answer"], "block_maintenance")
        self.assertEqual(by_key[("OMS-4006", "fraud_check")]["output"]["answer"], "allow")
        self.assertEqual(by_key[("OMS-4006", "billing")]["output"]["answer"], "invoices_2")
        self.assertEqual(by_key[("OMS-4006", "delivery")]["output"]["answer"], "delivered_2")
        self.assertEqual(by_key[("OMS-4008", "fraud_check")]["output"]["answer"], "allow")
        self.assertEqual(by_key[("OMS-4008", "billing")]["output"]["answer"], "invoices_2")
        self.assertEqual(by_key[("OMS-4008", "resolution")]["output"]["answer"], "completed")

    async def test_single_agent_oms_campaign(self) -> None:
        run_id = "oms-single-" + uuid.uuid4().hex[:8]
        result, campaign, sent = await self._run(
            plan_file="oms_order_single_v3.json",
            policy_file="policy_oms_single_v3.json",
            run_id=run_id,
        )
        self._assert_common(
            result, campaign, sent, self.artifact_root, run_id, multi=False
        )
        steps = [
            json.loads(line)
            for line in (self.artifact_root / run_id / "steps.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        by_key = {(s["work_id"], s["step_id"]): s for s in steps}
        self.assertEqual(by_key[("OMS-4001", "triage")]["output"]["answer"], "in_stock")
        self.assertEqual(by_key[("OMS-4003", "triage")]["output"]["answer"], "needs_amendment")
        self.assertEqual(by_key[("OMS-4003", "resolution")]["output"]["answer"], "failed")
        self.assertEqual(by_key[("OMS-4008", "resolution")]["output"]["answer"], "completed")
        self.assertEqual(by_key[("OMS-4001", "resolution")]["output"]["answer"], "completed")
        self.assertEqual(by_key[("OMS-4004", "resolution")]["output"]["answer"], "failed")
        # Single-agent plan has no inventory/fraud/billing/delivery steps.
        self.assertNotIn(("OMS-4001", "inventory_plan"), by_key)
        self.assertNotIn(("OMS-4001", "fraud_check"), by_key)


if __name__ == "__main__":
    unittest.main()
