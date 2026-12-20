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
from attention_org.data import load_background_campaign
from attention_org.evaluation_background import (
    _expected_human_counts,
    _run_scripted_human,
)
from attention_org.models import AttentionOrgInput
from attention_org.plan import load_plan, load_policy
from attention_org.workflows import AttentionOrgWorkflow

ROOT = Path(__file__).resolve().parent.parent


class BackgroundWorkflowTests(unittest.IsolatedAsyncioTestCase):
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
        self.task_queue = "attention-bc-test-" + uuid.uuid4().hex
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

    def _ledger(self, run_id: str) -> list[dict]:
        path = self.artifact_root / run_id / "ledger.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    async def test_background_campaign_end_to_end_with_two_human_gates(self) -> None:
        orders, campaign = load_background_campaign(
            ROOT / "data" / "background_check_campaign_8.json"
        )
        plan = load_plan(ROOT / "plans" / "background_check_org_v3.json")
        policy = replace(
            load_policy(ROOT / "plans" / "policy_background_homeostatic_v3.json"),
            provider="mock",
            model="mock",
            approval_timeout_seconds=0.6,
        )
        labels = campaign["labels"]
        run_id = "bc-e2e-" + uuid.uuid4().hex[:10]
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
                labels,
                consent_step_id=str(campaign["consent_step_id"]),
                final_step_id=str(campaign["final_step_id"]),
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
        expected = _expected_human_counts(labels)
        self.assertEqual(len(sent), expected["human_signals"])
        self.assertEqual(len(sent), 12)

        tasks = {task.work_id: task for task in result.task_results}
        self.assertEqual(
            {wid: task.status for wid, task in tasks.items()},
            {
                "CAND-1001": "completed",
                "CAND-1002": "completed",
                "CAND-1003": "rejected",
                "CAND-1004": "rejected",
                "CAND-1005": "expired",
                "CAND-1006": "rejected",
                "CAND-1007": "expired",
                "CAND-1008": "rejected",
            },
        )
        steps = [
            json.loads(line)
            for line in (self.artifact_root / run_id / "steps.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        final_answers = {
            step["work_id"]: (step.get("output") or {}).get("answer")
            for step in steps
            if step["step_id"] == "adjudication"
        }
        for wid, label in labels.items():
            if label["expected_final_answer"] is not None:
                self.assertEqual(final_answers.get(wid), label["expected_final_answer"])
                if label["expected_outcome"] == "completed":
                    self.assertEqual(tasks[wid].answer, label["expected_final_answer"])

        ledger = self._ledger(run_id)
        approvals = [e for e in ledger if e["kind"] == "human_approval"]
        expiries = [e for e in ledger if e["kind"] == "approval_expired"]
        self.assertEqual(len(approvals), 12)
        self.assertEqual(len(expiries), 2)
        self.assertEqual(
            sorted(e["step_id"] for e in expiries),
            ["adjudication", "consent_packet"],
        )
        self.assertEqual(
            {e["step_id"] for e in approvals}, {"consent_packet", "adjudication"}
        )
        # Consent rejection and consent timeout stop all downstream work.
        consent_decisions = [
            e
            for e in ledger
            if e["kind"] == "human_approval" and e["step_id"] == "consent_packet"
        ]
        rejected = [
            e["work_id"] for e in consent_decisions if not e["data"]["approved"]
        ]
        self.assertEqual(rejected, ["CAND-1006"])
        skipped = {
            (e["work_id"], e["step_id"])
            for e in ledger
            if e["kind"] == "step_skipped"
        }
        # CAND-1007 expired at the consent gate: SSN and adjudication skipped.
        for step_id in ("ssn_trace", "adjudication"):
            self.assertIn(("CAND-1007", step_id), skipped)
        # CAND-1006 declined consent: SSN and adjudication skipped.
        for step_id in ("ssn_trace", "adjudication"):
            self.assertIn(("CAND-1006", step_id), skipped)
        # CAND-1001 is standard: state/motor/employment are condition-skipped.
        for step_id in ("state_criminal", "motor_vehicle", "employment_verification"):
            self.assertIn(("CAND-1001", step_id), skipped)
        # CAND-1004 has an invalid SSN: all four searches are skipped.
        for step_id in (
            "federal_criminal",
            "state_criminal",
            "motor_vehicle",
            "employment_verification",
        ):
            self.assertIn(("CAND-1004", step_id), skipped)
        # CAND-1002 is full with a valid SSN: no conditional step is skipped.
        for step_id in (
            "ssn_trace",
            "federal_criminal",
            "state_criminal",
            "motor_vehicle",
            "employment_verification",
            "adjudication",
        ):
            self.assertNotIn(("CAND-1002", step_id), skipped)

        # The controller actuated in this campaign (compression and/or concurrency).
        kinds = {e["kind"] for e in ledger}
        self.assertTrue(
            {"context_compressed", "concurrency_limit_changed", "cooldown_started"}
            & kinds
        )

    async def test_human_gate_is_durable_and_consent_blocks_activation(self) -> None:
        """While consent is pending, no search or adjudication step may be ready."""

        orders, campaign = load_background_campaign(
            ROOT / "data" / "background_check_campaign_8.json"
        )
        # Keep only one candidate that consents, so the pending gate is easy to
        # observe before any signal is sent.
        orders = [order for order in orders if order.work_id == "CAND-1001"]
        plan = load_plan(ROOT / "plans" / "background_check_org_v3.json")
        policy = replace(
            load_policy(ROOT / "plans" / "policy_background_homeostatic_v3.json"),
            provider="mock",
            model="mock",
            approval_timeout_seconds=30.0,
        )
        run_id = "bc-gate-" + uuid.uuid4().hex[:10]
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
        deadline = asyncio.get_running_loop().time() + 30
        pending = []
        while asyncio.get_running_loop().time() < deadline:
            pending = await handle.query("get_pending_approvals")
            if pending:
                break
            await asyncio.sleep(0.05)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["step_id"], "consent_packet")
        self.assertIsNone(pending[0]["answer"])
        status = await handle.query("get_status")
        step_status = status["tasks"]["CAND-1001"]["steps"]
        self.assertEqual(step_status["consent_packet"], "awaiting_approval")
        self.assertIn(step_status["ssn_trace"], {"pending", "skipped"})
        self.assertNotIn(step_status["federal_criminal"], {"ready", "running", "done"})

        await handle.signal(
            "human_approval",
            {
                "approval_id": pending[0]["approval_id"],
                "approved": False,
                "note": "candidate declines",
                "actor": "unit-test-candidate",
            },
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.task_results[0].status, "rejected")
        self.assertIn("consent_packet", result.task_results[0].error)
        ledger = self._ledger(run_id)
        self.assertEqual(sum(1 for e in ledger if e["kind"] == "human_approval"), 1)


if __name__ == "__main__":
    unittest.main()
