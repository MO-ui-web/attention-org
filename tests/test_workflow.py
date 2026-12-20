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
from attention_org.data import load_order_campaign, load_work_orders
from attention_org.models import AttentionOrgInput, EvidenceItem, StepOutput
from attention_org.plan import (
    PlanError,
    load_plan,
    load_policy,
    validate_plan,
    validate_policy,
)
from attention_org.providers import DeepSeekProvider
from attention_org.workflows import AttentionOrgWorkflow, _StepState, _TaskState

ROOT = Path(__file__).resolve().parent.parent
_MOCK_FAILURE_ENV = (
    "MOCK_FAIL_STEP",
    "MOCK_FAIL_STEP_ONCE",
    "MOCK_FAIL_COMPRESS",
    "MOCK_PROMPT_TOKEN_MULTIPLIER",
    "MOCK_UNGROUNDED_STEP",
    "MOCK_UNGROUNDED_ONCE",
    "MOCK_TRUNCATED_STEP",
    "MOCK_TRUNCATED_ONCE",
    "MOCK_OPEN_QUESTIONS",
    "MOCK_CONFIDENCE_STEP",
    "MOCK_CONFIDENCE",
)


def _scheduled_activity_count(history, activity_name: str) -> int:
    count = 0
    for event in history.events:
        if not event.HasField("activity_task_scheduled_event_attributes"):
            continue
        if event.activity_task_scheduled_event_attributes.activity_type.name == activity_name:
            count += 1
    return count


def _activity_started_attempts(history) -> list[int]:
    return [
        event.activity_task_started_event_attributes.attempt
        for event in history.events
        if event.HasField("activity_task_started_event_attributes")
    ]


class WorkflowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._old_latency = os.environ.get("MOCK_LATENCY_SECONDS")
        os.environ["MOCK_LATENCY_SECONDS"] = "0.01"
        self._old_mock_env = {
            name: os.environ.get(name) for name in _MOCK_FAILURE_ENV
        }
        for name in _MOCK_FAILURE_ENV:
            os.environ.pop(name, None)
        self._tmp = tempfile.TemporaryDirectory()
        self.artifact_root = Path(self._tmp.name)
        self._stack = AsyncExitStack()
        self.env = await WorkflowEnvironment.start_local(
            download_dest_dir=str(ROOT / ".temporal-cli"),
            dev_server_startup_timeout=timedelta(seconds=180),
        )
        self._stack.push_async_callback(self.env.shutdown)
        self.task_queue = "attention-test-" + uuid.uuid4().hex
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
        for name, value in self._old_mock_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    def _input(
        self,
        *,
        run_id: str,
        plan_name: str,
        policy_name: str,
        limit: int,
        plan=None,
        **overrides,
    ) -> AttentionOrgInput:
        plan = plan or load_plan(ROOT / "plans" / plan_name)
        policy = load_policy(ROOT / "plans" / policy_name)
        policy = replace(policy, provider="mock", **overrides)
        orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=limit)
        return AttentionOrgInput(
            run_id=run_id,
            work_orders=orders,
            plan=plan,
            policy=policy,
            artifact_root=str(self.artifact_root),
        )

    async def _wait_for(self, coro_factory, predicate, timeout: float = 30.0):
        deadline = asyncio.get_running_loop().time() + timeout
        last = None
        while asyncio.get_running_loop().time() < deadline:
            try:
                last = await coro_factory()
            except Exception:
                last = None
            if last is not None and predicate(last):
                return last
            await asyncio.sleep(0.05)
        raise AssertionError(f"condition not reached; last value: {last!r}")

    def _ledger_lines(self, run_id: str) -> list[dict]:
        path = self.artifact_root / run_id / "ledger.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def _step_lines(self, run_id: str) -> list[dict]:
        path = self.artifact_root / run_id / "steps.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def _compression_plan(self, reconcile_budget: int):
        plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        return replace(
            plan,
            steps=[
                replace(
                    step,
                    upstream_fields=[
                        "summary",
                        "evidence",
                        "confidence",
                        "answer",
                        "open_questions",
                    ],
                    expansion_fields=[],
                    attention_budget_tokens=reconcile_budget,
                )
                if step.id == "reconcile"
                else step
                for step in plan.steps
            ],
        )

    async def test_invalid_run_id_is_rejected_before_any_activity(self) -> None:
        run_id = "../escape-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id="bad-run-id-" + uuid.uuid4().hex[:10],
            task_queue=self.task_queue,
        )
        with self.assertRaises(Exception):
            await asyncio.wait_for(handle.result(), timeout=20)
        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "run_agent_step"), 0)

    async def test_mock_org_completes_and_prompts_stay_task_scoped(self) -> None:
        run_id = "test-min-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=2,
            max_concurrent_leases=2,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        self.assertEqual(len(result.task_results), 2)
        self.assertTrue(all(t.status == "completed" for t in result.task_results))
        self.assertTrue(all(t.answer for t in result.task_results))
        self.assertTrue(
            all(all(value == "done" for value in t.step_statuses.values()) for t in result.task_results)
        )
        self.assertGreater(result.ledger_count, 0)

        orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=2)
        other_ids = {order.work_id for order in orders}
        for step in self._step_lines(run_id):
            for call in step["call_log"]:
                for other_id in other_ids - {step["work_id"]}:
                    self.assertNotIn(other_id, call["prompt_user"])

        ledger = self._ledger_lines(run_id)
        started = next(event for event in ledger if event["kind"] == "workflow_started")
        self.assertIn("plan", started["data"])
        self.assertNotIn("data", started["data"])
        self.assertFalse(any(event["actor_type"] == "human" for event in ledger))

    async def test_no_evidence_reason_blocks_only_when_step_requires_it(self) -> None:
        old = os.environ.get("MOCK_BLOCK_STEP")
        try:
            os.environ["MOCK_BLOCK_STEP"] = "evidence_1"
            run_id = "test-nonblocking-" + uuid.uuid4().hex[:10]
            inp = self._input(
                run_id=run_id,
                plan_name="hotpotqa_org_v1.json",
                policy_name="policy_homeostatic_v1.json",
                limit=1,
                max_concurrent_leases=2,
            )
            handle = await self.env.client.start_workflow(
                AttentionOrgWorkflow.run,
                inp,
                id=run_id,
                task_queue=self.task_queue,
            )
            result = await asyncio.wait_for(handle.result(), timeout=30)
            self.assertEqual(result.status, "completed")
            steps = {s["step_id"]: s for s in self._step_lines(run_id)}
            self.assertEqual(steps["evidence_1"]["status"], "done")
            self.assertIsNotNone(steps["evidence_1"]["output"]["blocked_reason"])
            ledger = self._ledger_lines(run_id)
            self.assertFalse(any(e["kind"] == "task_blocked" for e in ledger))
            self.assertTrue(
                any(e["kind"] == "blocked_reason_ignored" for e in ledger)
            )

            os.environ["MOCK_BLOCK_STEP"] = "final"
            blocked_run = "test-blocking-" + uuid.uuid4().hex[:10]
            blocked_inp = self._input(
                run_id=blocked_run,
                plan_name="hotpotqa_org_v1.json",
                policy_name="policy_homeostatic_v1.json",
                limit=1,
                max_concurrent_leases=2,
            )
            blocked_handle = await self.env.client.start_workflow(
                AttentionOrgWorkflow.run,
                blocked_inp,
                id=blocked_run,
                task_queue=self.task_queue,
            )
            blocked_result = await asyncio.wait_for(blocked_handle.result(), timeout=30)
            self.assertEqual(blocked_result.status, "completed_with_errors")
            self.assertEqual(blocked_result.task_results[0].status, "blocked")
            blocked_ledger = self._ledger_lines(blocked_run)
            self.assertTrue(any(e["kind"] == "task_blocked" for e in blocked_ledger))
        finally:
            if old is None:
                os.environ.pop("MOCK_BLOCK_STEP", None)
            else:
                os.environ["MOCK_BLOCK_STEP"] = old

    async def test_underfill_expansion_uses_authorized_extra_fields(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.01"
        os.environ["MOCK_OPEN_QUESTIONS"] = "verify"
        plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        plan = replace(
            plan,
            steps=[
                replace(step, attention_budget_tokens=8000)
                if step.id == "final"
                else step
                for step in plan.steps
            ],
        )
        run_id = "test-expand-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=1,
            plan=plan,
            max_concurrent_leases=2,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)
        self.assertEqual(result.status, "completed")
        ledger = self._ledger_lines(run_id)
        expansions = [e for e in ledger if e["kind"] == "context_expanded"]
        self.assertTrue(expansions)
        event = expansions[0]
        self.assertEqual(event["step_id"], "final")
        self.assertIn("open_questions", event["data"]["added_fields"])
        self.assertGreaterEqual(
            event["data"]["estimated_token_gain"], 20
        )
        steps = {step["step_id"]: step for step in self._step_lines(run_id)}
        self.assertTrue(steps["final"]["expanded"])
        self.assertIn("open_questions", steps["final"]["effective_upstream_fields"])
        self.assertIn("mock open question", steps["final"]["call_log"][-1]["prompt_user"])

    async def test_budget_guard_denies_admission_and_stays_under_budget(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.01"
        run_id = "test-budget-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=1,
            max_concurrent_leases=1,
            token_budget_tokens=4000,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)
        self.assertEqual(result.status, "completed_with_errors")
        self.assertEqual(result.task_results[0].status, "blocked")
        self.assertIn("token budget guard", result.task_results[0].error or "")
        self.assertLessEqual(
            result.metrics["total_prompt_tokens"]
            + result.metrics["total_completion_tokens"],
            4000,
        )
        self.assertGreaterEqual(result.metrics["loops"]["budget"]["admission_denials"], 1)
        ledger = self._ledger_lines(run_id)
        self.assertTrue(any(e["kind"] == "budget_admission_denied" for e in ledger))
        self.assertTrue(any(e["kind"] == "task_blocked" for e in ledger))

    async def test_quality_guard_engages_on_repairable_grounding_failure(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.02"
        os.environ["MOCK_UNGROUNDED_ONCE"] = "evidence_2"
        run_id = "test-quality-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=2,
            max_concurrent_leases=4,
            quality_window_calls=2,
            quality_min_samples=2,
            quality_failure_high=0.25,
            quality_concurrency_cut=1,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        self.assertEqual(result.status, "completed")
        ledger = self._ledger_lines(run_id)
        failures = [e for e in ledger if e["kind"] == "validation_failed"]
        self.assertTrue(failures)
        self.assertTrue(all(e["data"]["error_code"] == "grounding" for e in failures))
        engaged = [e for e in ledger if e["kind"] == "quality_guard_engaged"]
        self.assertTrue(engaged)
        self.assertGreater(engaged[0]["data"]["quality_stress"], 0.0)
        self.assertEqual(engaged[0]["data"]["concurrency_cut"], 1)
        self.assertGreaterEqual(
            result.metrics["loops"]["quality"]["guard_engaged_events"], 1
        )
        self.assertGreaterEqual(
            result.metrics["loops"]["quality"]["validation_failures"], 2
        )

    async def test_fairness_guarantee_grants_attention_to_waiting_work(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.05"
        run_id = "test-fairness-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=8,
            max_concurrent_leases=1,
            fairness_grace_seconds=0.005,
            fairness_guarantee_seconds=0.02,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        self.assertEqual(result.status, "completed")
        ledger = self._ledger_lines(run_id)
        grants = [event for event in ledger if event["kind"] == "lease_granted"]
        self.assertTrue(any(grant["data"].get("fairness_guaranteed") for grant in grants))
        self.assertTrue(any(grant["data"]["priority"] == 1 for grant in grants))
        self.assertTrue(any(grant["data"]["priority"] == 10 for grant in grants))

    async def test_cooldown_actuator_triggers_with_short_focus_window(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.25"
        plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        plan = replace(
            plan,
            agents=[
                replace(agent, cooldown_seconds=0.05, max_focus_seconds=120.0)
                for agent in plan.agents
            ],
        )
        run_id = "test-cooldown-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=1,
            plan=plan,
            max_concurrent_leases=2,
            focus_fraction_low=0.1,
            focus_fraction_high=0.4,
            focus_window_seconds=0.4,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=60)
        self.assertEqual(result.status, "completed")
        ledger = self._ledger_lines(run_id)
        cooldowns = [event for event in ledger if event["kind"] == "cooldown_started"]
        self.assertTrue(cooldowns)
        for event in cooldowns:
            self.assertGreaterEqual(event["data"]["seconds"], event["data"]["base_seconds"])
            self.assertGreaterEqual(event["data"]["severity"], 0.0)
            self.assertLessEqual(event["data"]["severity"], 1.0)
            self.assertEqual(event["data"]["base_seconds"], 0.05)
            self.assertAlmostEqual(
                event["data"]["seconds"],
                event["data"]["base_seconds"]
                * (1.0 + event["data"]["cooldown_gain"] * event["data"]["severity"]),
                places=5,
            )

    async def test_human_approval_enters_the_same_ledger(self) -> None:
        run_id = "test-approval-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=1,
            max_concurrent_leases=2,
            require_human_approval=True,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        approvals = await self._wait_for(
            lambda: handle.query("get_pending_approvals"),
            lambda value: len(value) == 1,
        )
        approval_id = approvals[0]["approval_id"]
        self.assertIn("confidence", approvals[0])
        self.assertIn("evidence", approvals[0])
        self.assertGreaterEqual(approvals[0]["evidence_count"], 1)
        self.assertFalse(approvals[0]["low_confidence"])
        status = await handle.query("get_status")
        task_status = next(iter(status["tasks"].values()))
        self.assertEqual(task_status["status"], "awaiting_approval")

        await handle.signal(
            "human_approval",
            {
                "approval_id": approval_id,
                "approved": True,
                "note": "unit test approval",
                "actor": "unit-test-human",
            },
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.task_results[0].status, "completed")

        ledger = self._ledger_lines(run_id)
        notifications = [e for e in ledger if e["kind"] == "human_notification"]
        approvals_events = [e for e in ledger if e["kind"] == "human_approval"]
        self.assertEqual(len(notifications), 1)
        self.assertEqual(len(approvals_events), 1)
        self.assertEqual(notifications[0]["actor_type"], "system")
        self.assertEqual(approvals_events[0]["actor_type"], "human")
        self.assertEqual(approvals_events[0]["actor_id"], "unit-test-human")
        self.assertTrue(approvals_events[0]["data"]["approved"])
        self.assertTrue(any(e["kind"] == "task_completed" for e in ledger))

    async def test_human_approval_timeout_expires_without_signal(self) -> None:
        run_id = "test-approval-timeout-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
            require_human_approval=True,
            approval_timeout_seconds=0.3,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        approvals = await self._wait_for(
            lambda: handle.query("get_pending_approvals"),
            lambda value: len(value) == 1,
        )
        self.assertIsNotNone(approvals[0]["expires_at"])
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed_with_errors")
        self.assertEqual(result.task_results[0].status, "expired")
        self.assertEqual(result.metrics["loops"]["human"]["approval_expiries"], 1)

        ledger = self._ledger_lines(run_id)
        self.assertTrue(any(event["kind"] == "approval_expired" for event in ledger))
        self.assertTrue(any(event["kind"] == "task_expired" for event in ledger))
        self.assertFalse(any(event["kind"] == "human_approval" for event in ledger))
        expired = next(event for event in ledger if event["kind"] == "approval_expired")
        self.assertEqual(expired["actor_type"], "system")
        self.assertEqual(expired["data"]["timeout_seconds"], 0.3)
        steps = {step["step_id"]: step for step in self._step_lines(run_id)}
        self.assertEqual(steps["answer"]["status"], "expired")
        self.assertEqual(steps["answer"]["error"], "approval timed out")

    async def test_stale_resume_epoch_and_unknown_note_are_ignored(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.8"
        run_id = "test-resume-epoch-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
            controller_mode="homeostatic",
            max_concurrent_leases=1,
        )
        work_id = inp.work_orders[0].work_id
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: any(
                agent.get("active_lease_id") for agent in value["agents"].values()
            ),
        )
        await handle.signal(
            "human_note",
            {"work_id": "UNKNOWN-ORDER", "text": "should be ignored", "actor": "unit-test-human"},
        )
        await handle.signal(
            "human_interrupt",
            {"work_id": work_id, "reason": "review", "actor": "unit-test-human"},
        )
        paused = await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: (
                value["tasks"][work_id]["paused"]
                and not any(
                    agent.get("active_lease_id") for agent in value["agents"].values()
                )
            ),
            timeout=30,
        )
        epoch = paused["tasks"][work_id]["pause_epoch"]
        self.assertEqual(epoch, 1)
        await handle.signal(
            "human_resume",
            {"work_id": work_id, "note": "missing epoch", "actor": "unit-test-human"},
        )
        await self._wait_for(
            lambda: handle.query("get_ledger"),
            lambda ledger: any(
                event["kind"] == "human_signal_ignored"
                and event["data"].get("reason") == "missing_pause_epoch"
                for event in ledger
            ),
        )
        still_paused = await handle.query("get_status")
        self.assertTrue(still_paused["tasks"][work_id]["paused"])
        await handle.signal(
            "human_resume",
            {
                "work_id": work_id,
                "note": "stale resume",
                "actor": "unit-test-human",
                "pause_epoch": 999,
            },
        )
        await self._wait_for(
            lambda: handle.query("get_ledger"),
            lambda ledger: any(
                event["kind"] == "human_signal_ignored"
                and event["data"].get("reason") == "stale_pause_epoch"
                for event in ledger
            ),
        )
        still_paused = await handle.query("get_status")
        self.assertTrue(still_paused["tasks"][work_id]["paused"])
        await handle.signal(
            "human_resume",
            {
                "work_id": work_id,
                "note": "valid resume",
                "actor": "unit-test-human",
                "pause_epoch": epoch,
            },
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        ledger = self._ledger_lines(run_id)
        ignored = [event for event in ledger if event["kind"] == "human_signal_ignored"]
        reasons = {event["data"].get("reason") for event in ignored}
        self.assertIn("stale_pause_epoch", reasons)
        self.assertIn("missing_pause_epoch", reasons)
        self.assertIn("unknown_work_id", reasons)
        notes = [event for event in ledger if event["kind"] == "human_note"]
        self.assertEqual(len(notes), 0)

    async def test_human_interrupt_revokes_lease_and_stale_result_is_fenced(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "2.0"
        run_id = "test-interrupt-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
            controller_mode="homeostatic",
            max_concurrent_leases=1,
        )
        work_id = inp.work_orders[0].work_id
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        active = await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: any(
                agent.get("active_lease_id") for agent in value["agents"].values()
            ),
        )
        active_status = active
        await handle.signal(
            "human_interrupt",
            {"work_id": work_id, "reason": "unit test safe-point preemption", "actor": "unit-test-human"},
        )
        paused = await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: (
                value["tasks"][work_id]["paused"]
                and value["tasks"][work_id]["steps"]["answer"] == "ready"
                and not any(
                    agent.get("active_lease_id") for agent in value["agents"].values()
                )
            ),
            timeout=30,
        )
        self.assertIsNotNone(paused)
        mid_ledger = await handle.query("get_ledger")
        kinds = [event["kind"] for event in mid_ledger]
        self.assertIn("human_interrupt", kinds)
        self.assertIn("lease_revoked", kinds)
        self.assertIn("lease_result_discarded", kinds)
        self.assertIn("step_requeued", kinds)
        self.assertFalse(any(event["kind"] == "lease_failed" for event in mid_ledger))
        self.assertIsNotNone(active_status)

        await handle.signal(
            "human_resume",
            {
                "work_id": work_id,
                "note": "continue after review",
                "actor": "unit-test-human",
                "pause_epoch": paused["tasks"][work_id]["pause_epoch"],
            },
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        final_ledger = self._ledger_lines(run_id)
        grants = [e for e in final_ledger if e["kind"] == "lease_granted"]
        self.assertGreaterEqual(len(grants), 2)
        self.assertGreater(grants[1]["data"]["fencing_token"], grants[0]["data"]["fencing_token"])
        self.assertTrue(any(e["kind"] == "human_resume" for e in final_ledger))
        self.assertTrue(any(e["kind"] == "task_completed" for e in final_ledger))

    async def test_malformed_and_oversized_human_signals_are_ignored(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "2.0"
        run_id = "test-bad-signal-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
            controller_mode="homeostatic",
            max_concurrent_leases=1,
        )
        work_id = inp.work_orders[0].work_id
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: any(
                agent.get("active_lease_id") for agent in value["agents"].values()
            ),
        )
        await handle.signal("human_interrupt", None)
        await handle.signal("human_approval", None)
        await handle.signal("human_resume", None)
        await handle.signal("human_note", None)
        await handle.signal(
            "human_interrupt",
            {"actor": "unit-test-human", "work_id": work_id, "reason": "x" * 65536},
        )
        await handle.signal(
            "human_note", {"actor": "unit-test-human", "text": "x" * 65536}
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.task_results[0].status, "completed")

        ledger = self._ledger_lines(run_id)
        self.assertFalse(
            any(
                event["kind"]
                in {
                    "human_interrupt",
                    "human_approval",
                    "human_resume",
                    "human_note",
                }
                for event in ledger
            )
        )
        ignored = [event for event in ledger if event["kind"] == "human_signal_ignored"]
        rejected = {
            (event["data"]["signal"], event["data"]["reason"]): event
            for event in ignored
        }
        for signal_name in (
            "human_interrupt",
            "human_approval",
            "human_resume",
            "human_note",
        ):
            event = rejected[(signal_name, "payload_must_be_object")]
            self.assertEqual(event["actor_id"], "human")
            self.assertEqual(event["data"]["payload_type"], "NoneType")
        oversized = rejected[("human_interrupt", "payload_too_large")]
        self.assertEqual(oversized["actor_id"], "unit-test-human")
        self.assertEqual(oversized["data"]["payload_type"], "dict")
        self.assertIn(("human_note", "payload_too_large"), rejected)

    async def test_truncated_output_is_repaired_once(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.02"
        os.environ["MOCK_TRUNCATED_ONCE"] = "answer"
        run_id = "test-truncated-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.task_results[0].status, "completed")
        ledger = self._ledger_lines(run_id)
        failures = [event for event in ledger if event["kind"] == "validation_failed"]
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["data"]["error_code"], "truncated")
        steps = {step["step_id"]: step for step in self._step_lines(run_id)}
        self.assertEqual(steps["answer"]["validation_attempts"], 1)
        self.assertEqual(steps["answer"]["infer_calls"], 2)
        self.assertEqual(steps["answer"]["status"], "done")

    async def test_failed_attempt_after_revocation_is_not_retried(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "2.0"
        os.environ["MOCK_FAIL_STEP"] = "answer"
        run_id = "test-revoked-failure-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
            controller_mode="homeostatic",
            max_concurrent_leases=1,
        )
        work_id = inp.work_orders[0].work_id
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: any(
                agent.get("active_lease_id") for agent in value["agents"].values()
            ),
        )
        await handle.signal(
            "human_interrupt",
            {
                "work_id": work_id,
                "reason": "revoke before activity failure",
                "actor": "unit-test-human",
            },
        )
        paused = await self._wait_for(
            lambda: handle.query("get_status"),
            lambda value: (
                value["tasks"][work_id]["paused"]
                and value["tasks"][work_id]["steps"]["answer"] == "ready"
                and not any(
                    agent.get("active_lease_id") for agent in value["agents"].values()
                )
            ),
            timeout=30,
        )
        mid_ledger = await handle.query("get_ledger")
        kinds = [event["kind"] for event in mid_ledger]
        self.assertIn("human_interrupt", kinds)
        self.assertIn("lease_revoked", kinds)
        self.assertIn("lease_error_discarded", kinds)
        self.assertIn("step_requeued", kinds)
        self.assertNotIn("lease_failed", kinds)
        self.assertNotIn("task_failed", kinds)
        discarded = next(
            event for event in mid_ledger if event["kind"] == "lease_error_discarded"
        )
        self.assertEqual(discarded["data"]["stale_reason"], "lease_status=revoked")

        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "run_agent_step"), 1)
        self.assertEqual(set(_activity_started_attempts(history)), {1})
        # 默认 Activity 级重试间隔约为 1 秒：多等一会儿确认没有新的尝试被调度。
        await asyncio.sleep(1.5)
        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "run_agent_step"), 1)
        self.assertEqual(set(_activity_started_attempts(history)), {1})

        os.environ.pop("MOCK_FAIL_STEP", None)
        await handle.signal(
            "human_resume",
            {
                "work_id": work_id,
                "actor": "unit-test-human",
                "pause_epoch": paused["tasks"][work_id]["pause_epoch"],
            },
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        final_ledger = self._ledger_lines(run_id)
        grants = [event for event in final_ledger if event["kind"] == "lease_granted"]
        self.assertEqual(len(grants), 2)
        self.assertFalse(any(event["kind"] == "lease_failed" for event in final_ledger))
        self.assertTrue(any(event["kind"] == "task_completed" for event in final_ledger))
        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "run_agent_step"), 2)
        self.assertEqual(set(_activity_started_attempts(history)), {1})

    async def test_non_revoked_failed_attempt_retries_within_same_lease(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.05"
        os.environ["MOCK_FAIL_STEP_ONCE"] = "answer"
        run_id = "test-retry-success-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=30)
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.task_results[0].status, "completed")

        ledger = self._ledger_lines(run_id)
        grants = [event for event in ledger if event["kind"] == "lease_granted"]
        self.assertEqual(len(grants), 1)
        self.assertFalse(any(event["kind"] == "lease_failed" for event in ledger))
        self.assertFalse(any(event["kind"] == "task_failed" for event in ledger))
        attempts = [event for event in ledger if event["kind"] == "lease_attempt_failed"]
        self.assertEqual(len(attempts), 1)
        self.assertTrue(attempts[0]["data"]["will_retry"])
        self.assertIn("mock transient step failure", attempts[0]["data"]["error"])
        steps = {step["step_id"]: step for step in self._step_lines(run_id)}
        self.assertEqual(steps["answer"]["status"], "done")
        self.assertEqual(steps["answer"]["infer_calls"], 1)
        self.assertEqual(len(steps["answer"]["call_log"]), 2)
        failed_call = steps["answer"]["call_log"][0]
        self.assertEqual(failed_call["attempt"], 1)
        self.assertTrue(failed_call["will_retry"])
        self.assertIn("activity_error", failed_call["validation_error"])

        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "run_agent_step"), 2)
        self.assertEqual(set(_activity_started_attempts(history)), {1})

    async def test_compression_activity_failure_does_not_fail_task(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.01"
        os.environ["MOCK_FAIL_COMPRESS"] = "1"
        run_id = "test-compress-fail-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=1,
            plan=self._compression_plan(2300),
            max_concurrent_leases=2,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)
        self.assertEqual(result.status, "completed")
        self.assertTrue(all(task.status == "completed" for task in result.task_results))

        ledger = self._ledger_lines(run_id)
        failures = [event for event in ledger if event["kind"] == "compression_failed"]
        self.assertEqual(len(failures), 1)
        self.assertIn("mock compression failure", failures[0]["data"]["error"])
        self.assertEqual(failures[0]["data"]["source"], "activity")
        self.assertEqual(failures[0]["data"]["compression_attempts"], 1)
        self.assertFalse(any(event["kind"] == "task_failed" for event in ledger))
        self.assertFalse(any(event["kind"] == "context_compressed" for event in ledger))

        steps = {step["step_id"]: step for step in self._step_lines(run_id)}
        reconcile = steps["reconcile"]
        self.assertEqual(reconcile["status"], "done")
        self.assertEqual(reconcile["compression_attempts"], 1)
        self.assertEqual(reconcile["compression_calls"], 0)
        self.assertEqual(reconcile["infer_calls"], 1)
        policy = load_policy(ROOT / "plans" / "policy_homeostatic_v1.json")
        self.assertGreater(reconcile["estimated_pressure"], policy.context_pressure_high)
        self.assertLessEqual(
            reconcile["estimated_pressure"], policy.context_pressure_hard_high
        )
        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "compress_agent_context"), 2)
        self.assertEqual(set(_activity_started_attempts(history)), {1})

    async def test_compression_activity_failure_blocks_when_pressure_above_hard(self) -> None:
        os.environ["MOCK_LATENCY_SECONDS"] = "0.01"
        os.environ["MOCK_FAIL_COMPRESS"] = "1"
        run_id = "test-compress-block-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="hotpotqa_org_v1.json",
            policy_name="policy_homeostatic_v1.json",
            limit=1,
            plan=self._compression_plan(1500),
            max_concurrent_leases=2,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)
        self.assertEqual(result.status, "completed_with_errors")
        self.assertEqual(result.task_results[0].status, "blocked")
        self.assertIn("compression", result.task_results[0].error or "")
        self.assertIn("hard limit", result.task_results[0].error or "")

        ledger = self._ledger_lines(run_id)
        self.assertTrue(any(event["kind"] == "compression_failed" for event in ledger))
        self.assertTrue(any(event["kind"] == "task_blocked" for event in ledger))
        self.assertFalse(any(event["kind"] == "task_failed" for event in ledger))
        steps = {step["step_id"]: step for step in self._step_lines(run_id)}
        self.assertEqual(steps["reconcile"]["status"], "blocked")
        self.assertEqual(steps["reconcile"]["compression_attempts"], 1)
        history = await handle.fetch_history()
        self.assertEqual(_scheduled_activity_count(history, "compress_agent_context"), 2)
        self.assertEqual(set(_activity_started_attempts(history)), {1})

    async def _signal_order_approval(
        self, handle, work_id: str, approved: bool
    ) -> dict:
        pending = await self._wait_for(
            lambda: handle.query("get_pending_approvals"),
            lambda rows: any(row.get("work_id") == work_id for row in rows),
            timeout=20,
        )
        req = next(row for row in pending if row.get("work_id") == work_id)
        await handle.signal(
            "human_approval",
            {
                "approval_id": req["approval_id"],
                "approved": approved,
                "note": "test scripted gold decision",
                "actor": "test-human",
            },
        )
        return req

    async def test_order_plan_mock_approve_reject_expire_end_to_end(self) -> None:
        """Order plan E2E: allowed tokens, postconditions, grounding, approvals, expiry."""

        all_orders, campaign = load_order_campaign(
            ROOT / "data" / "order_campaign_8.json"
        )
        selected_ids = {"ORD-1001", "ORD-1002", "ORD-1003"}
        orders = [order for order in all_orders if order.work_id in selected_ids]
        labels = campaign["labels"]
        self.assertEqual(labels["ORD-1001"]["human_decision"], "approved")
        self.assertEqual(labels["ORD-1002"]["human_decision"], "rejected")
        self.assertEqual(labels["ORD-1003"]["human_decision"], "none")

        run_id = "test-order-mock-" + uuid.uuid4().hex[:10]
        plan = load_plan(ROOT / "plans" / "order_release_org_v1.json")
        policy = replace(
            load_policy(ROOT / "plans" / "policy_order_temporal_only_v1.json"),
            provider="mock",
            model="mock",
            approval_timeout_seconds=2.0,
            max_concurrent_leases=4,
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
        await self._signal_order_approval(handle, "ORD-1001", approved=True)
        await self._signal_order_approval(handle, "ORD-1002", approved=False)
        result = await asyncio.wait_for(handle.result(), timeout=60)

        self.assertEqual(result.status, "completed_with_errors")
        by_id = {task.work_id: task for task in result.task_results}
        self.assertEqual(by_id["ORD-1001"].status, "completed")
        self.assertEqual(by_id["ORD-1001"].answer, "approve")
        self.assertEqual(by_id["ORD-1001"].approval_status, "approved")
        self.assertEqual(by_id["ORD-1002"].status, "rejected")
        self.assertIsNone(by_id["ORD-1002"].answer)
        self.assertEqual(by_id["ORD-1002"].approval_status, "rejected")
        self.assertEqual(by_id["ORD-1003"].status, "expired")
        self.assertIsNone(by_id["ORD-1003"].answer)
        self.assertEqual(by_id["ORD-1003"].approval_status, "expired")
        for task in by_id.values():
            self.assertEqual(task.confidence, 0.85)
            self.assertFalse(task.low_confidence)

        steps = {
            (row["work_id"], row["step_id"]): row for row in self._step_lines(run_id)
        }
        release = {work_id: steps[(work_id, "release")] for work_id in selected_ids}
        self.assertEqual(release["ORD-1001"]["output"]["answer"], "approve")
        self.assertEqual(release["ORD-1002"]["output"]["answer"], "reject")
        self.assertEqual(release["ORD-1003"]["output"]["answer"], "approve")
        self.assertEqual(release["ORD-1001"]["status"], "done")
        self.assertEqual(release["ORD-1002"]["status"], "rejected")
        self.assertEqual(release["ORD-1003"]["status"], "expired")
        for work_id, step in release.items():
            self.assertEqual(step["validation_attempts"], 0, work_id)

        ledger = self._ledger_lines(run_id)
        self.assertEqual(
            sum(1 for event in ledger if event["kind"] == "human_approval"), 2
        )
        expired = [event for event in ledger if event["kind"] == "approval_expired"]
        self.assertEqual(len(expired), 1)
        self.assertEqual(expired[0]["work_id"], "ORD-1003")
        self.assertEqual(expired[0]["data"]["late_signal_actor"], None)
        self.assertFalse(any(event["kind"] == "validation_failed" for event in ledger))
        self.assertFalse(any(event["kind"] == "task_failed" for event in ledger))
        self.assertEqual(result.metrics["loops"]["human"]["approval_expiries"], 1)
        self.assertEqual(result.metrics["loops"]["human"]["approvals"], 2)
        self.assertEqual(result.metrics["loops"]["quality"]["validation_failures"], 0)

    async def test_min_answer_confidence_rejects_low_confidence_order_answer(self) -> None:
        os.environ["MOCK_CONFIDENCE_STEP"] = "payment_check"
        os.environ["MOCK_CONFIDENCE"] = "0.4"
        os.environ["MOCK_OPEN_QUESTIONS"] = "payment_check"
        all_orders, _campaign = load_order_campaign(
            ROOT / "data" / "order_campaign_8.json"
        )
        orders = [order for order in all_orders if order.work_id == "ORD-1001"]
        run_id = "test-min-confidence-" + uuid.uuid4().hex[:10]
        plan = load_plan(ROOT / "plans" / "order_release_org_v1.json")
        policy = replace(
            load_policy(ROOT / "plans" / "policy_order_temporal_only_v1.json"),
            provider="mock",
            model="mock",
            approval_timeout_seconds=5.0,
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
        result = await asyncio.wait_for(handle.result(), timeout=45)

        self.assertEqual(result.status, "completed_with_errors")
        task = result.task_results[0]
        self.assertEqual(task.status, "failed")
        self.assertIn("confidence", task.error or "")
        self.assertIsNone(task.approval_status)

        steps = {row["step_id"]: row for row in self._step_lines(run_id)}
        payment = steps["payment_check"]
        self.assertEqual(payment["status"], "failed")
        self.assertEqual(payment["validation_attempts"], 2)
        self.assertIn("confidence", payment["last_validation_error"])
        self.assertEqual(len(payment["call_log"]), 2)
        for call in payment["call_log"]:
            self.assertIn("confidence", call["validation_error"])
        self.assertNotIn("intake", {step for step in steps if steps[step]["status"] == "failed"})

        ledger = self._ledger_lines(run_id)
        failures = [
            event
            for event in ledger
            if event["kind"] == "validation_failed"
            and event["data"].get("error_code") == "confidence"
        ]
        self.assertEqual(len(failures), 2)
        self.assertTrue(any(event["kind"] == "task_failed" for event in ledger))
        self.assertFalse(any(event["kind"] == "human_notification" for event in ledger))
        self.assertEqual(result.metrics["loops"]["quality"]["validation_failures"], 2)

    async def test_low_confidence_answer_reaches_approval_context_and_task_result(self) -> None:
        os.environ["MOCK_CONFIDENCE_STEP"] = "answer"
        os.environ["MOCK_CONFIDENCE"] = "0.3"
        os.environ["MOCK_OPEN_QUESTIONS"] = "answer"
        run_id = "test-low-confidence-" + uuid.uuid4().hex[:10]
        inp = self._input(
            run_id=run_id,
            plan_name="single_agent_v1.json",
            policy_name="policy_single_agent_v1.json",
            limit=1,
            require_human_approval=True,
            approval_timeout_seconds=5.0,
            min_answer_confidence=0.0,
        )
        handle = await self.env.client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=self.task_queue,
        )
        pending = await self._wait_for(
            lambda: handle.query("get_pending_approvals"),
            lambda rows: len(rows) == 1,
            timeout=20,
        )
        req = pending[0]
        self.assertEqual(req["confidence"], 0.3)
        self.assertTrue(req["low_confidence"])
        self.assertGreaterEqual(req["evidence_count"], 1)
        self.assertTrue(req["open_questions"])
        self.assertEqual(req["timeout_seconds"], 5.0)
        self.assertIsNotNone(req["expires_at"])

        await handle.signal(
            "human_approval",
            {
                "approval_id": req["approval_id"],
                "approved": True,
                "note": "approve low-confidence answer",
                "actor": "test-human",
            },
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)
        self.assertEqual(result.status, "completed")
        task = result.task_results[0]
        self.assertEqual(task.status, "completed")
        self.assertEqual(task.approval_status, "approved")
        self.assertEqual(task.confidence, 0.3)
        self.assertTrue(task.low_confidence)
        self.assertTrue(task.answer)

        ledger = self._ledger_lines(run_id)
        notification = next(
            event for event in ledger if event["kind"] == "human_notification"
        )
        self.assertTrue(notification["data"]["low_confidence"])
        self.assertEqual(notification["data"]["confidence"], 0.3)
        self.assertTrue(notification["data"]["open_questions"])
        self.assertEqual(
            sum(1 for event in ledger if event["kind"] == "human_approval"), 1
        )


class ApprovalDeadlineStateTests(unittest.TestCase):
    def test_human_signal_at_deadline_expires_with_late_actor(self) -> None:
        """The deadline branch must not accept a signal at/after ``expires_at``."""

        plan = load_plan(ROOT / "plans" / "single_agent_v1.json")
        policy = replace(
            load_policy(ROOT / "plans" / "policy_single_agent_v1.json"),
            require_human_approval=True,
            approval_timeout_seconds=5.0,
            min_answer_confidence=0.0,
        )
        work = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=1)[0]
        spec = plan.steps[0]
        workflow = AttentionOrgWorkflow()
        workflow._initialized = True
        workflow._plan = plan
        workflow._policy = policy
        workflow._steps_by_id = {step.id: step for step in plan.steps}
        workflow._agents_by_id = {agent.id: agent for agent in plan.agents}
        workflow._now = lambda: 100.0  # type: ignore[method-assign]
        task = _TaskState(work_order=work, status="awaiting_approval", started_at=100.0)
        step = _StepState(
            work_id=work.work_id,
            step_id=spec.id,
            status="awaiting_approval",
            started_at=100.0,
            finished_at=100.0,
        )
        step.output = StepOutput(
            summary="test summary",
            evidence=[EvidenceItem(claim="c", quote="q", source="P1")],
            confidence=0.9,
            open_questions=[],
            answer=f"mock-answer:{work.work_id}",
            blocked_reason=None,
        )
        task.steps[spec.id] = step
        workflow._tasks = {work.work_id: task}
        workflow._request_approval(task, step, 100.0)
        req = workflow._approvals["approval-0001"]
        self.assertEqual(req.expires_at, 105.0)
        self.assertEqual(req.status, "pending")

        workflow._now = lambda: 105.0  # type: ignore[method-assign]
        workflow._decide_approval("approval-0001", True, "too late", "late-human")

        self.assertEqual(req.status, "expired")
        self.assertEqual(req.decided_by, "system")
        self.assertEqual(
            req.decision_note,
            "approval deadline passed before the human signal was processed",
        )
        self.assertEqual(task.status, "expired")
        self.assertEqual(step.status, "expired")
        self.assertEqual(step.error, "approval timed out")
        kinds = [event.kind for event in workflow._ledger]
        self.assertIn("approval_expired", kinds)
        self.assertIn("task_expired", kinds)
        self.assertNotIn("human_approval", kinds)
        expired = next(
            event for event in workflow._ledger if event.kind == "approval_expired"
        )
        self.assertEqual(expired.actor_type, "system")
        self.assertEqual(expired.data["late_signal_actor"], "late-human")
        self.assertEqual(expired.data["late_signal_received_at"], 105.0)
        self.assertEqual(expired.data["expires_at"], 105.0)


class ProviderConfigTests(unittest.TestCase):
    def test_deepseek_provider_has_no_hidden_retries_by_default(self) -> None:
        old_key = os.environ.get("DEEPSEEK_API_KEY")
        old_retries = os.environ.get("DEEPSEEK_MAX_RETRIES")
        try:
            os.environ["DEEPSEEK_API_KEY"] = "unit-test-key"
            os.environ.pop("DEEPSEEK_MAX_RETRIES", None)
            self.assertEqual(DeepSeekProvider()._client.max_retries, 0)
            os.environ["DEEPSEEK_MAX_RETRIES"] = "2"
            self.assertEqual(DeepSeekProvider()._client.max_retries, 2)
        finally:
            if old_key is None:
                os.environ.pop("DEEPSEEK_API_KEY", None)
            else:
                os.environ["DEEPSEEK_API_KEY"] = old_key
            if old_retries is None:
                os.environ.pop("DEEPSEEK_MAX_RETRIES", None)
            else:
                os.environ["DEEPSEEK_MAX_RETRIES"] = old_retries


class PlanValidationTests(unittest.TestCase):
    def _with_reconcile(self, **changes):
        plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        return replace(
            plan,
            steps=[
                replace(step, **changes) if step.id == "reconcile" else step
                for step in plan.steps
            ],
        )

    def test_step_setting_validation_errors_are_clear(self) -> None:
        cases = [
            ({"upstream_fields": ["summary", "secret"]}, "unsupported upstream field"),
            ({"upstream_fields": "summary"}, "upstream_fields must be"),
            ({"timeout_seconds": 0.0}, "timeout_seconds"),
            ({"timeout_seconds": -5.0}, "timeout_seconds"),
            ({"max_attempts": 0}, "max_attempts"),
            ({"max_attempts": 1.5}, "max_attempts"),
        ]
        for changes, expected in cases:
            with self.subTest(changes=changes):
                with self.assertRaises(PlanError) as ctx:
                    validate_plan(self._with_reconcile(**changes))
                self.assertIn(expected, str(ctx.exception))

    def test_policy_compression_attempts_are_validated(self) -> None:
        policy = load_policy(ROOT / "plans" / "policy_homeostatic_v1.json")
        for value in (-1, 1.5, True):
            with self.subTest(value=value):
                with self.assertRaises(PlanError) as ctx:
                    validate_policy(replace(policy, max_compression_attempts=value))
                self.assertIn("max_compression_attempts", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
