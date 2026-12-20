"""Approval-pending worker crash recovery demonstration.

This is a *recovery* experiment, not a model-quality evaluation. It uses the
mock provider and a persistent local Temporal dev server. Three single-step
workflows park at the final human-approval gate with nothing in flight:

1. ``approve``: kill the Worker while the approval is pending, restart it,
   verify the exact pending approval survives, send the approval Signal, and
   require the workflow to complete.
2. ``expire``: kill the Worker again while a second approval is pending,
   restart it, leave the approval unanswered, and require the durable timer to
   expire the order after recovery.
3. ``downtime``: kill the Worker while a third approval is pending and keep it
   down past the approval deadline; after restart the order must still be
   expired and no approval must remain pending.

All Event Histories are replayed with Temporal's Replayer. Evidence is written
to ``runs/<run-id>/approval_recovery_evidence.json``.

Scope: mock single-step workflows, local server, pending-approval worker crash.
It does not prove production durability, real-human behavior, or that an
in-flight model call is cancelled; the separate ``crash_replay_demo.py`` covers
in-flight inference-lease recovery.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from temporalio.client import Client  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from attention_org.data import load_work_orders  # noqa: E402
from attention_org.models import AttentionOrgInput  # noqa: E402
from attention_org.plan import load_plan, load_policy  # noqa: E402
from attention_org.workflows import AttentionOrgWorkflow  # noqa: E402

TASK_QUEUE = "attention-org-approval-recovery"
# Long enough that a worker kill/restart does not race the approval deadline in
# the approve case; the expire case still waits the full durable timeout.
APPROVAL_TIMEOUT_SECONDS = 30.0
# Short deadline for the case where the worker stays down past expiry.
DOWNTIME_EXPIRY_TIMEOUT_SECONDS = 5.0
MOCK_LATENCY_SECONDS = 0.2


def _find_cli() -> Path:
    candidates = sorted((ROOT / ".temporal-cli").glob("temporal-sdk-python-*.exe"))
    if not candidates:
        raise SystemExit(
            "Temporal CLI not found in .temporal-cli. "
            "Run: .\\.venv\\Scripts\\python.exe scripts\\bootstrap_temporal_cli.py"
        )
    return candidates[-1]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_port(port: int, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"Temporal server did not listen on port {port}")


def _wait_for_log(path: Path, needle: str, process: subprocess.Popen, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"process exited before log marker {needle!r}: "
                f"{path.read_text(errors='replace')[-2000:]}"
            )
        if path.exists() and needle in path.read_text(errors="replace"):
            return
        time.sleep(0.1)
    raise RuntimeError(f"log marker {needle!r} not seen in {path}")


def _clean_env(address: str) -> dict[str, str]:
    env = dict(os.environ)
    env.pop("DEEPSEEK_API_KEY", None)
    env["TEMPORAL_ADDRESS"] = address
    env["TASK_QUEUE"] = TASK_QUEUE
    env["MOCK_LATENCY_SECONDS"] = str(MOCK_LATENCY_SECONDS)
    env["PYTHONPATH"] = str(ROOT)
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def _terminate(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


async def _start_worker(address: str, log_path: Path) -> tuple[subprocess.Popen, Any]:
    log = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, "-m", "attention_org.worker"],
        cwd=str(ROOT),
        env=_clean_env(address),
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    _wait_for_log(log_path, "listening", process)
    return process, log


def _kill_worker(process, log) -> None:
    process.kill()
    process.wait(timeout=10)
    try:
        log.close()
    except Exception:
        pass


def _compact_status(status: dict[str, Any], work_id: str) -> dict[str, Any]:
    task = (status.get("tasks") or {}).get(work_id, {})
    return {
        "task_status": task.get("status"),
        "paused": task.get("paused"),
        "steps": task.get("steps"),
        "active_leases": {
            agent_id: agent.get("active_lease_id")
            for agent_id, agent in (status.get("agents") or {}).items()
            if agent.get("active_lease_id")
        },
        "pending_approvals": status.get("pending_approvals"),
        "ledger_count": status.get("ledger_count"),
    }


async def _wait_for_pending(
    handle: Any, *, timeout: float = 30.0
) -> tuple[dict[str, Any], dict[str, Any]]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            pending = await handle.query("get_pending_approvals")
        except Exception:
            pending = []
        if len(pending) == 1:
            return pending[0], await handle.query("get_status")
        await asyncio.sleep(0.1)
    raise RuntimeError("workflow did not reach a pending approval before timeout")


def _base_inputs(
    run_id: str,
    artifact_root: Path,
    *,
    approval_timeout_seconds: float = APPROVAL_TIMEOUT_SECONDS,
) -> tuple[AttentionOrgInput, Any]:
    plan = load_plan(ROOT / "plans" / "single_agent_v1.json")
    policy = replace(
        load_policy(ROOT / "plans" / "policy_single_agent_v1.json"),
        provider="mock",
        model="mock",
        controller_mode="static",
        require_human_approval=True,
        approval_timeout_seconds=approval_timeout_seconds,
        max_concurrent_leases=1,
    )
    orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=1)
    inp = AttentionOrgInput(
        run_id=run_id,
        work_orders=orders,
        plan=plan,
        policy=policy,
        artifact_root=str(artifact_root),
    )
    return inp, policy


async def _replay(handle: Any) -> tuple[bool, str | None, str]:
    history = await handle.fetch_history()
    replayer = Replayer(workflows=[AttentionOrgWorkflow])
    try:
        await replayer.replay_workflow(history)
        return True, None, history.to_json()
    except Exception as exc:  # noqa: BLE001
        return False, f"{type(exc).__name__}: {exc}", history.to_json()


async def run(args: argparse.Namespace) -> None:
    run_id = args.run_id or "approval-recovery-" + datetime.now(timezone.utc).strftime(
        "%Y%m%d-%H%M%S"
    )
    run_dir = ROOT / "runs" / run_id
    if run_dir.exists():
        raise SystemExit(f"run directory already exists: {run_dir}")
    run_dir.mkdir(parents=True)
    logs_dir = run_dir / "process_logs"
    logs_dir.mkdir()

    cli = _find_cli()
    port = _free_port()
    address = f"127.0.0.1:{port}"
    db_dir = tempfile.TemporaryDirectory(prefix="attention-org-approval-recovery-")
    server = None
    workers: list[subprocess.Popen] = []
    logs: list[Any] = []
    evidence: dict[str, Any] = {
        "run_id": run_id,
        "address": address,
        "task_queue": TASK_QUEUE,
        "approval_timeout_seconds": APPROVAL_TIMEOUT_SECONDS,
        "mock_latency_seconds": MOCK_LATENCY_SECONDS,
        "scope": (
            "mock single-step pending-approval worker crash; not production durability, "
            "not in-flight model cancellation, not real-human behavior"
        ),
        "started_at": datetime.now(timezone.utc).isoformat(),
        "cases": {},
    }
    try:
        server_log = (logs_dir / "server.log").open("w", encoding="utf-8")
        logs.append(server_log)
        server = subprocess.Popen(
            [
                str(cli),
                "server",
                "start-dev",
                "--headless",
                "--ip",
                "127.0.0.1",
                "--port",
                str(port),
                "--db-filename",
                str(Path(db_dir.name) / "temporal.db"),
            ],
            cwd=str(ROOT),
            stdout=server_log,
            stderr=subprocess.STDOUT,
        )
        _wait_for_port(port)
        client = await Client.connect(address)

        worker, log = await _start_worker(address, logs_dir / "worker1.log")
        workers.append(worker)
        logs.append(log)

        # ------------------------------------------------------------------
        # Case A: pending approval -> kill worker -> restart -> approve
        # ------------------------------------------------------------------
        inp_a, _policy_a = _base_inputs("approve", run_dir)
        work_id = inp_a.work_orders[0].work_id
        handle_a = await client.start_workflow(
            AttentionOrgWorkflow.run,
            inp_a,
            id=f"{run_id}-approve",
            task_queue=TASK_QUEUE,
        )
        pending_a_before, status_a_before = await _wait_for_pending(handle_a)
        kill_a_started = time.monotonic()
        case_a: dict[str, Any] = {
            "work_id": work_id,
            "approval_before_crash": {
                "approval_id": pending_a_before.get("approval_id"),
                "expires_at": pending_a_before.get("expires_at"),
                "status": pending_a_before.get("status"),
                "answer": pending_a_before.get("answer"),
                "confidence": pending_a_before.get("confidence"),
                "evidence_count": pending_a_before.get("evidence_count"),
            },
            "status_before_kill": _compact_status(status_a_before, work_id),
        }
        _kill_worker(worker, log)
        evidence["case_a_worker_killed"] = True
        worker2, log2 = await _start_worker(address, logs_dir / "worker2.log")
        workers.append(worker2)
        logs.append(log2)
        case_a["restart_seconds"] = round(time.monotonic() - kill_a_started, 3)

        pending_a_after, status_a_after = await _wait_for_pending(handle_a)
        case_a["approval_after_restart"] = {
            "approval_id": pending_a_after.get("approval_id"),
            "expires_at": pending_a_after.get("expires_at"),
            "status": pending_a_after.get("status"),
        }
        case_a["status_after_restart"] = _compact_status(status_a_after, work_id)
        case_a["pending_approval_survived"] = (
            pending_a_before.get("approval_id") == pending_a_after.get("approval_id")
            and pending_a_before.get("expires_at") == pending_a_after.get("expires_at")
            and pending_a_after.get("status") == "pending"
        )
        await handle_a.signal(
            "human_approval",
            {
                "approval_id": pending_a_after["approval_id"],
                "approved": True,
                "note": "approved after worker restart",
                "actor": "recovery-demo-human",
            },
        )
        result_a = await asyncio.wait_for(handle_a.result(), timeout=60)
        case_a["result_status"] = result_a.status
        case_a["task_status"] = result_a.task_results[0].status
        case_a["task_answer"] = result_a.task_results[0].answer
        replay_a_ok, replay_a_err, history_a = await _replay(handle_a)
        case_a["replay_succeeded"] = replay_a_ok
        case_a["replay_error"] = replay_a_err
        (run_dir / "approve_workflow_history.json").write_text(history_a, encoding="utf-8")
        case_a["approval_id"] = pending_a_after["approval_id"]
        evidence["cases"]["approve_after_restart"] = case_a

        # ------------------------------------------------------------------
        # Case B: pending approval -> kill worker again -> restart -> expire
        # ------------------------------------------------------------------
        inp_b, _policy_b = _base_inputs("expire", run_dir)
        handle_b = await client.start_workflow(
            AttentionOrgWorkflow.run,
            inp_b,
            id=f"{run_id}-expire",
            task_queue=TASK_QUEUE,
        )
        pending_b_before, status_b_before = await _wait_for_pending(handle_b)
        kill_b_started = time.monotonic()
        case_b: dict[str, Any] = {
            "work_id": work_id,
            "approval_before_crash": {
                "approval_id": pending_b_before.get("approval_id"),
                "expires_at": pending_b_before.get("expires_at"),
                "status": pending_b_before.get("status"),
            },
            "status_before_kill": _compact_status(status_b_before, work_id),
        }
        _kill_worker(worker2, log2)
        evidence["case_b_worker_killed"] = True
        worker3, log3 = await _start_worker(address, logs_dir / "worker3.log")
        workers.append(worker3)
        logs.append(log3)
        case_b["restart_seconds"] = round(time.monotonic() - kill_b_started, 3)

        pending_b_after, status_b_after = await _wait_for_pending(handle_b)
        case_b["approval_after_restart"] = {
            "approval_id": pending_b_after.get("approval_id"),
            "expires_at": pending_b_after.get("expires_at"),
            "status": pending_b_after.get("status"),
        }
        case_b["status_after_restart"] = _compact_status(status_b_after, work_id)
        case_b["pending_approval_survived"] = (
            pending_b_before.get("approval_id") == pending_b_after.get("approval_id")
            and pending_b_before.get("expires_at") == pending_b_after.get("expires_at")
            and pending_b_after.get("status") == "pending"
        )
        result_b = await asyncio.wait_for(handle_b.result(), timeout=60)
        history_b = await handle_b.fetch_history()
        (run_dir / "expire_workflow_history.json").write_text(
            history_b.to_json(), encoding="utf-8"
        )
        replay_b = Replayer(workflows=[AttentionOrgWorkflow])
        try:
            await replay_b.replay_workflow(history_b)
            replay_b_ok, replay_b_err = True, None
        except Exception as exc:  # noqa: BLE001
            replay_b_ok, replay_b_err = False, f"{type(exc).__name__}: {exc}"
        ledger_b = [
            json.loads(line)
            for line in (run_dir / "expire" / "ledger.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        expired_events = [event for event in ledger_b if event["kind"] == "approval_expired"]
        human_approval_events = [
            event for event in ledger_b if event["kind"] == "human_approval"
        ]
        case_b["result_status"] = result_b.status
        case_b["task_status"] = result_b.task_results[0].status
        case_b["approval_expired_events"] = len(expired_events)
        case_b["human_approval_events"] = len(human_approval_events)
        case_b["expired_after_restart"] = (
            result_b.status == "completed_with_errors"
            and result_b.task_results[0].status == "expired"
            and len(expired_events) == 1
            and len(human_approval_events) == 0
        )
        case_b["replay_succeeded"] = replay_b_ok
        case_b["replay_error"] = replay_b_err
        evidence["cases"]["expire_after_restart"] = case_b

        # ------------------------------------------------------------------
        # Case C: worker stays down past the approval deadline, then restarts
        # ------------------------------------------------------------------
        inp_c, _policy_c = _base_inputs(
            "downtime",
            run_dir,
            approval_timeout_seconds=DOWNTIME_EXPIRY_TIMEOUT_SECONDS,
        )
        handle_c = await client.start_workflow(
            AttentionOrgWorkflow.run,
            inp_c,
            id=f"{run_id}-downtime",
            task_queue=TASK_QUEUE,
        )
        pending_c_before, status_c_before = await _wait_for_pending(handle_c)
        case_c: dict[str, Any] = {
            "work_id": work_id,
            "approval_timeout_seconds": DOWNTIME_EXPIRY_TIMEOUT_SECONDS,
            "approval_before_crash": {
                "approval_id": pending_c_before.get("approval_id"),
                "expires_at": pending_c_before.get("expires_at"),
                "status": pending_c_before.get("status"),
            },
            "status_before_kill": _compact_status(status_c_before, work_id),
        }
        _kill_worker(worker3, log3)
        evidence["case_c_worker_killed"] = True
        wait_seconds = max(
            0.0,
            float(pending_c_before["expires_at"]) - time.time() + 1.5,
        )
        case_c["slept_past_deadline_seconds"] = round(wait_seconds, 3)
        await asyncio.sleep(wait_seconds)
        worker4, log4 = await _start_worker(address, logs_dir / "worker4.log")
        workers.append(worker4)
        logs.append(log4)

        result_c = await asyncio.wait_for(handle_c.result(), timeout=60)
        history_c = await handle_c.fetch_history()
        (run_dir / "downtime_workflow_history.json").write_text(
            history_c.to_json(), encoding="utf-8"
        )
        replay_c = Replayer(workflows=[AttentionOrgWorkflow])
        try:
            await replay_c.replay_workflow(history_c)
            replay_c_ok, replay_c_err = True, None
        except Exception as exc:  # noqa: BLE001
            replay_c_ok, replay_c_err = False, f"{type(exc).__name__}: {exc}"
        ledger_c = [
            json.loads(line)
            for line in (run_dir / "downtime" / "ledger.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
        ]
        expired_c = [event for event in ledger_c if event["kind"] == "approval_expired"]
        human_c = [event for event in ledger_c if event["kind"] == "human_approval"]
        status_c_after = await handle_c.query("get_status")
        pending_c_after = await handle_c.query("get_pending_approvals")
        case_c["result_status"] = result_c.status
        case_c["task_status"] = result_c.task_results[0].status
        case_c["pending_approvals_after_restart"] = len(pending_c_after)
        case_c["task_status_after_restart"] = status_c_after["tasks"][work_id]["status"]
        case_c["approval_expired_events"] = len(expired_c)
        case_c["human_approval_events"] = len(human_c)
        case_c["expired_during_worker_downtime"] = (
            result_c.status == "completed_with_errors"
            and result_c.task_results[0].status == "expired"
            and len(pending_c_after) == 0
            and status_c_after["tasks"][work_id]["status"] == "expired"
            and len(expired_c) == 1
            and len(human_c) == 0
        )
        case_c["replay_succeeded"] = replay_c_ok
        case_c["replay_error"] = replay_c_err
        evidence["cases"]["expire_during_worker_downtime"] = case_c

        evidence["finished_at"] = datetime.now(timezone.utc).isoformat()
        evidence["critical_checks"] = {
            "pending_approval_survived_first_worker_crash": case_a[
                "pending_approval_survived"
            ],
            "approved_after_restart_completed": (
                result_a.status == "completed"
                and result_a.task_results[0].status == "completed"
                and case_a["task_answer"] == f"mock-answer:{work_id}"
            ),
            "pending_approval_survived_second_worker_crash": case_b[
                "pending_approval_survived"
            ],
            "expired_after_restart": case_b["expired_after_restart"],
            "expired_while_worker_down_past_deadline": case_c[
                "expired_during_worker_downtime"
            ],
            "replay_succeeded_all_workflows": bool(
                replay_a_ok and replay_b_ok and replay_c_ok
            ),
        }
        evidence["all_checks_passed"] = all(evidence["critical_checks"].values())
        (run_dir / "approval_recovery_evidence.json").write_text(
            json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(json.dumps(evidence["critical_checks"], indent=2))
        print(f"evidence: {run_dir / 'approval_recovery_evidence.json'}")
        if not evidence["all_checks_passed"]:
            raise SystemExit(1)
    finally:
        for worker in workers:
            _terminate(worker)
        _terminate(server)
        for log in logs:
            try:
                log.close()
            except Exception:
                pass
        db_dir.cleanup()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Pending-approval worker crash recovery demonstration"
    )
    parser.add_argument("--run-id", default=None)
    return parser


if __name__ == "__main__":
    asyncio.run(run(build_parser().parse_args()))
