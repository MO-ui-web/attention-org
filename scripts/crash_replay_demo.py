"""Worker-crash and deterministic-replay evidence for AttentionOrg v1.

This is a recovery test, not a model-quality experiment. It runs a persistent
local Temporal dev server, starts a real Worker subprocess, starts a workflow,
hard-kills the Worker while an Activity is in flight, restarts the Worker, and
checks that the durable lease state survives and the workflow finishes. Then
it fetches the Event History and replays it with Temporal's Replayer.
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

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from temporalio.client import Client, WorkflowHistory  # noqa: E402
from temporalio.worker import Replayer  # noqa: E402

from attention_org.data import load_work_orders  # noqa: E402
from attention_org.models import AttentionOrgInput  # noqa: E402
from attention_org.plan import load_plan, load_policy  # noqa: E402
from attention_org.workflows import AttentionOrgWorkflow  # noqa: E402

TASK_QUEUE = "attention-org-recovery"
STEP_TIMEOUT_SECONDS = 8.0
MOCK_LATENCY_SECONDS = 3.0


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
                f"process exited before log marker {needle!r}: {path.read_text(errors='replace')[-2000:]}"
            )
        if path.exists() and needle in path.read_text(errors="replace"):
            return
        time.sleep(0.1)
    raise RuntimeError(f"log marker {needle!r} not seen in {path}")


def _clean_env(address: str, latency: float) -> dict[str, str]:
    env = dict(os.environ)
    env.pop("DEEPSEEK_API_KEY", None)
    env["TEMPORAL_ADDRESS"] = address
    env["TASK_QUEUE"] = TASK_QUEUE
    env["MOCK_LATENCY_SECONDS"] = str(latency)
    env["PYTHONPATH"] = str(ROOT)
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def _compact_status(status: dict) -> dict:
    agents = {}
    for agent_id, agent in status.get("agents", {}).items():
        if agent.get("active_lease_id"):
            agents[agent_id] = {
                "active_lease_id": agent["active_lease_id"],
                "active_kind": agent.get("active_kind"),
                "focus_fraction": agent.get("focus_fraction"),
            }
    tasks = {}
    for work_id, task in status.get("tasks", {}).items():
        tasks[work_id] = {
            "status": task.get("status"),
            "paused": task.get("paused"),
            "steps": task.get("steps"),
            "step_details": task.get("step_details"),
        }
    return {
        "event_version": status.get("event_version"),
        "ledger_count": status.get("ledger_count"),
        "agents": agents,
        "tasks": tasks,
    }


def _active_lease_ids(status: dict) -> list[str]:
    return [
        agent["active_lease_id"]
        for agent in status.get("agents", {}).values()
        if agent.get("active_lease_id")
    ]


def _terminate(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


async def run(args: argparse.Namespace) -> None:
    run_id = args.run_id or "crash-recovery-" + datetime.now(timezone.utc).strftime(
        "%Y%m%d-%H%M%S"
    )
    run_dir = ROOT / "runs" / run_id
    if run_dir.exists():
        raise SystemExit(f"run directory already exists: {run_dir}")
    run_dir.mkdir(parents=True)
    logs_dir = run_dir / "process_logs"
    logs_dir.mkdir()

    plan = load_plan(ROOT / "plans" / "single_agent_v1.json")
    plan = replace(
        plan,
        steps=[replace(step, timeout_seconds=STEP_TIMEOUT_SECONDS) for step in plan.steps],
    )
    policy = load_policy(ROOT / "plans" / "policy_single_agent_v1.json")
    policy = replace(
        policy,
        provider="mock",
        model="mock",
        controller_mode="homeostatic",
        require_human_approval=False,
        max_concurrent_leases=1,
    )
    orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=1)
    inp = AttentionOrgInput(
        run_id=run_id,
        work_orders=orders,
        plan=plan,
        policy=policy,
        artifact_root=str(ROOT / "runs"),
    )

    cli = _find_cli()
    port = _free_port()
    address = f"127.0.0.1:{port}"
    db_dir = tempfile.TemporaryDirectory(prefix="attention-org-recovery-")
    server = None
    worker1 = None
    worker2 = None
    server_log = None
    worker1_log = None
    worker2_log = None
    evidence: dict = {
        "run_id": run_id,
        "address": address,
        "task_queue": TASK_QUEUE,
        "step_timeout_seconds": STEP_TIMEOUT_SECONDS,
        "mock_latency_seconds": MOCK_LATENCY_SECONDS,
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        server_log = (logs_dir / "server.log").open("w", encoding="utf-8")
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

        worker1_log = (logs_dir / "worker1.log").open("w", encoding="utf-8")
        worker1 = subprocess.Popen(
            [sys.executable, "-m", "attention_org.worker"],
            cwd=str(ROOT),
            env=_clean_env(address, MOCK_LATENCY_SECONDS),
            stdout=worker1_log,
            stderr=subprocess.STDOUT,
        )
        _wait_for_log(logs_dir / "worker1.log", "listening", worker1)

        client = await Client.connect(address)
        handle = await client.start_workflow(
            AttentionOrgWorkflow.run,
            inp,
            id=run_id,
            task_queue=TASK_QUEUE,
        )

        status_before = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                status = await handle.query("get_status")
            except Exception:
                status = None
            if status and _active_lease_ids(status):
                status_before = status
                break
            await asyncio.sleep(0.1)
        if status_before is None:
            raise RuntimeError("workflow did not reach an active lease before timeout")
        evidence["status_before_kill"] = _compact_status(status_before)

        worker1.kill()
        worker1.wait(timeout=10)
        worker1_log.close()
        worker1_log = None
        evidence["worker1_killed"] = True

        worker2_log = (logs_dir / "worker2.log").open("w", encoding="utf-8")
        worker2 = subprocess.Popen(
            [sys.executable, "-m", "attention_org.worker"],
            cwd=str(ROOT),
            env=_clean_env(address, MOCK_LATENCY_SECONDS),
            stdout=worker2_log,
            stderr=subprocess.STDOUT,
        )
        _wait_for_log(logs_dir / "worker2.log", "listening", worker2)

        status_after = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                candidate = await handle.query("get_status")
            except Exception:
                candidate = None
            if candidate and _active_lease_ids(candidate):
                status_after = candidate
                break
            if candidate and all(
                task.get("status") == "completed"
                for task in candidate.get("tasks", {}).values()
            ):
                status_after = candidate
                break
            await asyncio.sleep(0.1)
        if status_after is None:
            raise RuntimeError("could not query recovered workflow state")
        evidence["status_after_restart"] = _compact_status(status_after)
        evidence["active_lease_ids_before"] = _active_lease_ids(status_before)
        evidence["active_lease_ids_after"] = _active_lease_ids(status_after)
        evidence["lease_state_persisted"] = (
            evidence["active_lease_ids_before"] == evidence["active_lease_ids_after"]
            and bool(evidence["active_lease_ids_after"])
        )

        result = await asyncio.wait_for(handle.result(), timeout=90)
        evidence["result_status"] = result.status
        evidence["task_results"] = [
            {
                "work_id": item.work_id,
                "status": item.status,
                "answer": item.answer,
                "prompt_tokens": item.prompt_tokens,
                "completion_tokens": item.completion_tokens,
                "step_statuses": item.step_statuses,
            }
            for item in result.task_results
        ]

        history = await handle.fetch_history()
        (run_dir / "workflow_history.json").write_text(history.to_json(), encoding="utf-8")
        replayer = Replayer(workflows=[AttentionOrgWorkflow])
        try:
            await replayer.replay_workflow(history)
            evidence["replay_success"] = True
            evidence["replay_error"] = None
        except Exception as exc:  # noqa: BLE001
            evidence["replay_success"] = False
            evidence["replay_error"] = f"{type(exc).__name__}: {exc}"

        ledger = [
            json.loads(line)
            for line in (run_dir / "ledger.jsonl").read_text(encoding="utf-8").splitlines()
        ]
        lease_grants = [event for event in ledger if event["kind"] == "lease_granted"]
        evidence["lease_granted_count"] = len(lease_grants)
        evidence["ledger_event_counts"] = {
            kind: sum(1 for event in ledger if event["kind"] == kind)
            for kind in sorted({event["kind"] for event in ledger})
        }
        evidence["finished_at"] = datetime.now(timezone.utc).isoformat()
        evidence["critical_checks"] = {
            "workflow_completed": result.status == "completed",
            "lease_survived_worker_crash": evidence["lease_state_persisted"],
            "single_attention_lease_for_one_step": len(lease_grants) == 1,
            "replay_succeeded": evidence["replay_success"],
        }
        (run_dir / "recovery_evidence.json").write_text(
            json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(json.dumps(evidence["critical_checks"], indent=2))
        print(f"evidence: {run_dir / 'recovery_evidence.json'}")
    finally:
        _terminate(worker2)
        _terminate(worker1)
        _terminate(server)
        for log in (worker2_log, worker1_log, server_log):
            if log is not None:
                log.close()
        db_dir.cleanup()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Worker crash + replay demonstration")
    parser.add_argument("--run-id", default=None)
    return parser


if __name__ == "__main__":
    asyncio.run(run(build_parser().parse_args()))
