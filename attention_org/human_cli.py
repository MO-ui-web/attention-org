"""Human operator CLI for approvals, interruptions, notes, and inspection."""

from __future__ import annotations

import argparse
import asyncio
import json
import os

from temporalio.client import Client


def _print(obj: object) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True))


async def _handle(args: argparse.Namespace, client: Client):
    return client.get_workflow_handle(args.workflow_id)


async def run(args: argparse.Namespace) -> None:
    client = await Client.connect(args.server, namespace=args.namespace)
    handle = await _handle(args, client)
    if args.command == "status":
        _print(await handle.query("get_status"))
        return
    if args.command == "approvals":
        _print(await handle.query("get_pending_approvals"))
        return
    if args.command == "ledger":
        _print(await handle.query("get_ledger"))
        return
    if args.command == "approve" or args.command == "reject":
        payload = {
            "approval_id": args.approval_id,
            "approved": args.command == "approve",
            "note": args.note,
            "actor": args.actor,
        }
        await handle.signal("human_approval", payload)
        print(f"Sent {args.command} for {args.approval_id}")
        return
    if args.command == "interrupt":
        payload = {
            "work_id": args.work_id,
            "reason": args.reason,
            "actor": args.actor,
        }
        await handle.signal("human_interrupt", payload)
        print(f"Sent interrupt for {args.work_id}")
        return
    if args.command == "resume":
        payload = {
            "work_id": args.work_id,
            "note": args.note,
            "actor": args.actor,
        }
        pause_epoch = args.pause_epoch
        if pause_epoch is None:
            # Best-effort: use the current pause epoch. A caller holding an old
            # epoch can still pass --pause-epoch explicitly and be rejected.
            try:
                status = await handle.query("get_status")
                task = (status.get("tasks") or {}).get(args.work_id) or {}
                pause_epoch = task.get("pause_epoch")
            except Exception:
                pause_epoch = None
        if pause_epoch is not None:
            payload["pause_epoch"] = pause_epoch
        await handle.signal("human_resume", payload)
        print(f"Sent resume for {args.work_id} (pause_epoch={pause_epoch})")
        return
    if args.command == "note":
        payload = {
            "work_id": args.work_id,
            "text": args.text,
            "actor": args.actor,
        }
        await handle.signal("human_note", payload)
        print("Logged human note")
        return
    raise SystemExit(f"unknown command {args.command}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="AttentionOrg human operator CLI")
    parser.add_argument("--server", default=os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    parser.add_argument("--namespace", default="default")
    sub = parser.add_subparsers(dest="command", required=True)

    def add_workflow_id(p: argparse.ArgumentParser) -> None:
        p.add_argument("--workflow-id", required=True)

    p = sub.add_parser("status")
    add_workflow_id(p)
    p = sub.add_parser("approvals")
    add_workflow_id(p)
    p = sub.add_parser("ledger")
    add_workflow_id(p)

    for command in ("approve", "reject"):
        p = sub.add_parser(command)
        add_workflow_id(p)
        p.add_argument("--approval-id", required=True)
        p.add_argument("--note", default=None)
        p.add_argument("--actor", default="human-operator")

    p = sub.add_parser("interrupt")
    add_workflow_id(p)
    p.add_argument("--work-id", required=True)
    p.add_argument("--reason", default="human interrupt")
    p.add_argument("--actor", default="human-operator")

    p = sub.add_parser("resume")
    add_workflow_id(p)
    p.add_argument("--work-id", required=True)
    p.add_argument("--pause-epoch", type=int, default=None)
    p.add_argument("--note", default=None)
    p.add_argument("--actor", default="human-operator")

    p = sub.add_parser("note")
    add_workflow_id(p)
    p.add_argument("--text", required=True)
    p.add_argument("--work-id", default=None)
    p.add_argument("--actor", default="human-operator")
    return parser


if __name__ == "__main__":
    asyncio.run(run(build_parser().parse_args()))
