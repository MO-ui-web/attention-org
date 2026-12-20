"""Start the Temporal Worker for AttentionOrg v1."""

from __future__ import annotations

import asyncio
import os

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import compress_agent_context, run_agent_step, write_run_artifacts
from .workflows import AttentionOrgWorkflow

TASK_QUEUE_DEFAULT = "attention-org-v1"


async def main() -> None:
    address = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    task_queue = os.environ.get("TASK_QUEUE", TASK_QUEUE_DEFAULT)
    client = await Client.connect(address)
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[AttentionOrgWorkflow],
        activities=[run_agent_step, compress_agent_context, write_run_artifacts],
        max_concurrent_activities=int(os.environ.get("MAX_CONCURRENT_ACTIVITIES", "8")),
    )
    print(
        f"AttentionOrg worker listening on task queue {task_queue!r} at {address}",
        flush=True,
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
