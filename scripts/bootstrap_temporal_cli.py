"""Ensure the Temporal dev-server CLI has been downloaded.

The Python SDK downloads the same upstream Temporal CLI that the tests and
evaluation harness use. Starting and immediately stopping a local environment
is the simplest public way to trigger that cache population.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path

from temporalio.testing import WorkflowEnvironment

ROOT = Path(__file__).resolve().parent.parent


async def main() -> None:
    dest = ROOT / ".temporal-cli"
    dest.mkdir(parents=True, exist_ok=True)
    env = await WorkflowEnvironment.start_local(
        download_dest_dir=str(dest),
        dev_server_startup_timeout=timedelta(seconds=180),
    )
    try:
        print(f"Temporal CLI is ready in {dest}")
    finally:
        await env.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
