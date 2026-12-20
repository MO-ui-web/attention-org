"""Temporal Activities: the only place with I/O."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

from temporalio import activity

from .models import (
    AgentCallInput,
    ArtifactInput,
    CompressionCallInput,
    LLMCallResult,
)
from .providers import get_provider


@activity.defn
async def run_agent_step(request: AgentCallInput) -> LLMCallResult:
    """Call one fresh, role-scoped agent and return its JSON text and usage."""

    provider = get_provider(request.provider)
    return await asyncio.to_thread(provider.run_step, request)


@activity.defn
async def compress_agent_context(request: CompressionCallInput) -> LLMCallResult:
    """Compress direct upstream handoffs with one bounded model call."""

    provider = get_provider(request.provider)
    return await asyncio.to_thread(provider.compress_context, request)


_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8", newline="\n")
    tmp.replace(path)


def _write_artifacts(request: ArtifactInput) -> str:
    import base64
    import zlib

    if not _RUN_ID_RE.fullmatch(request.run_id):
        raise ValueError("run_id contains unsupported path characters")
    root = Path(request.artifact_root).resolve()
    run_dir = (root / request.run_id).resolve()
    if root not in run_dir.parents:
        raise ValueError("run directory escapes artifact root")
    run_dir.mkdir(parents=True, exist_ok=True)
    steps = request.steps
    if request.steps_zlib_b64:
        try:
            decoded = zlib.decompress(base64.b64decode(request.steps_zlib_b64))
            steps = json.loads(decoded.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"could not decode compressed step artifacts: {exc}") from exc
        if not isinstance(steps, list):
            raise ValueError("compressed step artifacts must decode to a list")

    _atomic_write(
        run_dir / "result.json",
        json.dumps(request.result, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
    )
    ledger_text = "".join(
        json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n"
        for event in request.ledger
    )
    _atomic_write(run_dir / "ledger.jsonl", ledger_text)
    transcript_text = "".join(
        json.dumps(step, ensure_ascii=False, sort_keys=True) + "\n"
        for step in steps
    )
    _atomic_write(run_dir / "steps.jsonl", transcript_text)
    _atomic_write(
        run_dir / "metadata.json",
        json.dumps(request.metadata, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
    )
    return str(run_dir)


@activity.defn
async def write_run_artifacts(request: ArtifactInput) -> str:
    """Write result, ledger, and step transcripts as a read-only projection."""

    return await asyncio.to_thread(_write_artifacts, request)
