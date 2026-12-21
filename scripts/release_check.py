"""Pre-release hygiene scan for AttentionOrg.

Default scan covers the files that would be committed/published as source:
code, plans, tests, scripts, data JSON, and top-level metadata. Raw run
artifacts are excluded by default because they contain prompts, model outputs,
and local absolute paths. Use ``--include-runs`` only to audit them explicitly.

Checks:
- no Windows user-profile absolute paths (``C:\\Users\\<name>``) or common
  Linux home paths in releaseable text files;
- no obvious secret values (DeepSeek/OpenAI key shapes, credential assignments
  with non-placeholder values);
- optional ``--include-runs`` reports raw artifact exposure and fails on
  personal paths/secret shapes there too;
- policy/preflight sanity: the two order-scenario policies differ only in
  ``controller_mode`` and the data file declares its official-demo provenance.

This is a hygiene check, not a security certification.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_EXCLUDED_DIRS = {
    ".git",
    ".venv",
    ".temporal-cli",
    "__pycache__",
    ".pytest_cache",
    "runs",
    "benchmark_refs",
}
_EXCLUDED_SUFFIXES = {".pyc", ".log", ".parquet", ".db", ".tmp"}
_TEXT_SUFFIXES = {
    ".py",
    ".md",
    ".json",
    ".ps1",
    ".txt",
    ".toml",
    ".yaml",
    ".yml",
    ".ini",
    ".cfg",
    ".gitignore",
    "",
}
_PERSONAL_PATH_RE = re.compile(r"(?:[A-Za-z]:\\\\Users\\\\[^\\/\s\"']+|/home/[^/\s\"']+)")
_SECRET_PATTERNS = [
    ("deepseek_like_key", re.compile(r"sk-[A-Za-z0-9_-]{20,}")),
    ("openai_like_key", re.compile(r"sk-proj-[A-Za-z0-9_-]{20,}")),
    (
        "credential_assignment",
        re.compile(
            r"(?:DEEPSEEK_API_KEY|OPENAI_API_KEY|GITHUB_TOKEN|GH_TOKEN)\s*=\s*(?!['\"]?(?:<[^>]+>|your[-_ ]?(?:key|token)|placeholder|xxx|test)[^'\"\n]*['\"]?)[A-Za-z0-9_\-]{16,}"
        ),
    ),
]
_PLACEHOLDER_HINTS = ("<your", "your-key", "placeholder", "example", "test-key")


def _iter_files(include_runs: bool) -> list[Path]:
    files: list[Path] = []
    for path in ROOT.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(ROOT)
        parts = set(relative.parts)
        if parts & _EXCLUDED_DIRS:
            if not (include_runs and "runs" in parts):
                continue
            if parts & (_EXCLUDED_DIRS - {"runs"}):
                continue
        if path.suffix.lower() in _EXCLUDED_SUFFIXES:
            continue
        if include_runs and path.name == "steps.jsonl":
            files.append(path)
            continue
        if path.suffix.lower() not in _TEXT_SUFFIXES and path.name not in {
            ".gitignore",
            "requirements.txt",
            "requirements-dev.txt",
            "requirements.lock.txt",
        }:
            continue
        files.append(path)
    return sorted(files)


def scan_file(path: Path) -> list[dict[str, object]]:
    findings: list[dict[str, object]] = []
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return findings
    relative = str(path.relative_to(ROOT))
    for match in _PERSONAL_PATH_RE.finditer(text):
        findings.append(
            {"file": relative, "kind": "personal_path", "match": match.group(0)[:80]}
        )
    for name, pattern in _SECRET_PATTERNS:
        for match in pattern.finditer(text):
            value = match.group(0)
            if any(hint in value.lower() for hint in _PLACEHOLDER_HINTS):
                continue
            findings.append(
                {"file": relative, "kind": name, "match": value[:60] + "..."}
            )
    return findings


def check_policy_preflight() -> list[str]:
    from attention_org.plan import load_policy

    errors: list[str] = []
    pairs = [
        (
            "oms",
            ROOT / "plans" / "policy_oms_temporal_only_v3.json",
            ROOT / "plans" / "policy_oms_homeostatic_v3.json",
        ),
        (
            "background",
            ROOT / "plans" / "policy_background_temporal_only_v3.json",
            ROOT / "plans" / "policy_background_homeostatic_v3.json",
        ),
        (
            "order",
            ROOT / "plans" / "policy_order_temporal_only_v2.json",
            ROOT / "plans" / "policy_order_homeostatic_v2.json",
        ),
    ]
    for name, left_path, right_path in pairs:
        try:
            left = asdict(load_policy(left_path))
            right = asdict(load_policy(right_path))
        except Exception as exc:  # noqa: BLE001
            errors.append(f"could not load {name} policies: {exc}")
            continue
        for key in sorted(left):
            if key == "controller_mode":
                continue
            if left[key] != right[key]:
                errors.append(
                    f"{name} policies differ outside controller_mode at {key}: "
                    f"{left[key]!r} vs {right[key]!r}"
                )
    return errors


def check_scenario_provenance() -> list[str]:
    errors: list[str] = []
    oms_path = ROOT / "data" / "oms_order_campaign_8.json"
    if not oms_path.exists():
        errors.append(f"missing scenario data: {oms_path.relative_to(ROOT)}")
    else:
        payload = json.loads(oms_path.read_text(encoding="utf-8"))
        if len(payload.get("orders", [])) != 8:
            errors.append("OMS scenario must contain exactly 8 orders")
        adapted = payload.get("adapted_from") or {}
        if not adapted.get("repo") or not adapted.get("synthetic"):
            errors.append(
                "OMS scenario must record official-reference provenance and synthetic adaptation"
            )
        if adapted.get("license") != "MIT":
            errors.append("OMS scenario must record the MIT reference license")
        if "reference-app-orders-go" not in str(adapted.get("repo", "")):
            errors.append("OMS scenario must reference temporalio/reference-app-orders-go")
    background_path = ROOT / "data" / "background_check_campaign_8.json"
    if not background_path.exists():
        errors.append(
            f"missing scenario data: {background_path.relative_to(ROOT)}"
        )
    else:
        payload = json.loads(background_path.read_text(encoding="utf-8"))
        if len(payload.get("candidates", [])) != 8:
            errors.append("background scenario must contain exactly 8 candidates")
        adapted = payload.get("adapted_from") or {}
        if not adapted.get("repo") or not adapted.get("synthetic"):
            errors.append(
                "background scenario must record official-reference provenance and synthetic adaptation"
            )
        if adapted.get("license") != "Apache-2.0":
            errors.append("background scenario must record the Apache-2.0 reference license")
    order_path = ROOT / "data" / "order_campaign_8.json"
    if not order_path.exists():
        errors.append(f"missing scenario data: {order_path.relative_to(ROOT)}")
    else:
        payload = json.loads(order_path.read_text(encoding="utf-8"))
        if len(payload.get("orders", [])) != 8:
            errors.append("order scenario must contain exactly 8 orders")
        if payload.get("timeout_order_id") != "ORD-1003":
            errors.append("order scenario timeout order should be ORD-1003")
        adapted = payload.get("adapted_from") or {}
        if not adapted.get("repo") or not adapted.get("synthetic"):
            errors.append(
                "order scenario must record official-demo provenance and synthetic adaptation"
            )
    return errors


def main() -> None:
    parser = argparse.ArgumentParser(description="AttentionOrg pre-release hygiene scan")
    parser.add_argument("--include-runs", action="store_true")
    args = parser.parse_args()
    files = _iter_files(args.include_runs)
    findings: list[dict[str, object]] = []
    for path in files:
        if path.name == "release_check.py":
            # This script contains the detection regexes themselves.
            continue
        findings.extend(scan_file(path))
    policy_errors = check_policy_preflight()
    scenario_errors = check_scenario_provenance()
    raw_artifacts = 0
    if args.include_runs:
        raw_artifacts = sum(
            1
            for path in (ROOT / "runs").rglob("steps.jsonl")
            if path.is_file()
        )
    print(f"scanned files: {len(files)}")
    print(f"findings: {len(findings)}")
    for item in findings[:40]:
        print(f"  [{item['kind']}] {item['file']}: {item['match']}")
    if len(findings) > 40:
        print(f"  ... and {len(findings) - 40} more")
    print(f"policy preflight errors: {len(policy_errors)}")
    for error in policy_errors:
        print(f"  - {error}")
    print(f"scenario provenance errors: {len(scenario_errors)}")
    for error in scenario_errors:
        print(f"  - {error}")
    if args.include_runs:
        print(
            "raw run artifact note: "
            f"{raw_artifacts} steps.jsonl files contain prompts/model outputs; do not publish them unredacted"
        )
    failed = bool(findings or policy_errors or scenario_errors)
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
