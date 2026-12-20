"""Deterministic, conservative prompt-size estimation.

DeepSeek's API reports exact usage after a call. For *pre-call* admission and
compression decisions we need a replay-safe estimate inside the Workflow.
This is a character-based estimate, not a claim of exact tokenization. Every
agent call records both the estimate and the provider's actual usage so the
estimator can be calibrated against real data.
"""

from __future__ import annotations

import math

CHARS_PER_TOKEN = 4.0
MESSAGE_OVERHEAD_TOKENS = 16


def estimate_tokens(text: str) -> int:
    if not text:
        return 0
    return max(1, math.ceil(len(text) / CHARS_PER_TOKEN))


def estimate_prompt_tokens(system_prompt: str, user_prompt: str) -> int:
    return (
        estimate_tokens(system_prompt)
        + estimate_tokens(user_prompt)
        + MESSAGE_OVERHEAD_TOKENS
    )
