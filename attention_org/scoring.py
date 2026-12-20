"""HotpotQA scoring and a transparent DeepSeek cost estimate."""

from __future__ import annotations

import re
import string
from collections import Counter
from datetime import datetime, timezone


def normalize_answer(text: str) -> str:
    text = str(text).lower()
    text = re.sub(r"\b(a|an|the)\b", " ", text)
    text = "".join(ch for ch in text if ch not in string.punctuation)
    return " ".join(text.split())


def exact_match(prediction: str | None, gold: str | None) -> float:
    if prediction is None or gold is None:
        return 0.0
    return 1.0 if normalize_answer(prediction) == normalize_answer(gold) else 0.0


def token_f1(prediction: str | None, gold: str | None) -> float:
    if prediction is None or gold is None:
        return 0.0
    pred_tokens = normalize_answer(prediction).split()
    gold_tokens = normalize_answer(gold).split()
    if not pred_tokens or not gold_tokens:
        return 1.0 if pred_tokens == gold_tokens else 0.0
    common = Counter(pred_tokens) & Counter(gold_tokens)
    num_same = sum(common.values())
    if num_same == 0:
        return 0.0
    precision = num_same / len(pred_tokens)
    recall = num_same / len(gold_tokens)
    return 2 * precision * recall / (precision + recall)


# Prices per 1M tokens, from DeepSeek's public Models & Pricing page
# (snapshot 2026-12-20). Peak hours: 01:00-04:00 and 06:00-10:00 UTC,
# Monday-Friday, excluding Chinese public holidays. This estimate does not
# know the holiday calendar.
_RATES = {
    "deepseek-flash": {
        False: {"cache_hit": 0.003, "cache_miss": 0.15, "output": 0.60},
        True: {"cache_hit": 0.006, "cache_miss": 0.30, "output": 1.20},
    },
    "deepseek-v4-pro": {
        False: {"cache_hit": 0.022, "cache_miss": 0.66, "output": 1.98},
        True: {"cache_hit": 0.044, "cache_miss": 1.32, "output": 3.96},
    },
}


def is_peak_time(ts: float) -> bool:
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return dt.weekday() < 5 and (
        dt.hour in {1, 2, 3, 6, 7, 8, 9}
    )


def estimate_cost(
    *,
    model: str,
    cache_hit_tokens: int,
    cache_miss_tokens: int,
    completion_tokens: int,
    at_timestamp: float,
) -> dict:
    if model not in _RATES:
        return {
            "model": model,
            "priced": False,
            "note": "No price snapshot for this model; report tokens only.",
        }
    peak = is_peak_time(at_timestamp)
    rates = _RATES[model][peak]
    cost = (
        cache_hit_tokens / 1_000_000 * rates["cache_hit"]
        + cache_miss_tokens / 1_000_000 * rates["cache_miss"]
        + completion_tokens / 1_000_000 * rates["output"]
    )
    return {
        "model": model,
        "priced": True,
        "peak": peak,
        "rates_usd_per_million": rates,
        "usd": round(cost, 8),
        "note": "DeepSeek price snapshot; public-holiday calendar is not applied.",
    }


def score_answer(prediction: str | None, gold: str) -> dict:
    return {
        "em": exact_match(prediction, gold),
        "f1": token_f1(prediction, gold),
    }
