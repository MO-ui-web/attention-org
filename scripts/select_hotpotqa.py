"""Create the frozen HotpotQA v1 pilot set.

The population is the official HotpotQA distractor validation split. We draw a
small stratified sample with a fixed seed. No examples are hand-picked.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

SEED = 20261220
ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "data" / "hotpotqa_distractor_validation.parquet"
OUT = ROOT / "data" / "hotpotqa_pilot_8.json"
N_BRIDGE = 4
N_COMPARISON_YESNO = 2
N_COMPARISON_SPAN = 2


def pick(frame: pd.DataFrame, n: int) -> pd.DataFrame:
    ordered = frame.sort_values("id")
    return ordered.sample(n=n, random_state=SEED)


def main() -> None:
    population = pd.read_parquet(SOURCE)
    before = len(population)
    df = population[population["context"].map(lambda c: len(c["title"]) == 10)].copy()
    if len(df) < N_BRIDGE + N_COMPARISON_YESNO + N_COMPARISON_SPAN:
        raise RuntimeError("not enough ten-paragraph examples in the validation split")
    is_yesno = df["answer"].astype(str).str.lower().isin({"yes", "no"})
    selected = pd.concat(
        [
            pick(df[df["type"] == "bridge"], N_BRIDGE),
            pick(df[(df["type"] == "comparison") & is_yesno], N_COMPARISON_YESNO),
            pick(df[(df["type"] == "comparison") & ~is_yesno], N_COMPARISON_SPAN),
        ],
        ignore_index=True,
    )
    items = []
    for row in selected.itertuples(index=False):
        titles = [str(t) for t in row.context["title"]]
        sentences = [[str(s) for s in sent] for sent in row.context["sentences"]]
        items.append(
            {
                "id": row.id,
                "question": row.question,
                "answer": row.answer,
                "type": row.type,
                "level": row.level,
                "supporting_facts": {
                    "title": [str(t) for t in row.supporting_facts["title"]],
                    "sent_id": [int(i) for i in row.supporting_facts["sent_id"]],
                },
                "paragraphs": [
                    {"title": title, "text": " ".join(sent)}
                    for title, sent in zip(titles, sentences, strict=True)
                ],
            }
        )
    payload = {
        "source": "hotpotqa/hotpot_qa",
        "config": "distractor",
        "split": "validation",
        "license": "CC-BY-SA-4.0",
        "citation": "Yang et al. (2018), HotpotQA, EMNLP. arXiv:1809.09600",
        "selection": {
            "seed": SEED,
            "population_rows": before,
            "population_rows_with_10_paragraphs": len(df),
            "method": "fixed-seed sample without replacement within three strata; ten-paragraph filter applied first",
            "strata": {
                "bridge": N_BRIDGE,
                "comparison_yesno": N_COMPARISON_YESNO,
                "comparison_span": N_COMPARISON_SPAN,
            },
        },
        "items": items,
    }
    OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {OUT} ({len(items)} items)")
    for item in items:
        print(item["id"], item["type"], item["answer"])


if __name__ == "__main__":
    main()
