#!/usr/bin/env python3
"""Stage saved NLP predictions for semantic adjudication.

Join the reference CSVs and the saved T5 and Amazon JSONL. Write review batches with
candidate and reference opinions plus a separate Amazon fallback join. Adjudicators
supply the judgments in a separate step."""

import csv
import json
import os
import math
from collections import defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("REVIEWLENS_EVAL_DIR", ROOT / "artifacts/nlp_evaluation/checkpoint_rl900"))
PIPELINE = OUT / "pipeline"


def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        return list(csv.DictReader(stream))


def main():
    reviews = {row["review_id"]: row for row in read_csv(OUT / "reference_reviews.csv")}
    opinions = defaultdict(list)
    for row in read_csv(OUT / "reference_opinions.csv"):
        review_key = row["review_key"]
        if row["feature"] or row["opinion"] or row["source_evidence"]:
            opinions[review_key].append(row)

    key_by_id = {row["review_id"]: row["review_key"] for row in reviews.values()}

    predictions = []
    fallback_rows = []
    t5_by_id = {}
    for line in (PIPELINE / "t5_predictions.jsonl").open(encoding="utf-8"):
        if not line.strip():
            continue
        row = json.loads(line)
        review_id = row["review_id"]
        t5_by_id[review_id] = row
        review = reviews[review_id]
        for index, prediction in enumerate(row["retained_triplets"], start=1):
            predictions.append({
                "prediction_id": f"{review_id}-T5-{index:02d}",
                "review_id": review_id,
                "review_key": review["review_key"],
                "review_text": review["review_text"],
                "feature": prediction["feature"],
                "opinion": prediction["opinion"],
                "sentiment": prediction["sentiment"],
                "reference_opinions": opinions[review["review_key"]],
            })

    for line in (PIPELINE / "distilbert_predictions.jsonl").open(encoding="utf-8"):
        if line.strip():
            fallback_rows.append(json.loads(line))

    fallback_by_id = {row["review_id"]: row for row in fallback_rows}
    fallback = []
    for review_id, review in reviews.items():
        if review_id in fallback_by_id:
            fallback.append({
                "review_id": review_id,
                "review_key": review["review_key"],
                "review_text": review["review_text"],
                "reference_overall": review["overall_sentiment"],
                "predicted_sentiment": fallback_by_id[review_id].get("sentiment"),
                "fallback_status": fallback_by_id[review_id]["fallback_status"],
            })

    batch_dir = PIPELINE / "semantic_batches"
    batch_dir.mkdir(parents=True, exist_ok=True)
    batch_size = 75
    batch_count = math.ceil(len(predictions) / batch_size)
    for batch_index in range(batch_count):
        batch = predictions[batch_index * batch_size:(batch_index + 1) * batch_size]
        (batch_dir / f"batch-{batch_index + 1:02d}.json").write_text(
            json.dumps(batch, indent=2, ensure_ascii=False))

    fallback_path = PIPELINE / "fallback_for_adjudication.json"
    fallback_path.write_text(json.dumps(fallback, indent=2, ensure_ascii=False))

    progress = {
        "stage": "semantic_batches_ready",
        "retained_t5_predictions": len(predictions),
        "batch_count": batch_count,
        "distilbert_fallback_reviews": len(fallback),
    }
    (PIPELINE / "progress.json").write_text(json.dumps(progress, indent=2))
    print(json.dumps(progress, indent=2))


if __name__ == "__main__":
    main()
