#!/usr/bin/env python3
"""Prepare references from the frozen annotation workbook using openpyxl.

Validate the review IDs and 900 completed rows, then write the workbook snapshot,
reference CSVs, cohort manifest and consistency findings. The completed 1,000-review
workbook is a separate source and cannot replace this checkpoint."""

import argparse
import csv
import hashlib
import json
import os
import shutil
from pathlib import Path

import openpyxl


ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("REVIEWLENS_EVAL_DIR", ROOT / "artifacts/nlp_evaluation/checkpoint_rl900"))
EXPECTED_COMPLETED_COUNT = 900
PREVIOUSLY_REPORTED_COMPLETED_COUNT = 899


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def clean(value):
    if value is None:
        return ""
    return str(value).strip()


def rows_from_sheet(workbook, name):
    sheet = workbook[name]
    headers = [clean(value) for value in next(sheet.iter_rows(min_row=1, max_row=1, values_only=True))]
    rows = []
    for values in sheet.iter_rows(min_row=2, values_only=True):
        if all(value is None or clean(value) == "" for value in values):
            continue
        row = {headers[index]: clean(values[index]) if index < len(values) else "" for index in range(len(headers))}
        rows.append(row)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workbook", type=Path, required=True, help="frozen checkpoint-RL900.xlsx")
    workbook_path = parser.parse_args().workbook
    if not workbook_path.exists():
        raise SystemExit(f"Workbook not found: {workbook_path}")

    workbook = openpyxl.load_workbook(workbook_path, read_only=True, data_only=True)
    reviews = rows_from_sheet(workbook, "Reviews")
    opinions = rows_from_sheet(workbook, "Opinions")

    review_ids = [row["review_id"] for row in reviews]
    review_keys = [row["review_key"] for row in reviews]
    if len(reviews) != 1000:
        raise SystemExit(f"Expected 1000 Reviews rows, found {len(reviews)}")
    if len(set(review_ids)) != len(review_ids):
        raise SystemExit("Duplicate review_id values found")
    if len(set(review_keys)) != len(review_keys):
        raise SystemExit("Duplicate review_key values found")

    completed = [row for row in reviews if clean(row["reference_status"]).lower() == "complete"]
    incomplete = [row for row in reviews if clean(row["reference_status"]).lower() != "complete"]
    if len(completed) != EXPECTED_COMPLETED_COUNT:
        raise SystemExit(f"Expected {EXPECTED_COMPLETED_COUNT} completed reviews, found {len(completed)}")

    completed_by_key = {row["review_key"]: row for row in completed}
    completed_ids = {row["review_id"] for row in completed}
    opinion_by_review = {}
    inconsistencies = []
    if len(completed) != PREVIOUSLY_REPORTED_COMPLETED_COUNT:
        inconsistencies.append({
            "type": "previously_reported_completed_count_differs_from_workbook",
            "previously_reported_count": PREVIOUSLY_REPORTED_COMPLETED_COUNT,
            "actual_count": len(completed),
        })
    opinion_ids_seen = set()

    for row in opinions:
        key = clean(row["review_key"])
        opinion_id = clean(row["opinion_id"])
        if not any([key, opinion_id, clean(row["feature"]), clean(row["opinion"]),
                    clean(row["sentiment"]), clean(row["importance"]), clean(row["source_evidence"])]):
            continue
        if opinion_id:
            if opinion_id in opinion_ids_seen:
                inconsistencies.append({"type": "duplicate_opinion_id", "opinion_id": opinion_id})
            opinion_ids_seen.add(opinion_id)
        if key not in completed_by_key:
            if key:
                inconsistencies.append({"type": "opinion_for_incomplete_or_unknown_review", "review_key": key, "opinion_id": opinion_id})
            continue
        opinion_by_review.setdefault(key, []).append(row)

        feature = clean(row["feature"])
        opinion = clean(row["opinion"])
        sentiment = clean(row["sentiment"]).lower()
        evidence = clean(row["source_evidence"])
        if not all([feature, opinion, evidence]) or sentiment not in {"positive", "negative"}:
            inconsistencies.append({"type": "incomplete_opinion_row", "review_key": key, "opinion_id": opinion_id})
        elif evidence and evidence not in completed_by_key[key]["review_text"]:
            inconsistencies.append({"type": "evidence_not_literal_in_review_text", "review_key": key, "opinion_id": opinion_id})

    for row in completed:
        key = row["review_key"]
        present = clean(row["feature_opinions_present"]).lower()
        has_opinion = bool(opinion_by_review.get(key))
        if present not in {"yes", "no"}:
            inconsistencies.append({"type": "invalid_feature_opinions_present", "review_key": key})
        elif (present == "yes") != has_opinion:
            inconsistencies.append({"type": "feature_opinion_flag_mismatch", "review_key": key, "present": present, "opinion_count": len(opinion_by_review.get(key, []))})
        if clean(row["overall_sentiment"]).lower() not in {"positive", "negative", "mixed", "neutral", "factual", "unclear"}:
            inconsistencies.append({"type": "invalid_overall_sentiment", "review_key": key})

    for row in opinions:
        key = clean(row["review_key"])
        if key and key not in completed_by_key:
            continue
        opinion_id = clean(row["opinion_id"])
        if opinion_id and not opinion_id.startswith(key + "-"):
            inconsistencies.append({"type": "opinion_id_prefix_mismatch", "review_key": key, "opinion_id": opinion_id})

    snapshot = {
        "source_workbook": workbook_path.name,
        "source_sha256": sha256(workbook_path),
        "original_sample_size": 1000,
        "completed_count": len(completed),
        "excluded_incomplete_count": len(incomplete),
        "completed_review_ids": sorted(completed_ids),
        "excluded_review_ids": sorted(row["review_id"] for row in incomplete),
        "completed": completed,
        "opinions": opinion_by_review,
    }

    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "checkpoint_manifest.json").write_text(json.dumps({
        "source_workbook": workbook_path.name,
        "source_sha256": sha256(workbook_path),
        "original_sample_size": 1000,
        "completed_count": len(completed),
        "excluded_incomplete_count": len(incomplete),
        "previously_reported_completed_count": PREVIOUSLY_REPORTED_COMPLETED_COUNT,
        "completed_review_ids": sorted(completed_ids),
        "excluded_review_ids": sorted(row["review_id"] for row in incomplete),
        "inconsistency_count": len(inconsistencies),
    }, indent=2))
    (OUT / "reference_snapshot.json").write_text(json.dumps(snapshot, indent=2, ensure_ascii=False))

    frozen_copy = OUT / "checkpoint-RL900.xlsx"
    if workbook_path.resolve() != frozen_copy.resolve():
        shutil.copy2(workbook_path, frozen_copy)

    with (OUT / "evaluation_manifest.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["review_key", "review_id", "review_title", "status", "included", "overall_sentiment", "feature_opinions_present"])
        for row in reviews:
            complete = clean(row["reference_status"]).lower() == "complete"
            writer.writerow([row["review_key"], row["review_id"], row["review_title"], row["reference_status"], "yes" if complete else "no",
                             row["overall_sentiment"], row["feature_opinions_present"]])

    with (OUT / "reference_reviews.csv").open("w", newline="", encoding="utf-8") as stream:
        headers = ["review_key", "review_id", "review_title", "review_text", "overall_sentiment", "feature_opinions_present", "reference_status", "notes"]
        writer = csv.DictWriter(stream, fieldnames=headers)
        writer.writeheader()
        writer.writerows(completed)

    with (OUT / "reference_opinions.csv").open("w", newline="", encoding="utf-8") as stream:
        headers = ["review_key", "opinion_id", "feature", "opinion", "sentiment", "importance", "source_evidence"]
        writer = csv.DictWriter(stream, fieldnames=headers)
        writer.writeheader()
        for row in opinions:
            if clean(row["review_key"]) in completed_by_key:
                writer.writerow({header: row.get(header, "") for header in headers})

    (OUT / "reference_inconsistencies.json").write_text(json.dumps(inconsistencies, indent=2))

    overall = {}
    for row in completed:
        label = clean(row["overall_sentiment"]).lower()
        overall[label] = overall.get(label, 0) + 1

    print(json.dumps({
        "completed": len(completed),
        "excluded": len(incomplete),
        "opinions": sum(len(rows) for rows in opinion_by_review.values()),
        "overall_distribution": overall,
        "reviews_with_feature_opinions": sum(row["feature_opinions_present"].lower() == "yes" for row in completed),
        "inconsistencies": len(inconsistencies),
        "output": str(OUT),
    }, indent=2))


if __name__ == "__main__":
    main()
