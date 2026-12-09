#!/usr/bin/env python3
"""Reproduce the audited 900-review scorecards from frozen evidence.

Validate the reference cohort, predictions, saved semantic judgments and audit
overrides. Write audited CSV, JSON and HTML locally without model inference.
Use a scratch copy of the evidence to preserve the original artifacts."""

import csv
import json
import os
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("REVIEWLENS_EVAL_DIR", ROOT / "artifacts/nlp_evaluation/checkpoint_rl900"))
PIPELINE = OUT / "pipeline"
RESULTS = PIPELINE / "semantic_results"
OVERRIDES = OUT / "semantic_audit_overrides.json"
FINAL_RESULTS = OUT / "results_audited.json"
FINAL_SCORECARD = OUT / "scorecard_audited.csv"
FINAL_JUDGMENTS = OUT / "semantic_adjudication_audited.jsonl"
FINAL_AUDIT = OUT / "semantic_audit_findings.json"
FINAL_REFERENCE_AUDIT = OUT / "reference_audit.json"
FINAL_REPORT = OUT / "evaluation_report_audited.html"


def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as stream:
        return list(csv.DictReader(stream))


def fraction(numerator, denominator):
    return {
        "numerator": numerator,
        "denominator": denominator,
        "percentage": round(100 * numerator / denominator, 2) if denominator else None,
    }


def load_judgments():
    rows = []
    for path in sorted(RESULTS.glob("batch-*.json")):
        rows.extend(json.loads(path.read_text(encoding="utf-8")))
    return rows


def identity(row):
    return row["review_key"], row["feature"], row["opinion"]


def expected_predictions(t5_rows, review_by_id):
    expected = {}
    for review in t5_rows:
        review_id = review["review_id"]
        if review_id not in review_by_id:
            raise SystemExit(f"T5 review ID absent from completed references: {review_id}")
        source = review_by_id[review_id]
        for index, prediction in enumerate(review.get("retained_triplets", []), start=1):
            prediction_id = f"{review_id}-T5-{index:02d}"
            expected[prediction_id] = {
                "review_id": review_id,
                "review_key": source["review_key"],
                "feature": prediction["feature"],
                "opinion": prediction["opinion"],
                "sentiment": prediction["sentiment"],
            }
    return expected


def audit_judgments(raw_rows, expected, reference_by_id, override_data):
    raw_ids = [row.get("prediction_id") for row in raw_rows]
    if len(raw_ids) != len(set(raw_ids)):
        raise SystemExit("Duplicate prediction IDs in saved semantic batches")
    if set(raw_ids) != set(expected):
        missing = sorted(set(expected) - set(raw_ids))
        extra = sorted(set(raw_ids) - set(expected))
        raise SystemExit(f"Semantic coverage mismatch; missing={missing[:5]}, extra={extra[:5]}")

    raw_by_id = {row["prediction_id"]: row for row in raw_rows}
    for prediction_id, wanted in expected.items():
        row = raw_by_id[prediction_id]
        for field in ("review_id", "review_key", "feature", "opinion", "sentiment"):
            if row.get(field) != wanted[field]:
                raise SystemExit(f"{field} mismatch for {prediction_id}")

    rows = [dict(row, audit_actions=[]) for row in raw_rows]
    by_identity = {}
    for row in rows:
        by_identity.setdefault(identity(row), []).append(row)

    applied_overrides = []
    seen_override_keys = set()
    for override in override_data.get("overrides", []):
        key = (override["review_key"], override["feature"], override["opinion"])
        if key in seen_override_keys:
            raise SystemExit(f"Duplicate semantic audit override for {key}")
        seen_override_keys.add(key)
        matches = by_identity.get(key, [])
        if len(matches) != 1:
            raise SystemExit(f"Expected one prediction for semantic audit key {key}, found {len(matches)}")
        row = matches[0]
        before = {name: row.get(name) for name in override["set"]}
        row.update(override["set"])
        action = {
            "category": override["category"],
            "reason": override["reason"],
            "before": before,
            "after": {name: row.get(name) for name in override["set"]},
        }
        row["audit_actions"].append(action)
        applied_overrides.append({
            "prediction_id": row["prediction_id"],
            "review_key": row["review_key"],
            **action,
        })

    valid_values = {"yes", "no", "unclear"}
    for row in rows:
        for dimension in ("feature_meaning", "opinion_meaning", "association", "polarity"):
            if row.get(dimension) not in valid_values:
                raise SystemExit(f"Invalid {dimension} value for {row['prediction_id']}: {row.get(dimension)!r}")
        matched_id = row.get("matched_opinion_id", "")
        if matched_id:
            candidates = reference_by_id.get(matched_id, [])
            if len(candidates) != 1 or candidates[0]["review_key"] != row["review_key"]:
                raise SystemExit(f"Invalid matched opinion ID {matched_id} for {row['prediction_id']}")
            if any(row[field] != "yes" for field in ("feature_meaning", "opinion_meaning", "association", "polarity")):
                row["audit_actions"].append({
                    "category": "invalid_reference_link",
                    "reason": "A reference opinion may be linked only when all four correctness dimensions are yes.",
                    "before": {"matched_opinion_id": matched_id},
                    "after": {"matched_opinion_id": ""},
                })
                row["matched_opinion_id"] = ""

    choices = {
        item["opinion_id"]: (item["review_key"], item["feature"], item["opinion"])
        for item in override_data.get("unique_reference_links", [])
    }
    linked_by_opinion = {}
    for row in rows:
        matched_id = row.get("matched_opinion_id", "")
        if matched_id:
            linked_by_opinion.setdefault(matched_id, []).append(row)

    link_resolutions = []
    for opinion_id, linked_rows in linked_by_opinion.items():
        if len(linked_rows) == 1:
            continue
        chosen_key = choices.get(opinion_id)
        matches = [row for row in linked_rows if identity(row) == chosen_key]
        if len(matches) != 1:
            raise SystemExit(f"Missing or invalid unique-link choice for {opinion_id}")
        chosen = matches[0]
        for row in linked_rows:
            if row is chosen:
                continue
            row["matched_opinion_id"] = ""
            action = {
                "category": "duplicate_reference_link",
                "reason": f"{opinion_id} is linked once to the closest audited prediction; this prediction remains independently source-judged.",
                "before": {"matched_opinion_id": opinion_id},
                "after": {"matched_opinion_id": ""},
            }
            row["audit_actions"].append(action)
            link_resolutions.append({
                "opinion_id": opinion_id,
                "kept_prediction_id": chosen["prediction_id"],
                "unlinked_prediction_id": row["prediction_id"],
            })

    unresolved_duplicates = {}
    for row in rows:
        matched_id = row.get("matched_opinion_id", "")
        if matched_id:
            unresolved_duplicates.setdefault(matched_id, []).append(row)
    if any(len(group) > 1 for group in unresolved_duplicates.values()):
        raise SystemExit("Reference opinion IDs remain linked to multiple predictions")
    return rows, applied_overrides, link_resolutions


def html_escape(value):
    import html
    return html.escape("" if value is None else str(value))


def main():
    manifest = json.loads((OUT / "checkpoint_manifest.json").read_text())
    references = read_csv(OUT / "reference_reviews.csv")
    opinions = read_csv(OUT / "reference_opinions.csv")
    review_by_id = {row["review_id"]: row for row in references}
    if len(review_by_id) != 900 or manifest["completed_count"] != 900 or manifest["excluded_incomplete_count"] != 100:
        raise SystemExit("The checkpoint must contain exactly 900 completed and 100 excluded reviews")
    if any(row["reference_status"].lower() != "complete" for row in references):
        raise SystemExit("An incomplete review is present in the evaluation reference set")

    t5_rows = [
        json.loads(line)
        for line in (PIPELINE / "t5_predictions.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if len(t5_rows) != 900 or {row["review_id"] for row in t5_rows} != set(review_by_id):
        raise SystemExit("T5 checkpoints do not cover the exact 900 completed reviews")
    expected = expected_predictions(t5_rows, review_by_id)
    if len(expected) != 687:
        raise SystemExit(f"Expected 687 retained T5 predictions, found {len(expected)}")

    raw_judgments = load_judgments()
    reference_by_id = {}
    for row in opinions:
        if row.get("opinion_id"):
            reference_by_id.setdefault(row["opinion_id"], []).append(row)
    override_data = json.loads(OVERRIDES.read_text(encoding="utf-8"))
    raw_link_violations = sum(
        bool(row.get("matched_opinion_id"))
        and any(row.get(field) != "yes" for field in ("feature_meaning", "opinion_meaning", "association", "polarity"))
        for row in raw_judgments
    )
    raw_invalid_enums = sum(
        any(row.get(field) not in {"yes", "no", "unclear"} for field in ("feature_meaning", "opinion_meaning", "association", "polarity"))
        for row in raw_judgments
    )
    raw_link_groups = {}
    for row in raw_judgments:
        if row.get("matched_opinion_id"):
            raw_link_groups.setdefault(row["matched_opinion_id"], []).append(row)
    raw_duplicate_groups = {key: value for key, value in raw_link_groups.items() if len(value) > 1}

    judgments, applied_overrides, link_resolutions = audit_judgments(
        raw_judgments, expected, reference_by_id, override_data)
    by_identity = {}
    for row in judgments:
        by_identity.setdefault(identity(row), []).append(row)
    coverage_outcomes = []
    for outcome in override_data.get("batch03_coverage_outcomes", []):
        key = (outcome["review_key"], outcome["feature"], outcome["opinion"])
        matches = by_identity.get(key, [])
        if len(matches) != 1:
            raise SystemExit(f"Batch-03 coverage outcome does not resolve uniquely: {key}")
        row = matches[0]
        row["coverage_audit"] = outcome["outcome"]
        coverage_outcomes.append({
            "prediction_id": row["prediction_id"],
            **outcome,
            "raw_reference_coverage_discrepancy": row.get("reference_coverage_discrepancy"),
            "source_review_id": row["review_id"],
            "source_review_key": row["review_key"],
        })
    batch03_rows = json.loads((RESULTS / "batch-03.json").read_text(encoding="utf-8"))
    batch03_discrepancies = [row for row in batch03_rows if row.get("reference_coverage_discrepancy") is True]
    if len(batch03_discrepancies) != len(coverage_outcomes):
        raise SystemExit(
            f"Expected an audited meaning for each of {len(batch03_discrepancies)} batch-03 coverage discrepancies; "
            f"found {len(coverage_outcomes)}"
        )

    # Each meaning metric uses its own decided rows. Polarity is measured only when
    # feature, opinion and association were already judged correct.
    feature_judged = [row for row in judgments if row["feature_meaning"] in {"yes", "no"}]
    opinion_judged = [row for row in judgments if row["opinion_meaning"] in {"yes", "no"}]
    sentiment_eligible = [
        row for row in judgments
        if row["feature_meaning"] == "yes"
        and row["opinion_meaning"] == "yes"
        and row["association"] == "yes"
        and row["polarity"] in {"yes", "no"}
    ]

    fallback = json.loads((PIPELINE / "fallback_for_adjudication.json").read_text())
    fallback_predictions = [
        json.loads(line)
        for line in (PIPELINE / "distilbert_predictions.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if len(fallback) != 356 or len(fallback_predictions) != 356:
        raise SystemExit("Expected 356 routed DistilBERT reviews and saved predictions")
    if any(row.get("fallback_status") != "scored" for row in fallback_predictions):
        raise SystemExit("At least one routed DistilBERT inference did not complete successfully")
    fallback_ids = {row["review_id"] for row in fallback}
    if fallback_ids != {row["review_id"] for row in fallback_predictions}:
        raise SystemExit("DistilBERT inputs and saved predictions do not have identical review coverage")
    # Compare binary labels only among fallback reviews with a binary draft reference.
    fallback_binary = [
        row for row in fallback
        if row["reference_overall"] in {"positive", "negative"}
        and row["predicted_sentiment"] in {"positive", "negative"}
    ]
    fallback_excluded = len(fallback) - len(fallback_binary)

    metrics = {
        "t5_feature_extraction_correctness": fraction(
            sum(row["feature_meaning"] == "yes" for row in feature_judged),
            len(feature_judged)),
        "t5_opinion_extraction_correctness": fraction(
            sum(row["opinion_meaning"] == "yes" for row in opinion_judged),
            len(opinion_judged)),
        "t5_conditional_feature_sentiment_accuracy": fraction(
            sum(row["polarity"] == "yes" for row in sentiment_eligible),
            len(sentiment_eligible)),
        "distilbert_general_sentiment_agreement": fraction(
            sum(row["reference_overall"] == row["predicted_sentiment"] for row in fallback_binary),
            len(fallback_binary)),
    }

    overall_distribution = {}
    for row in references:
        label = row["overall_sentiment"]
        overall_distribution[label] = overall_distribution.get(label, 0) + 1

    fallback_excluded_by_label = {}
    for row in fallback:
        if row not in fallback_binary:
            label = row["reference_overall"]
            fallback_excluded_by_label[label] = fallback_excluded_by_label.get(label, 0) + 1

    t5_status = {}
    for row in t5_rows:
        status = row.get("t5_status", "missing")
        t5_status[status] = t5_status.get(status, 0) + 1
    if sum(t5_status.values()) != 900:
        raise SystemExit("T5 inference status coverage does not total 900")
    expected_t5_statuses = {"feature_scored", "insufficient_evidence"}
    if set(t5_status) - expected_t5_statuses:
        raise SystemExit(f"Unexpected T5 inference status: {set(t5_status) - expected_t5_statuses}")

    reference_pair_rows = [
        row for row in opinions
        if row.get("feature") and row.get("opinion") and row.get("sentiment", "").lower() in {"positive", "negative"}
    ]
    reference_pairs_by_review = {}
    for row in reference_pair_rows:
        reference_pairs_by_review[row["review_key"]] = reference_pairs_by_review.get(row["review_key"], 0) + 1
    meaningful_flag_mismatches = [
        row["review_key"] for row in references
        if (row["feature_opinions_present"].lower() == "yes") != (reference_pairs_by_review.get(row["review_key"], 0) > 0)
    ]
    legacy_reference_issues = json.loads((OUT / "reference_inconsistencies.json").read_text(encoding="utf-8"))
    legacy_issue_counts = {}
    for issue in legacy_reference_issues:
        issue_type = issue["type"]
        if issue_type == "completed_count_mismatch":
            issue_type = "previously_reported_completed_count_discrepancy"
        legacy_issue_counts[issue_type] = legacy_issue_counts.get(issue_type, 0) + 1
    source_hash = manifest["source_sha256"]
    import hashlib
    copied_source_hash = hashlib.sha256((OUT / "checkpoint-RL900.xlsx").read_bytes()).hexdigest()
    if copied_source_hash != source_hash:
        raise SystemExit("The preserved reference workbook no longer matches the original source hash")
    review_by_key = {row["review_key"]: row for row in references}
    opinion_by_id = {row["opinion_id"]: row for row in opinions if row.get("opinion_id")}
    evidence_mismatches = []
    for issue in legacy_reference_issues:
        if issue["type"] != "evidence_not_literal_in_review_text":
            continue
        reference = opinion_by_id.get(issue["opinion_id"], {})
        source_review = review_by_key.get(issue["review_key"], {})
        evidence_mismatches.append({
            "review_key": issue["review_key"],
            "opinion_id": issue["opinion_id"],
            "feature": reference.get("feature", ""),
            "opinion": reference.get("opinion", ""),
            "source_evidence": reference.get("source_evidence", ""),
            "review_text": source_review.get("review_text", ""),
            "interpretation": "The cited evidence does not occur literally anywhere in this completed review. It may be a paraphrase, transcription error, or cross-review mismatch; human review is required.",
        })

    cue_patterns = {
        "negation": re.compile(r"\b(?:not|never|no|without|cannot|can.t|doesn.t|didn.t|isn.t|wasn.t|won.t|barely|hardly|no longer|nothing|neither|nor)\b", re.I),
        "contrast": re.compile(r"\b(?:but|however|although|though|whereas|while|except|unless|despite|yet)\b", re.I),
        "comparison_or_qualifier": re.compile(r"\b(?:more|less|most|least|better|worse|same|different|similar|unlike|rather|than|only|too|enough|still|again|first|after|before|until|even)\b", re.I),
    }
    cue_scan_counts = {
        name: sum(bool(pattern.search(review_by_id[row["review_id"]]["review_text"])) for row in judgments)
        for name, pattern in cue_patterns.items()
    }

    coverage_counts = {}
    for outcome in coverage_outcomes:
        name = outcome["outcome"]
        coverage_counts[name] = coverage_counts.get(name, 0) + 1
    semantic_audit = {
        "raw_prediction_count": len(expected),
        "raw_judgment_count": len(raw_judgments),
        "exact_prediction_coverage": len(expected) == len(raw_judgments),
        "prediction_identity_checks": "passed: prediction_id, review_id, review_key, feature, opinion, and sentiment match saved T5 outputs",
        "raw_invalid_enum_rows": raw_invalid_enums,
        "raw_reference_links_with_dimension_failures": raw_link_violations,
        "raw_duplicate_reference_opinion_ids": len(raw_duplicate_groups),
        "raw_duplicate_linked_rows": sum(len(group) for group in raw_duplicate_groups.values()),
        "corrected_reference_link_count": sum(bool(row.get("matched_opinion_id")) for row in judgments),
        "corrected_duplicate_reference_links": len(link_resolutions),
        "manual_semantic_overrides": len(applied_overrides),
        "batch03_raw_coverage_discrepancies": len(batch03_discrepancies),
        "batch03_recovered_outcomes": coverage_counts,
        "batch03_coverage_reviews": coverage_outcomes,
        "overrides_applied": applied_overrides,
        "duplicate_link_resolutions": link_resolutions,
        "unclear_feature_judgments_excluded": sum(row["feature_meaning"] == "unclear" for row in judgments),
        "unclear_opinion_judgments_excluded": sum(row["opinion_meaning"] == "unclear" for row in judgments),
        "unclear_association_judgments_excluded_from_conditional_sentiment": sum(row["association"] == "unclear" for row in judgments),
        "unclear_polarity_judgments_excluded_from_conditional_sentiment": sum(
            row["feature_meaning"] == row["opinion_meaning"] == row["association"] == "yes"
            and row["polarity"] == "unclear"
            for row in judgments
        ),
        "source_cue_scan_prediction_rows": cue_scan_counts,
    }
    reference_audit = {
        "original_workbook_sha256": source_hash,
        "preserved_workbook_sha256": copied_source_hash,
        "original_reference_annotations_modified": False,
        "completed_reviews": len(references),
        "excluded_incomplete_reviews": manifest["excluded_incomplete_count"],
        "previously_reported_completed_reviews": manifest.get("previously_reported_completed_count", 899),
        "actual_completed_reviews": len(references),
        "complete_polar_feature_opinion_rows": len(reference_pair_rows),
        "meaningful_feature_opinion_flag_mismatches": meaningful_flag_mismatches,
        "legacy_structural_check_counts": legacy_issue_counts,
        "legacy_structural_check_total": len(legacy_reference_issues),
        "legacy_flag_mismatch_interpretation": "The original checker counted reserved blank opinion rows; filtering to complete polarity-bearing feature/opinion rows yields zero meaningful flag mismatches.",
        "literal_evidence_mismatches": evidence_mismatches,
        "shipping_scope_note": "These source annotations remain unchanged. Arrival, shipping, packaging and fulfillment claims are listed for separate scope review; not every arrival-condition or included-accessory issue is out of scope.",
        "shipping_scope_rows": [
            {"review_key": row["review_key"], "opinion_id": row["opinion_id"], "feature": row["feature"], "opinion": row["opinion"]}
            for row in reference_pair_rows
            if any(term in f"{row['feature']} {row['opinion']} {row['source_evidence']}".lower()
                   for term in ("shipping", "shipped", "shipper", "delivery", "arrived", "arrival", "return shipping"))
        ],
    }
    (FINAL_AUDIT).write_text(json.dumps(semantic_audit, indent=2, ensure_ascii=False))
    (FINAL_REFERENCE_AUDIT).write_text(json.dumps(reference_audit, indent=2, ensure_ascii=False))
    with FINAL_JUDGMENTS.open("w", encoding="utf-8") as stream:
        for row in judgments:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")

    pipeline_stats = {
        "completed_reviews": manifest["completed_count"],
        "excluded_incomplete_reviews": manifest["excluded_incomplete_count"],
        "reference_feature_opinions": len(reference_pair_rows),
        "reference_reviews_with_feature_opinions": sum(row["feature_opinions_present"].lower() == "yes" for row in references),
        "reference_reviews_without_feature_opinions": sum(row["feature_opinions_present"].lower() == "no" for row in references),
        "t5_feature_predictions": len(judgments),
        "t5_status": t5_status,
        "t5_inference_failures": sum(count for status, count in t5_status.items() if status in {"failed", "error", "inference_failure"}),
        "reviews_with_retained_t5_features": sum(bool(row.get("retained_triplets")) for row in t5_rows),
        "distilbert_routed_reviews": len(fallback),
        "distilbert_inference_failures": sum(row.get("fallback_status") != "scored" for row in fallback_predictions),
        "distilbert_binary_eligible": len(fallback_binary),
        "distilbert_excluded": fallback_excluded,
        "distilbert_exclusions_by_reference_label": fallback_excluded_by_label,
    }

    scorecard = []
    for metric, value in metrics.items():
        scorecard.append({
            "metric": metric,
            "numerator": value["numerator"],
            "denominator": value["denominator"],
            "percentage": value["percentage"],
        })
    with FINAL_SCORECARD.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=["metric", "numerator", "denominator", "percentage"])
        writer.writeheader()
        writer.writerows(scorecard)

    result = {
        "dataset": {
            "source_workbook": manifest["source_workbook"],
            "source_sha256": manifest["source_sha256"],
            "previously_reported_completed_reviews": 899,
            "actual_completed_reviews": manifest["completed_count"],
            "excluded_incomplete_reviews": manifest["excluded_incomplete_count"],
            "overall_reference_distribution": overall_distribution,
        },
        "pipeline": pipeline_stats,
        "metrics": metrics,
        "distilbert_exclusions": fallback_excluded,
        "semantic_audit": {
            "audited_prediction_count": len(judgments),
            "unclear_feature_judgments_excluded": semantic_audit["unclear_feature_judgments_excluded"],
            "unclear_opinion_judgments_excluded": semantic_audit["unclear_opinion_judgments_excluded"],
            "unclear_polarity_judgments_excluded_from_conditional_sentiment": semantic_audit["unclear_polarity_judgments_excluded_from_conditional_sentiment"],
            "reference_links_corrected": semantic_audit["corrected_reference_link_count"],
            "source_annotations_modified": False,
        },
        "reference_audit": {
            "complete_polar_feature_opinion_rows": len(reference_pair_rows),
            "meaningful_feature_opinion_flag_mismatches": len(meaningful_flag_mismatches),
            "nonliteral_evidence_examples": len(reference_audit["literal_evidence_mismatches"]),
            "shipping_scope_rows": len(reference_audit["shipping_scope_rows"]),
        },
    }
    FINAL_RESULTS.write_text(json.dumps(result, indent=2, ensure_ascii=False))

    def example(filter_fn, title):
        for row in judgments:
            if filter_fn(row):
                return title, row
        return title, None

    examples = [
        example(lambda r: all(r[field] == "yes" for field in ("feature_meaning", "opinion_meaning", "association", "polarity")), "Correct feature and opinion"),
        example(lambda r: all(r[field] == "yes" for field in ("feature_meaning", "opinion_meaning", "association", "polarity")) and r["notes"], "Semantically equivalent prediction"),
        example(lambda r: r["feature_meaning"] == "no", "Incorrect feature extraction"),
        example(lambda r: r["opinion_meaning"] == "no", "Incorrect opinion extraction"),
        example(lambda r: r["feature_meaning"] == r["opinion_meaning"] == "yes" and r["association"] == "no", "Incorrect feature-opinion association"),
        example(lambda r: r["feature_meaning"] == r["opinion_meaning"] == r["association"] == "yes" and r["polarity"] == "no", "Incorrect sentiment classification"),
    ]

    fallback_correct = next((row for row in fallback_binary if row["reference_overall"] == row["predicted_sentiment"]), None)
    fallback_incorrect = next((row for row in fallback_binary if row["reference_overall"] != row["predicted_sentiment"]), None)

    metric_labels = {
        "t5_feature_extraction_correctness": "T5 Feature Extraction Correctness",
        "t5_opinion_extraction_correctness": "T5 Opinion Extraction Correctness",
        "t5_conditional_feature_sentiment_accuracy": "T5 Conditional Feature-level Sentiment Accuracy",
        "distilbert_general_sentiment_agreement": "DistilBERT General Sentiment Agreement",
    }
    metric_rows = "".join(
        f"<tr><td>{html_escape(metric_labels.get(name, name))}</td><td>{value['numerator']}</td><td>{value['denominator']}</td><td>{value['percentage']:.2f}%</td></tr>"
        for name, value in metrics.items()
    )
    overall_rows = "".join(f"<tr><td>{html_escape(k)}</td><td>{v}</td></tr>" for k, v in sorted(overall_distribution.items()))

    example_rows = []
    for title, row in examples:
        if row:
            semantic_actions = [
                action["reason"] for action in row.get("audit_actions", [])
                if action["category"] not in {"invalid_reference_link", "duplicate_reference_link"}
            ]
            audited_notes = "; ".join(semantic_actions) or row["notes"] or "Source-checked against the complete review."
            example_rows.append(
                f"<tr><td>{html_escape(title)}</td><td>{html_escape(row['review_key'])}</td>"
                f"<td>{html_escape(row['feature'])} / {html_escape(row['opinion'])} / {html_escape(row['sentiment'])}</td>"
                f"<td>{html_escape(audited_notes)}</td></tr>"
            )
    if fallback_correct:
        example_rows.append(
            f"<tr><td>Correct DistilBERT fallback</td><td>{html_escape(fallback_correct['review_key'])}</td>"
            f"<td>reference {html_escape(fallback_correct['reference_overall'])}; predicted {html_escape(fallback_correct['predicted_sentiment'])}</td>"
            f"<td>{html_escape(fallback_correct['review_text'][:500])}</td></tr>"
        )
    if fallback_incorrect:
        example_rows.append(
            f"<tr><td>Incorrect DistilBERT fallback</td><td>{html_escape(fallback_incorrect['review_key'])}</td>"
            f"<td>reference {html_escape(fallback_incorrect['reference_overall'])}; predicted {html_escape(fallback_incorrect['predicted_sentiment'])}</td>"
            f"<td>{html_escape(fallback_incorrect['review_text'][:500])}</td></tr>"
        )

    html = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ReviewLens checkpoint-RL900 NLP semantic evaluation</title>
<style>
body{{font-family:system-ui,-apple-system,sans-serif;margin:0;background:#edf3f5;color:#1f2d38}}
main{{max-width:1100px;margin:auto;padding:32px 24px 60px}}h1{{font-size:3rem;line-height:1.05}}h2{{margin-top:2em}}
.notice{{background:#fff3cd;border-left:5px solid #c59114;padding:12px 16px}}table{{border-collapse:collapse;width:100%;background:white}}
th,td{{border:1px solid #ccdbe4;padding:8px;text-align:left;vertical-align:top}}th{{background:#dce9ee}}
</style></head><body><main>
<h1>Final NLP semantic evaluation</h1>
<p>Independent reference dataset: <code>checkpoint-RL900.xlsx</code></p>
<div class="notice"><strong>Dataset validation:</strong> the workbook reports 900 complete reviews and 100 incomplete reviews, not 899 and 101. This report therefore evaluates the exact 900 completed workbook records and records the count mismatch.</div>
<h2>Methodology</h2>
<p>The finalized T5 FP32 feature-opinion-sentiment pipeline and conditional Amazon DistilBERT fallback were run on the exact completed review texts. Adjudication compared feature meaning, opinion meaning, feature-opinion association and sentiment polarity with the original review and locked reference evidence. Lexical exactness was not the primary criterion.</p>
<h2>Dataset statistics</h2>
<table><tr><th>Statistic</th><th>Count</th></tr>
<tr><td>Original workbook records</td><td>{pipeline_stats["completed_reviews"] + pipeline_stats["excluded_incomplete_reviews"]}</td></tr>
<tr><td>Completed records</td><td>{pipeline_stats["completed_reviews"]}</td></tr>
<tr><td>Excluded incomplete records</td><td>{pipeline_stats["excluded_incomplete_reviews"]}</td></tr>
<tr><td>Reference feature opinions</td><td>{pipeline_stats["reference_feature_opinions"]}</td></tr>
<tr><td>Reviews with reference feature opinions</td><td>{pipeline_stats["reference_reviews_with_feature_opinions"]}</td></tr>
<tr><td>Reviews without reference feature opinions</td><td>{pipeline_stats["reference_reviews_without_feature_opinions"]}</td></tr>
</table>
<h2>Overall sentiment distribution</h2><table><tr><th>Label</th><th>Reviews</th></tr>{overall_rows}</table>
<h2>Pipeline statistics</h2>
<table><tr><th>Statistic</th><th>Count</th></tr>
<tr><td>T5 retained feature predictions adjudicated</td><td>{pipeline_stats["t5_feature_predictions"]}</td></tr>
<tr><td>Reviews with retained T5 features</td><td>{pipeline_stats["reviews_with_retained_t5_features"]}</td></tr>
<tr><td>T5 inference failures</td><td>{pipeline_stats["t5_inference_failures"]}</td></tr>
<tr><td>DistilBERT routed reviews</td><td>{pipeline_stats["distilbert_routed_reviews"]}</td></tr>
<tr><td>DistilBERT inference failures</td><td>{pipeline_stats["distilbert_inference_failures"]}</td></tr>
<tr><td>Binary fallback eligibility</td><td>{pipeline_stats["distilbert_binary_eligible"]}</td></tr>
<tr><td>Fallback exclusions</td><td>{pipeline_stats["distilbert_excluded"]}</td></tr>
</table>
<h2>Primary metrics</h2>
<table><tr><th>Metric</th><th>Numerator</th><th>Denominator</th><th>Percentage</th></tr>{metric_rows}</table>
<p>Feature and opinion correctness use yes / (yes + no); unclear judgments are excluded from those denominators. Conditional feature-level sentiment uses only predictions with feature, opinion and association all judged yes and a decided polarity; unclear polarity is excluded. DistilBERT agreement includes only routed reviews whose reference and prediction are both positive or negative.</p>
<h2>Targeted semantic audit</h2>
<p>All {semantic_audit["raw_prediction_count"]} saved predictions have exactly one judgment, and prediction, review, feature, opinion and sentiment identifiers/content match the saved T5 outputs. The audit corrected {len(applied_overrides)} source-based judgments, removed {raw_link_violations} invalid reference links and resolved {len(link_resolutions)} duplicate reference links. The original batch files and annotations remain unchanged.</p>
<p>Batch 03 had {len(batch03_discrepancies)} saved reference-coverage flags. Re-reading the saved notes and original reviews classified them as follows; these meanings were not inferred from a missing reference ID alone:</p>
<table><tr><th>Recovered meaning</th><th>Predictions</th></tr>
{''.join(f"<tr><td>{html_escape(name.replace('_', ' '))}</td><td>{count}</td></tr>" for name, count in sorted(coverage_counts.items()))}
</table>
<p>Specific-product features were separated from whole-product praise, shipping/delivery, brand comparisons, usage contexts, neutral specifications and configuration facts. Feature, opinion, association and polarity are retained as independent judgments. A lexical scan flagged negation in {cue_scan_counts["negation"]}, contrast in {cue_scan_counts["contrast"]}, and comparison/qualifier cues in {cue_scan_counts["comparison_or_qualifier"]} prediction rows (categories overlap); targeted source checks included RL0299 (“fixed our lousy Wi-Fi”), RL0275 (“not nearly as nice”), RL0791’s qualified “ok,” RL0578’s “NOT true gold,” alternative-product comparisons, and the contextual “not been used” condition.</p>
<h2>Reference audit (annotations preserved)</h2>
<p>The original workbook and reference CSVs were not edited. After filtering reserved blank opinion slots, all {len(reference_pair_rows)} complete polar feature/opinion rows are consistent with the review-level feature-opinion flags ({len(meaningful_flag_mismatches)} remaining mismatches). The legacy structural checker reported {len(legacy_reference_issues)} entries, mainly blank reserved opinion rows and annotations for excluded incomplete reviews; {len(evidence_mismatches)} completed-review evidence citations do not occur literally in their associated source review and are documented with the full source text for separate human review. The separate audit lists {len(reference_audit["shipping_scope_rows"])} arrival, packaging or fulfillment-related reference rows for scope review; these are not silently reclassified.</p>
<p>Unclear feature judgments: {semantic_audit["unclear_feature_judgments_excluded"]} excluded from feature correctness; unclear opinion judgments: {semantic_audit["unclear_opinion_judgments_excluded"]} excluded from opinion correctness; unclear association judgments: {semantic_audit["unclear_association_judgments_excluded_from_conditional_sentiment"]} are not scored as conditional sentiment successes or errors; unclear polarity among predictions with all three semantic dimensions yes: {semantic_audit["unclear_polarity_judgments_excluded_from_conditional_sentiment"]} excluded from conditional sentiment. Inference failures: T5 {pipeline_stats["t5_inference_failures"]}; DistilBERT {pipeline_stats["distilbert_inference_failures"]}. Fallback exclusions by reference label: {html_escape(fallback_excluded_by_label)}.</p>
<h2>Representative adjudication examples</h2>
<table><tr><th>Category</th><th>Review</th><th>Prediction</th><th>Adjudication evidence</th></tr>{''.join(example_rows)}</table>
<h2>Limitations</h2>
<ul>
<li>References are AI-generated and pending human verification.</li>
<li>Semantic adjudication is AI-assisted and source-based, not independent human validation.</li>
<li>The report evaluates completed records in the supplied workbook, not a guaranteed fully independent random sample.</li>
<li>Conditional sentiment accuracy excludes predictions that fail feature, opinion or association checks.</li>
<li>DistilBERT agreement excludes mixed, neutral, factual and unclear reference labels.</li>
<li>Prediction correctness does not establish extraction completeness or recall.</li>
</ul>
<h2>Evidence files</h2>
<ul>
<li><a href="scorecard_audited.csv">Audited scorecard CSV</a></li>
<li><a href="results_audited.json">Audited structured results JSON</a></li>
<li><a href="semantic_adjudication_audited.jsonl">Audited semantic adjudication JSONL</a></li>
<li><a href="semantic_audit_findings.json">Semantic audit findings</a></li>
<li><a href="reference_audit.json">Reference inconsistencies and scope audit</a></li>
<li><a href="checkpoint_manifest.json">Dataset manifest</a></li>
<li><a href="pipeline/fallback_for_adjudication.json">DistilBERT fallback data</a></li>
</ul>
</main></body></html>"""
    FINAL_REPORT.write_text(html, encoding="utf-8")
    (PIPELINE / "progress_audited.json").write_text(json.dumps({
        "stage": "audited_and_scored",
        "evaluated_reviews": manifest["completed_count"],
        "t5_feature_predictions": len(judgments),
        "semantic_batches": 10,
        "distilbert_routed_reviews": len(fallback),
        "distilbert_binary_eligible": len(fallback_binary),
        "html_report": str(FINAL_REPORT),
        "scorecard": str(FINAL_SCORECARD),
        "results": str(FINAL_RESULTS),
    }, indent=2))
    print(json.dumps({
        "metrics": metrics,
        "pipeline": pipeline_stats,
        "audit": {
            "manual_overrides": len(applied_overrides),
            "removed_invalid_links": raw_link_violations,
            "resolved_duplicate_links": len(link_resolutions),
            "batch03_recovered_outcomes": coverage_counts,
        },
        "report": str(FINAL_REPORT),
    }, indent=2))


if __name__ == "__main__":
    main()
