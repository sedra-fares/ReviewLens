
from pathlib import Path
from datetime import datetime, timezone, timedelta
import json
import re


ROOT = Path(__file__).resolve().parents[1]

PROCESSED_PATH = (
        ROOT / "data" / "processed" / "electronics_cleaned.jsonl"
)

EXPECTED_FIELDS = {
    "review_id",
    "asin",
    "parent_asin",
    "user_id",
    "rating",
    "title",
    "text",
    "timestamp",
    "review_datetime",
    "helpful_vote",
    "verified_purchase"
}

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

seen_ids = set()
errors = []
total_reviews = 0


def validate_review(review):
    issues = []

    # 1. Validate schema
    if not isinstance(review, dict):
        return ["Record is not a JSON object"]

    if set(review.keys()) != EXPECTED_FIELDS:
        return ["Incorrect schema"]

    # 2. Validate review ID
    review_id = review["review_id"]

    if (
            not isinstance(review_id, str)
            or not re.fullmatch(r"[0-9a-f]{64}", review_id)
    ):
        issues.append("Invalid review ID")

    elif review_id in seen_ids:
        issues.append("Duplicate review ID")

    else:
        seen_ids.add(review_id)

    # 3. Validate essential string fields
    for field in ["asin", "parent_asin", "user_id", "text"]:
        value = review[field]

        if not isinstance(value, str) or not value.strip():
            issues.append(f"Invalid {field}")

    # 4. Validate title
    if not isinstance(review["title"], str):
        issues.append("Invalid title")

    # 5. Validate rating
    rating = review["rating"]

    if type(rating) is not int or not 1 <= rating <= 5:
        issues.append("Invalid rating")

    # 6. Validate timestamp and datetime consistency
    timestamp = review["timestamp"]

    if type(timestamp) is not int or timestamp < 0:
        issues.append("Invalid timestamp")

    else:
        try:
            expected_datetime = (
                    EPOCH + timedelta(milliseconds=timestamp)
            ).isoformat(timespec="milliseconds").replace(
                "+00:00", "Z"
            )

            if review["review_datetime"] != expected_datetime:
                issues.append("Timestamp and datetime mismatch")

        except (ValueError, OverflowError):
            issues.append("Invalid datetime")

    # 7. Validate helpful votes
    votes = review["helpful_vote"]

    if votes is not None:
        if type(votes) is not int or votes < 0:
            issues.append("Invalid helpful votes")

    # 8. Validate verified purchase
    if type(review["verified_purchase"]) is not bool:
        issues.append("Invalid verified purchase")

    # 9. Validate normalized whitespace
    for field in ["title", "text"]:
        value = review[field]

        if isinstance(value, str):
            normalized = re.sub(r"\s+", " ", value).strip()

            if value != normalized:
                issues.append(f"Unnormalized {field}")

    return issues


print("Validating cleaned dataset...\n")

with open(PROCESSED_PATH, "r", encoding="utf-8") as file:

    for line_number, line in enumerate(file, start=1):
        total_reviews += 1

        try:
            review = json.loads(line)
            issues = validate_review(review)

            if issues:
                errors.append((line_number, issues))

        except json.JSONDecodeError:
            errors.append((line_number, ["Invalid JSON"]))


# Validation summary
print("===== Validation Summary =====")
print(f"Total reviews: {total_reviews:,}")
print(f"Unique valid review IDs: {len(seen_ids):,}")
print(f"Valid reviews: {total_reviews - len(errors):,}")
print(f"Invalid reviews: {len(errors):,}")

if total_reviews > 0 and not errors:
    print("\nSUCCESS: All validation checks passed.")

else:
    print("\nFAILED: Dataset is empty or contains validation errors.")

    for line_number, issues in errors[:10]:
        print(f"Line {line_number}: {', '.join(issues)}")

    raise SystemExit(1)
