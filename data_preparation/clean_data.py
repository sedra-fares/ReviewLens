
from pathlib import Path
import hashlib
import json
import re
import pandas as pd


# Dataset paths
ROOT = Path(__file__).resolve().parents[1]

RAW_PATH = ROOT / "data" / "raw" / "electronics_sample.jsonl"
PROCESSED_PATH = ROOT / "data" / "processed" / "electronics_cleaned.jsonl"

PROCESSED_PATH.parent.mkdir(parents=True, exist_ok=True)


# Normalize whitespace without changing meaning
def clean_text(value):
    if pd.isna(value):
        return ""

    return re.sub(r"\s+", " ", str(value)).strip()


# Generate a deterministic review ID
def generate_review_id(row):
    identity = json.dumps(
        [
            row["user_id"],
            row["asin"],
            int(row["timestamp"]),
            row["text"]
        ],
        ensure_ascii=False
    )

    return hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()


# Load the raw dataset
print("Loading raw dataset...")

df = pd.read_json(
    RAW_PATH,
    lines=True,
    dtype=False
)

initial_count = len(df)

print(f"Original reviews: {initial_count:,}")


# 1. Select required fields
required_columns = [
    "asin",
    "parent_asin",
    "user_id",
    "rating",
    "title",
    "text",
    "timestamp",
    "helpful_vote",
    "verified_purchase"
]

df = df[required_columns].copy()


# 2. Remove missing or blank essential fields
essential_columns = [
    "asin",
    "parent_asin",
    "user_id",
    "rating",
    "text",
    "timestamp"
]

before = len(df)

df = df.dropna(subset=essential_columns).copy()

for column in ["asin", "parent_asin", "user_id", "text"]:
    df = df[df[column].str.strip().ne("")]

print(f"Missing or empty essential fields removed: {before - len(df):,}")


# 3. Validate ratings
before = len(df)

df["rating"] = pd.to_numeric(
    df["rating"],
    errors="coerce"
)

df = df[df["rating"].isin([1, 2, 3, 4, 5])].copy()

df["rating"] = df["rating"].astype("int64")

print(f"Invalid ratings removed: {before - len(df):,}")


# 4. Validate timestamps
before = len(df)

df["timestamp"] = pd.to_numeric(
    df["timestamp"],
    errors="coerce"
)

df = df[
    df["timestamp"].notna()
    & df["timestamp"].mod(1).eq(0)
    & df["timestamp"].ge(0)
    ].copy()

df["review_datetime"] = pd.to_datetime(
    df["timestamp"],
    unit="ms",
    utc=True,
    errors="coerce"
)

df = df.dropna(subset=["review_datetime"]).copy()

df["timestamp"] = df["timestamp"].astype("int64")

print(f"Invalid timestamps removed: {before - len(df):,}")


# 5. Validate helpful votes
before = len(df)

votes = pd.to_numeric(
    df["helpful_vote"],
    errors="coerce"
)

valid_votes = (
        df["helpful_vote"].isna()
        | (
                votes.notna()
                & votes.ge(0)
                & votes.mod(1).eq(0)
        )
)

df = df[valid_votes].copy()

df["helpful_vote"] = votes.loc[df.index].astype("Int64")

print(f"Invalid helpful votes removed: {before - len(df):,}")


# 6. Validate verified purchase
before = len(df)

df = df[
    df["verified_purchase"].map(
        lambda value: isinstance(value, bool)
    )
].copy()

print(f"Invalid verified purchases removed: {before - len(df):,}")


# 7. Remove duplicate reviews
before = len(df)

df = df.drop_duplicates(
    subset=["user_id", "asin", "timestamp", "text"]
).copy()

print(f"Duplicate reviews removed: {before - len(df):,}")


# 8. Generate review IDs using original text
df["review_id"] = df.apply(
    generate_review_id,
    axis=1
)


# 9. Clean review text and title
df["text"] = df["text"].apply(clean_text)
df["title"] = df["title"].apply(clean_text)


# 10. Convert datetime to ISO 8601
# Preserve millisecond precision
df["review_datetime"] = (
        df["review_datetime"]
        .dt.strftime("%Y-%m-%dT%H:%M:%S.%f")
        .str[:-3] + "Z"
)


# 11. Arrange the final schema
final_columns = [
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
]

df = df[final_columns]


# 12. Sort reviews chronologically for Kafka replay
# Oldest reviews come first
df = df.sort_values(
    by="timestamp",
    ascending=True,
    kind="stable"
).reset_index(drop=True)

print("Reviews sorted chronologically.")

# 13. Save the cleaned dataset
df.to_json(
    PROCESSED_PATH,
    orient="records",
    lines=True,
    force_ascii=False
)


# Cleaning summary
final_count = len(df)
removed_count = initial_count - final_count

print("\n===== Cleaning Summary =====")
print(f"Original reviews: {initial_count:,}")
print(f"Removed reviews: {removed_count:,}")
print(f"Cleaned reviews: {final_count:,}")
print(f"Final columns: {df.shape[1]}")
print(f"Retention rate: {final_count / initial_count * 100:.3f}%")

print(f"\nCleaned dataset saved to: {PROCESSED_PATH}")
