from datasets import load_dataset
from pathlib import Path
import json

SAMPLE_SIZE = 50_000

# Define the output file path
ROOT = Path(__file__).resolve().parents[1]
RAW_PATH = ROOT / "data" / "raw" / "electronics_sample.jsonl"

# Ensure the output directory exists
RAW_PATH.parent.mkdir(parents=True, exist_ok=True)

# Load the Electronics dataset
dataset = load_dataset(
    "json",
    data_files="https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Electronics.jsonl.gz",
    split="train",
    streaming=True
)

# Retrieve and save 50,000 reviews
print("Retrieving Electronics reviews...")

count = 0

with open(RAW_PATH, "w", encoding="utf-8") as file:
    for review in dataset.take(SAMPLE_SIZE):
        file.write(json.dumps(review, ensure_ascii=False) + "\n")
        count += 1

        if count % 5000 == 0:
            print(f"Saved {count:,} reviews")

print(f"\nTotal reviews saved: {count:,}")
print(f"Dataset saved to: {RAW_PATH}")