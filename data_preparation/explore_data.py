from pathlib import Path
import pandas as pd

# Define the dataset path
ROOT = Path(__file__).resolve().parents[1]
RAW_PATH = ROOT / "data" / "raw" / "electronics_sample.jsonl"

# Load the saved dataset
df = pd.read_json(RAW_PATH, lines=True, convert_dates=False)

# 1. Dataset dimensions
print("\n===== Dataset Shape =====")
print(f"Rows: {df.shape[0]:,}")
print(f"Columns: {df.shape[1]}")

# 2. Column names
print("\n===== Columns =====")
print(df.columns.tolist())

# 3. Data types
print("\n===== Data Types =====")
print(df.dtypes)

# 4. Missing values
print("\n===== Missing Values =====")
print(df.isnull().sum())

# 5. Empty review texts
print("\n===== Empty Review Texts =====")
print(df["text"].fillna("").str.strip().eq("").sum())

# 6. Duplicate reviews
print("\n===== Duplicate Reviews =====")
print(df.duplicated(
    subset=["user_id", "asin", "timestamp", "text"]
).sum())

# 7. Rating distribution
print("\n===== Rating Distribution =====")
print(df["rating"].value_counts().sort_index())

# 8. Customer and product diversity
print("\n===== Dataset Diversity =====")
print(f"Unique customers: {df['user_id'].nunique():,}")
print(f"Unique products: {df['asin'].nunique():,}")
print(f"Unique parent products: {df['parent_asin'].nunique():,}")

# 9. Timestamp exploration
dates = pd.to_datetime(
    df["timestamp"],
    unit="ms",
    utc=True,
    errors="coerce"
)

print("\n===== Review Date Range =====")
print(f"Earliest review: {dates.min()}")
print(f"Latest review: {dates.max()}")
print(f"Invalid timestamps: {dates.isna().sum()}")

# 10. Reviews per year
print("\n===== Reviews Per Year =====")
print(dates.dt.year.value_counts().sort_index())

# 11. Most reviewed products
print("\n===== Top 10 Reviewed Products =====")
print(df["parent_asin"].value_counts().head(10))

# 12. Chronological order
print("\n===== Chronological Order =====")
print(f"Already sorted by timestamp: {dates.is_monotonic_increasing}")