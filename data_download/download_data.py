from datasets import load_dataset
from pathlib import Path
from collections import Counter
import json


# Configuration
REVIEWS_PER_CANDIDATE = 650
REQUIRED_REVIEWS = 300
PRODUCTS_PER_BRAND = 5
MAX_SAVED_REVIEWS = 47_079

ROOT = Path(__file__).resolve().parents[1]

CANDIDATES_PATH = (
        ROOT / "data" / "processed" / "product_candidates.jsonl"
)

RAW_PATH = (
        ROOT / "data" / "raw" / "electronics_targeted.jsonl"
)

RAW_PATH.parent.mkdir(parents=True, exist_ok=True)


# 1. Load candidate products
def load_candidates():

    candidates = {}

    for path in sorted(CANDIDATES_PATH.glob("part-*.json")):

        with path.open(encoding="utf-8") as file:

            for line in file:

                product = json.loads(line)
                candidates[product["parent_asin"]] = product

    if not candidates:
        raise ValueError("No candidate products found.")

    return candidates


# 2. Retrieve targeted reviews
def retrieve_reviews(candidates):

    counts = Counter()
    seen = set()

    # Use a fixed dataset revision to improve reproducibility.
    base_url = (
        "https://huggingface.co/datasets/"
        "McAuley-Lab/Amazon-Reviews-2023/"
        "resolve/758b2e8f09ca2239eeac8fb9cd9ea83d19785f7a/"
        "raw_review_Electronics"
    )

    parquet_files = [
        f"{base_url}/full-{i:05d}-of-00034.parquet"
        for i in range(34)
    ]

    # Stream the source dataset without downloading
    # the entire Electronics dataset locally.
    dataset = load_dataset(
        "parquet",
        data_files=parquet_files,
        split="train",
        streaming=True
    )

    brands = {
        product["brand"]
        for product in candidates.values()
    }

    scanned = 0
    saved = 0

    print("Retrieving targeted Electronics reviews...")
    print(f"Maximum reviews per candidate: {REVIEWS_PER_CANDIDATE}")
    print(f"Maximum total saved reviews: {MAX_SAVED_REVIEWS:,}")

    # Exclusive creation prevents accidental overwriting
    # of an existing raw dataset.
    with RAW_PATH.open("x", encoding="utf-8") as file:

        for review in dataset:

            scanned += 1
            product_id = review.get("parent_asin")

            # Keep reviews belonging to candidate products
            # that have not reached the retrieval cap.
            if (
                    product_id in candidates
                    and counts[product_id] < REVIEWS_PER_CANDIDATE
            ):

                text = review.get("text")

                # Exclude missing or empty review text.
                if isinstance(text, str) and text.strip():

                    # Identify duplicate reviews during retrieval.
                    review_key = (
                        product_id,
                        review.get("user_id"),
                        review.get("timestamp"),
                        text
                    )

                    if review_key not in seen:

                        seen.add(review_key)

                        # Preserve the original review record.
                        file.write(
                            json.dumps(
                                review,
                                ensure_ascii=False
                            ) + "\n"
                        )

                        counts[product_id] += 1
                        saved += 1

                        # Stop at the configured saved-record cutoff.
                        # This matches the size of the original
                        # manually stopped retrieval.
                        if saved >= MAX_SAVED_REVIEWS:

                            print(
                                f"\nConfigured retrieval limit reached: "
                                f"{saved:,} reviews"
                            )

                            break

                        # Report candidates reaching the buffered cap.
                        if counts[product_id] == REVIEWS_PER_CANDIDATE:

                            print(
                                f"Completed candidate: "
                                f"{product_id}"
                            )

            # Display retrieval progress.
            if scanned % 100_000 == 0:

                print(
                    f"Scanned: {scanned:,} | "
                    f"Saved: {saved:,}"
                )

            # Stop early if every brand has enough candidates
            # reaching the buffered retrieval target.
            if (
                    product_id in candidates
                    and counts[product_id] == REVIEWS_PER_CANDIDATE
            ):

                completed = Counter(
                    candidates[pid]["brand"]
                    for pid, count in counts.items()
                    if count >= REVIEWS_PER_CANDIDATE
                )

                if all(
                        completed[brand] >= PRODUCTS_PER_BRAND
                        for brand in brands
                ):

                    print(
                        "\nAll brands reached the buffered "
                        "retrieval target."
                    )

                    break

    print(f"\nTotal scanned: {scanned:,}")
    print(f"Total saved: {saved:,}")

    return counts


# 3. Display retrieval results
def show_summary(candidates, counts):

    print("\n========== RETRIEVAL SUMMARY ==========")

    qualified = Counter()

    for product_id, product in sorted(
            candidates.items(),
            key=lambda item: (
                    item[1]["brand"],
                    item[1]["candidate_rank"]
            )
    ):

        count = counts[product_id]

        # Products with at least 300 retrieved reviews
        # are provisionally eligible for final selection.
        if count >= REQUIRED_REVIEWS:
            qualified[product["brand"]] += 1

        print(
            f"{product['brand']:15} | "
            f"{product_id} | "
            f"{count:4} reviews"
        )

    print("\n========== BRAND SUMMARY ==========")

    for brand in sorted({
        product["brand"]
        for product in candidates.values()
    }):

        print(
            f"{brand:15} | "
            f"{qualified[brand]} provisionally qualified products"
        )

    print(f"\nDataset saved to: {RAW_PATH}")


# 4. Main execution
def main():

    # Protect the existing dataset before starting retrieval.
    if RAW_PATH.exists():

        raise FileExistsError(
            f"Dataset already exists: {RAW_PATH}\n"
            "Back up or rename the existing file before "
            "starting a new retrieval."
        )

    candidates = load_candidates()

    print(f"Loaded {len(candidates)} candidate products")

    counts = retrieve_reviews(candidates)

    show_summary(candidates, counts)


if __name__ == "__main__":
    main()