"""Pinned asset names and prompt shared by T5 export and reference inference."""

import json
import os
from pathlib import Path

CHECKPOINT = "aspect-opinion-sentiment_AOS-triplet"
REVISION = "e4fec879a129fd46de1c9822a7d8c25244781219"
MAX_SOURCE_TOKENS = 512
MAX_GENERATED_TOKENS = 250
DEFAULT_MODEL_DIR = Path("target/absa-study/opinion-aware") / CHECKPOINT
DEFAULT_OUTPUT_DIR = Path("target/absa-study/final-t5-onnx")

PROMPT = (
    "Definition: The output will be the aspects (both implicit and explicit), "
    "the corresponding opinion/describing terms, and the sentiment polarity (positive, negative, neutral). "
    "Use the format aspect:opinion:sentiment. \n\n"
    "Example 1-\ninput: Free Wi-Fi throughout the hotel\n"
    "output: wi-fi:free:positive\n\n"
    "Now complete the following example-\ninput: "
)
SUFFIX = " \noutput:"


def add_asset_arguments(parser):
    """Allow local model and output directories to be selected for either tool."""
    parser.add_argument(
        "--model-dir", type=Path,
        default=Path(os.environ.get("REVIEWLENS_T5_SOURCE_MODEL", DEFAULT_MODEL_DIR)),
        help="directory containing the pinned local Hugging Face model and tokenizer",
    )
    parser.add_argument(
        "--output-dir", type=Path,
        default=Path(os.environ.get("REVIEWLENS_T5_GRAPHS", DEFAULT_OUTPUT_DIR)),
        help="directory for generated model or reference files",
    )


def write_prompt(output_dir):
    payload = json.dumps(dict(prefix=PROMPT, suffix=SUFFIX), ensure_ascii=False, separators=(",", ":"))
    (output_dir / "prompt.json").write_text(payload + "\n", encoding="utf-8")
