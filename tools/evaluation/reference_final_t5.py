"""Independent Hugging Face reference for the final T5 JVM validation."""
# Offline reference verification with Transformers and restored local weights.
# Full parity replay obtains case metadata from the frozen private reference file.
import argparse
import json
import re
import time
from pathlib import Path

import torch
from transformers import AutoModelForSeq2SeqLM, AutoTokenizer

from tools.model_preparation.t5_assets import (
    MAX_GENERATED_TOKENS, MAX_SOURCE_TOKENS, PROMPT, SUFFIX, add_asset_arguments, write_prompt,
)

FIXTURES = [
("The screen is wonderful and clear.", "Positive screen; wonderful and clear."),
("Battery life is not bad.", "Positive battery life; retain the negation in not bad."),
("The battery is bad but the camera is excellent.", "Negative battery; positive camera."),
("The camera is good but struggles at night.", "Positive camera generally; negative camera in low light."),
("The battery and screen are excellent.", "Positive battery and positive screen share excellent."),
("It has a USB-C port.", "Factual specification; no sentiment."),
("The USB-C port stopped working.", "Negative USB-C port; stopped working."),
("I carried a coffee bottle.", "Irrelevant factual mention; no sentiment."),
("Died after two months.", "Negative durability complaint without an explicit feature."),
("The charger stopped working, but the battery is fine.", "Negative charger; battery fine is favorable or mildly positive."),
("The screen is not good.", "Negative screen; do not detach the negation."),
("I expected the battery to be terrible, but it lasts all day.", "Positive actual battery life; terrible is an expectation."),
("Great product.", "Positive overall with no specific feature."),
("Don't buy this.", "Negative advice with no specific feature."),
("The sound is good, the microphone is terrible, and the battery lasts all day.", "Positive sound and battery life; negative microphone."),
("It comes with a charger and a USB cable.", "Factual included accessories; no sentiment."),
("The camera is excellent during the day but terrible at night.", "Positive daytime camera; negative nighttime camera."),
("The battery drains quickly and the phone overheats.", "Negative battery drain and negative phone overheating."),
("Works perfectly 👍.", "Positive overall with no specific feature."),
("Great, another charger that died after a week 🙄.", "Negative charger failure; great is sarcastic."),
]


def json_line(values):
    return json.dumps(values, ensure_ascii=False, separators=(",", ":"))


def bounded_text(text, tokenizer):
    """Fit the prompt and whole source words within the reference token budget."""
    original = tokenizer(PROMPT + text + SUFFIX, return_offsets_mapping=True)
    if len(original.input_ids) <= MAX_SOURCE_TOKENS:
        return text

    available = MAX_SOURCE_TOKENS - len(tokenizer(PROMPT + SUFFIX).input_ids)
    source = tokenizer(text, add_special_tokens=False, return_offsets_mapping=True)
    last = source.offset_mapping[available - 1][1]
    ends = [match.end() for match in re.finditer(r"\S+", text) if match.end() <= last] or [last]
    while ends and len(tokenizer(PROMPT + text[:ends[-1]] + SUFFIX).input_ids) > MAX_SOURCE_TOKENS:
        ends.pop()
    return text[:ends[-1]] if ends else ""


def load_inputs(case_manifest):
    fixtures = [
        dict(case_id="final_%02d" % (i+1), kind="final_fixture", challenge=expectation,
             text=text, original_text=text)
        for i, (text, expectation) in enumerate(FIXTURES)
    ]
    if case_manifest is None:
        return fixtures

    # Reuse the frozen case order and challenge labels. Keep original inputs only,
    # so a parity replay always regenerates token IDs and predictions from the model.
    fields = ("case_id", "kind", "challenge", "text", "original_text",
              "rating", "parent_asin", "language")
    with case_manifest.open(encoding="utf-8") as stream:
        cases = [
            {key: row[key] for key in fields if key in row}
            for row in (json.loads(line) for line in stream if line.strip())
        ]
    if (len(cases) != 350 or len({row["case_id"] for row in cases}) != 350
            or cases[:len(fixtures)] != fixtures):
        raise ValueError("Expected the frozen 350-case T5 reference with its original fixture order")
    return cases


def load_model(path):
    tokenizer = AutoTokenizer.from_pretrained(path, local_files_only=True, use_fast=True)
    model = AutoModelForSeq2SeqLM.from_pretrained(path, local_files_only=True, weights_only=True).eval()
    return tokenizer, model


def generate(model, packet):
    return model.generate(**packet, max_new_tokens=MAX_GENERATED_TOKENS, do_sample=False, num_beams=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_asset_arguments(parser)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--case-manifest", type=Path, help="frozen private 350-case reference JSONL")
    modes.add_argument("--fixtures-only", action="store_true", help="run the built-in synthetic fixtures")
    modes.add_argument("--benchmark", action="store_true", help="time an existing full reference run")
    args = parser.parse_args()
    torch.set_num_threads(2)
    torch.set_num_interop_threads(1)
    output_dir = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    if args.benchmark:
        benchmark(args.model_dir, output_dir)
        return
    if (output_dir / "reference.jsonl").exists():
        parser.error("Choose an output directory without an existing reference.jsonl")
    inputs = load_inputs(args.case_manifest)
    # Save the exact prompt so Scala can use the same encoder input as the reference.
    write_prompt(output_dir)
    start = time.perf_counter()
    tokenizer, model = load_model(args.model_dir)
    load = time.perf_counter()-start
    timings = []
    cold_started = time.perf_counter()
    with torch.inference_mode():
        generate(model, tokenizer(PROMPT + bounded_text(inputs[0]["text"], tokenizer) + SUFFIX,
                                  return_tensors="pt"))
    cold_ms = (time.perf_counter()-cold_started)*1000
    with (output_dir / "reference.jsonl").open("w", encoding="utf-8") as out, torch.inference_mode():
        for index in range(0, len(inputs), 4):
            group = inputs[index:index+4]
            scored = [r for r in group if r.get("language", "eng") == "eng" and r["text"].strip()]
            results = {}
            start = time.perf_counter()
            if scored:
                trimmed = [bounded_text(r["text"], tokenizer) for r in scored]
                packet = tokenizer([PROMPT+t+SUFFIX for t in trimmed], padding=True, return_tensors="pt")
                generated = generate(model, packet)
                for i, row in enumerate(scored):
                    attended = int(packet.attention_mask[i].sum())
                    ids = generated[i].tolist()[1:]
                    if 1 in ids:
                        ids = ids[:ids.index(1)+1]
                    results[row["case_id"]] = dict(retained=trimmed[i], input_ids=packet.input_ids[i,:attended].tolist(),
                        attention=packet.attention_mask[i,:attended].tolist(), generated=ids,
                        raw=tokenizer.decode(ids,skip_special_tokens=True))
            elapsed = time.perf_counter()-start
            if scored:
                timings.append(dict(engine="hugging_face",batch_size=4,reviews=len(scored),seconds=elapsed))
            for row in group:
                out.write(json_line({**row, **results.get(row["case_id"], {})})+"\n")
            out.flush()
    # The companion JSONL carries encoded IDs, generated IDs and decoded text for parity.
    (output_dir/"reference_performance.json").write_text(json_line(dict(load_seconds=load,cold_ms=cold_ms,batches=timings))+"\n")
    print(f"PASS Hugging Face {len(inputs)} cases, {sum(t['reviews'] for t in timings)} scored inputs",flush=True)


def benchmark(model_dir, output_dir):
    import resource

    rows = [json.loads(line) for line in (output_dir / "reference.jsonl").read_text().splitlines()]
    actual = sorted((row for row in rows if row["kind"] == "actual" and "input_ids" in row),
                    key=lambda row: len(row["input_ids"]))
    if len(actual) < 64:
        raise ValueError("The benchmark requires a full reference run with at least 64 scored reviews")
    chosen = [actual[i * (len(actual)-1)//63] for i in range(64)]
    started = time.perf_counter()
    tokenizer, model = load_model(model_dir)
    load = time.perf_counter()-started
    timings = []
    with torch.inference_mode():
        warm = time.perf_counter()
        generate(model, tokenizer(PROMPT + bounded_text(rows[0]["text"], tokenizer) + SUFFIX,
                                  return_tensors="pt"))
        cold = (time.perf_counter()-warm)*1000
        for size in (1,4,8,16):
            for begin in range(0,len(chosen),size):
                group = chosen[begin:begin+size]
                started = time.perf_counter()
                cpu = time.process_time()
                texts = [bounded_text(row["text"], tokenizer) for row in group]
                packet = tokenizer([PROMPT+text+SUFFIX for text in texts],padding=True,return_tensors="pt")
                generation = time.perf_counter()
                tokens = generate(model, packet)
                parsing = time.perf_counter()
                labels = {"positive","negative","neutral"}
                def count(output):
                    return sum(fragment.count(":") == 2 and fragment.rsplit(":",1)[1].strip().lower() in labels
                               for fragment in output.split(","))
                decoded = tokenizer.batch_decode(tokens,skip_special_tokens=True)
                triplets = sum(count(text) for text in decoded)
                def trim(value):
                    ids = value.tolist()[1:]
                    return ids[:ids.index(1)+1] if 1 in ids else ids
                end = time.perf_counter()
                timings.append(dict(batch_size=size,reviews=len(group),seconds=end-started,cpu_seconds=time.process_time()-cpu,
                    tokenization_ms=(generation-started)*1000,generation_ms=(parsing-generation)*1000,
                    parsing_ms=(end-parsing)*1000,triplets=triplets,
                    exact_generated=sum(trim(value) == row["generated"] for value,row in zip(tokens,group))))
            print(f"PASS Hugging Face reference benchmark batch {size}",flush=True)
    (output_dir/"reference_benchmark.json").write_text(json_line(dict(load_seconds=load,cold_ms=cold,batches=timings,
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))+"\n")


if __name__=="__main__":
    main()
