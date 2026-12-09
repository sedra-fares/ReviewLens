# Audited NLP evaluation

## Frozen checkpoint and results

The canonical local checkpoint is `artifacts/nlp_evaluation/checkpoint_rl900/`. It contains 900 completed artifact-backed Electronics review references drawn from the original 1,000-review sample. The last 100 entries were incomplete at this cutoff. The later `ReviewLens_1000_Completed_Annotations.xlsx` is a separate completed annotation workbook. The frozen reference remains `checkpoint-RL900.xlsx`. Both sets contain AI-generated references pending independent human verification.

| Audited primary metric | Numerator / denominator | Result |
|---|---:|---:|
| T5 feature extraction correctness | 585 / 682 | 85.78% |
| T5 opinion extraction correctness | 641 / 672 | 95.39% |
| T5 conditional feature-level sentiment accuracy | 518 / 536 | 96.64% |
| DistilBERT general sentiment agreement | 288 / 298 | 96.64% |

The archived aggregate CSV preserves these exact metric names, counts and percentages. The scorer regenerates the audited CSV from the frozen evidence.

The semantic adjudication checked each of the 687 emitted T5 records against the original review and accepted equivalent wording when the product, feature, opinion, polarity, temporal context and qualifiers were preserved. Feature and opinion denominators use decided yes/no judgments for their own dimension. Conditional sentiment additionally requires correct feature, opinion and association. DistilBERT scored 356 routed reviews. Mixed and other nonbinary draft references account for the 58 exclusions. Audited reference links resolve invalid or repeated associations while preserving the original workbook. These are AI-assisted quality measures on the specified cohorts. Conditional accuracy does not quantify missed opinions, and a localized source span can still refer to another product, an expectation, or a fact.

The historical 100-review run and earlier Qwen exact-triplet studies stay with the private comparison archive. Their cohorts and matching criteria differ from the audited checkpoint.

## Reproduce the audited scores from saved evidence

Obtain the team's private `audited-900` bundle. From its root, run `shasum -a 256 -c sha256.txt`, then copy its checkpoint directory to a private scratch location. The bundle supplies the frozen workbook, manifest, reference CSVs, saved T5 and Amazon predictions, fallback join, semantic judgment batches, audit overrides, and reference inconsistency records. Keep the original scorecard and JSON for comparison. The frozen workbook SHA-256 is `c94b792f35a22184f8ed2f8fb2588018d37964477efb8926a5b584138f2c9f4e`.

Run these commands from the repository root, pointing both variables at the actual local paths:

```sh
export REVIEWLENS_EVAL_DIR=/path/to/private/scratch/checkpoint_rl900
FROZEN_EVAL_DIR=/path/to/verified/bundle/artifacts/nlp_evaluation/checkpoint_rl900
python3 -m tools.evaluation.reviewlens_checkpoint_900_report
cmp "$REVIEWLENS_EVAL_DIR/scorecard_audited.csv" "$FROZEN_EVAL_DIR/scorecard_audited.csv"
cmp "$REVIEWLENS_EVAL_DIR/results_audited.json" "$FROZEN_EVAL_DIR/results_audited.json"
```

The scorer uses Python's standard library and saved decisions. It validates coverage, statuses, labels, links, and the workbook hash. It writes the audited CSV, JSON, semantic judgment JSONL, findings, and HTML. Keep the frozen manifest for byte comparison of the JSON, which includes its original provenance string.

## Archive and retention

The private PR #6 archive contains the source snapshot at `ee6cf37`, exact dependency versions, checksums, and restoration instructions. It preserves the original model-reference generator, workbook preparation, inference, semantic adjudication, and historical runs. Use the archived source when deliberately regenerating that evidence. The active scorer works directly from the frozen `audited-900` bundle. Its scorecard belongs to the 900-review checkpoint. Keep the completed 1,000-review annotation workbook separate.

The default private evidence path is `artifacts/nlp_evaluation/checkpoint_rl900/`. Keep raw reviews, annotations, predictions, judgments, and generated reports outside Git. The retained benchmark runs explicitly under `NlpOffline`.

## Streaming performance

The benchmark used an Apple Silicon machine with a local Kafka broker, Spark Structured Streaming, CPU FP32 T5, conditional Amazon DistilBERT and the local JSON sink. It reused the same 300-review archived Electronics cohort across test rates, with a 15-second warm-up at 2/sec and a separate measured window. End-to-end delay runs from Kafka record timestamp through committed JSON micro-batch. Outstanding work is Kafka-acknowledged events minus completed events at cutoff. Spark manages source offsets in its checkpoint.

| Pipeline | Offered/sec | Completed | Completed/sec | Outstanding at cutoff | End-to-end p50 / p95 |
|---|---:|---:|---:|---:|---:|
| Final | 3 | 895 / 900 | 2.98 | 5 | 2.03 / 4.22 s |
| Final | 5 | 1,427 / 1,500 | 4.76 | 73 | 15.12 / 20.11 s |
| Final | 7 | 1,461 / 2,100 | 4.87 | 639 | 53.17 / 85.42 s |
| Final | 10 | 1,481 / 3,000 | 4.94 | 1,519 | 72.50 / 145.54 s |
| Previous | 10 | 1,321 / 3,000 | 4.40 | 1,679 | 82.33 / 159.04 s |
| Final confirmation | 3 | 1,795 / 1,800 | 2.99 | 5 | 2.18 / 4.73 s |
| PR #6 verification | 3 | 897 / 900 | 2.99 | 3 | 1.58 / 2.93 s |

The first five trials and the PR #6 verification each measured 300 seconds. The PR #6 verification had zero failed batches and zero inference failures. The confirmation measured 600 seconds, had four events outstanding at midpoint and zero failed batches. Stability requires backlog at cutoff and second-half backlog growth each within two seconds of arrivals without a failed batch. At 5/sec, backlog plateaued above that margin. **Use 3 reviews/sec for this local setup.** The separate MongoDB integration needs its own measurement.

At matched 10/sec load, the final path completed 12.1% more reviews than the previous run. The previous path included language detection and unconditional Amazon inference for accepted English reviews. In a separate matched warm run, conditional Amazon cut median fallback stage time from 13.68 to 6.33 seconds on the same 300-review cohort, scoring the required 118 reviews. Amazon labels were identical on those shared inputs. The T5 stage reached about 5.79 reviews/sec while active in the final 10/sec run, which completed 4.94 reviews/sec through the sink. The 10/sec run used about 3.06 GiB peak sampled RSS. The 3/sec confirmation used 2.88 GiB peak sampled RSS, 531 MiB heap, and 1.14 / 2.58 seconds p50/p95 batch duration. Process RSS includes native and JVM allocations. No MongoDB writes or LLM calls were part of the measured path.

### Reproduce in an isolated test environment

Restore the 300-review cohort at `artifacts/nlp_evaluation/final_absa_comparison/evaluation_reviews.csv` and the [pinned production models](../tasks/nlp_implementation.md#restore-the-pinned-model-files). Use a running test Kafka broker. The runner creates fresh topics and temporary Spark checkpoints. To keep inputs outside the checkout, set `REVIEWLENS_BENCHMARK_COHORT` to the cohort CSV and `REVIEWLENS_BENCHMARK_OUTPUT` to a private scratch directory.

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'NlpOffline / runMain reviewlens.nlp.integration.FeedbackKafkaBenchmark 300 3,5,7,10 600'
```

The arguments are measured seconds per rate, comma-separated offered rates, and confirmation seconds. The runner writes the summary and per-trial timings under `artifacts/nlp_evaluation/final_nlp_integration/`. Use a scratch checkout so fresh measurements stay separate from saved results. Preserve the hardware, Java/Spark runtime, model revisions, threads and input order when comparing runs.

### Restore the historical comparison

The verified private historical-experiments archive contains `RESTORE.md`, a SHA-256 manifest, the previous benchmark and language detector, comparison runners, archived build settings and saved CSV/HTML evidence. Verify the manifest, then follow the restoration instructions in a scratch copy with the archived GlotLID checkpoint and the production model assets. The current runner reproduces the final workload without that language model. The table above preserves the measured historical baseline.
