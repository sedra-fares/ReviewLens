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

The default private evidence path is `artifacts/nlp_evaluation/checkpoint_rl900/`. Keep raw reviews, annotations, predictions, judgments, and generated reports outside Git. The retained benchmark remains a test-only performance entry point.

## Historical NLP-only streaming performance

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

The first five trials and the PR #6 verification each measured 300 seconds. The PR #6 verification had zero failed batches and zero inference failures. The confirmation measured 600 seconds, had four events outstanding at midpoint and zero failed batches. Stability requires backlog at cutoff and second-half backlog growth each within two seconds of arrivals without a failed batch. At 5/sec, backlog plateaued above that margin. **Use 3 reviews/sec for this local setup.** See the [integrated MongoDB benchmark](#integrated-mongodb-benchmark) for the operational path.

At matched 10/sec load, the final path completed 12.1% more reviews than the previous run. The previous path included language detection and unconditional Amazon inference for accepted English reviews. In a separate matched warm run, conditional Amazon cut median fallback stage time from 13.68 to 6.33 seconds on the same 300-review cohort, scoring the required 118 reviews. Amazon labels were identical on those shared inputs. The T5 stage reached about 5.79 reviews/sec while active in the final 10/sec run, which completed 4.94 reviews/sec through the sink. The 10/sec run used about 3.06 GiB peak sampled RSS. The 3/sec confirmation used 2.88 GiB peak sampled RSS, 531 MiB heap, and 1.14 / 2.58 seconds p50/p95 batch duration. Process RSS includes native and JVM allocations. No MongoDB writes or LLM calls were part of the measured path.

### Reproduce in an isolated test environment

Use the archived PR #6 source revision `dbaf0b0` and its build settings for this NLP-only run. The current `FeedbackKafkaBenchmark` supplies the original Kafka review columns without a catalog join, while `FeedbackPipeline.prepare` now requires nonempty `brand` and `product_type`. The archived cohort has 300 reviews and 299 distinct parent ASINs, no `product_type` field, and 251 nonempty brand values. The current prepared catalog matches only two reviews. The exploratory metadata report covers the 299 identifiers but lacks a normalized `product_type` and has only 251 nonempty brands. This branch has no complete canonical catalog for the historical cohort. If a matching catalog is recovered, the smallest adaptation is a `parent_asin` join before `processChunks` with a completeness check, preserving the local JSON sink and input order. Keep any rerun separate from the historical measurements.

Restore the 300-review cohort at `artifacts/nlp_evaluation/final_absa_comparison/evaluation_reviews.csv` and the [pinned production models](../tasks/nlp_implementation.md#restore-the-pinned-model-files). Use a running test Kafka broker. The runner creates fresh topics and temporary Spark checkpoints. To keep inputs outside the checkout, set `REVIEWLENS_BENCHMARK_COHORT` to the cohort CSV and `REVIEWLENS_BENCHMARK_OUTPUT` to a private scratch directory.

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.nlp.FeedbackKafkaBenchmark 300 3,5,7,10 600'
```

The arguments are measured seconds per rate, comma-separated offered rates, and confirmation seconds. The runner writes the summary and per-trial timings under `artifacts/nlp_evaluation/final_nlp_integration/`. Use a scratch checkout so fresh measurements stay separate from saved results. Preserve the hardware, Java/Spark runtime, model revisions, threads and input order when comparing runs.

### Restore the historical comparison

The verified private historical-experiments archive contains `RESTORE.md`, a SHA-256 manifest, the previous benchmark and language detector, comparison runners, archived build settings and saved CSV/HTML evidence. Verify the manifest, then follow the restoration instructions in a scratch copy with the archived GlotLID checkpoint and the production model assets. The archived final NLP-only runner uses no language model for language detection. The table above preserves the measured historical baseline.

## Integrated MongoDB benchmark

The integrated comparison used fresh isolated Kafka topics, Atlas collections, and Spark checkpoints for both runs. Each run sent the first 300 reviews from the same prepared JSONL in the same order, with the same catalog, models, Apple Silicon runtime and Spark configuration. The Python producer was configured for 3 reviews/sec. Spark used `local[2]`, a one-second trigger, a 32-review processing cap, and four T5 threads and batch size.

Temporary source copies added monotonic timers around validation and enrichment, row collection, preprocessing, T5, fallback, document conversion, and each MongoDB write stage. Those copies used separate build output. Kafka record timestamps and Spark checkpoint offsets and commits provided end-to-end latency, backlog, and committed throughput. Backlog is sampled Kafka acknowledgments minus committed progress. Drain is measured from the last Kafka send to the final commit.

Sequential stale-feedback cleanup used 75.25 seconds, 52.1% of the baseline callback time. It awaited one Atlas delete per eligible review. The optimized writer groups the same review-specific filters into ordered bulk deletes. T5 became the largest measured stage after cleanup was batched.

| Metric | Sequential cleanup | Batched cleanup |
|---|---:|---:|
| Cleanup stage total | 75.25 s | 8.44 s |
| All MongoDB write stages total | 84.63 s | 26.94 s |
| Whole-run processing throughput | 2.05 reviews/sec | 2.84 reviews/sec |
| Whole-run producer throughput | 2.97 reviews/sec | 2.97 reviews/sec |
| Kafka-to-commit latency, average | 33.5 s | 4.8 s |
| Kafka-to-commit latency, p95 | 50.2 s | 6.9 s |
| Peak sampled backlog | 125 reviews | 24 reviews |
| Backlog drain | 45.9 s | 4.9 s |
| Nonempty callback time, mean / p95 | 12.03 / 16.05 s | 3.06 / 4.04 s |
| Reviews / feedback stored | 300 / 361 | 300 / 361 |
| Observed invalid records / inference failures / MongoDB write failures | 0 / 0 / 0 | 0 / 0 / 0 |

In the optimized steady window, Spark committed **3.03 reviews/sec** against a measured producer rate of **2.96 reviews/sec**. Sampled backlog fell from 15 to 10 during that window and drained to zero. Both runs stored the same review and feedback contents, excluding MongoDB-generated identifiers. Each produced 247 feature records and 114 general fallback records.

The separate 30-review smoke test and replay verified product metadata, original review fields, grounding, unique indexes, stale feedback deletion, and preservation of an unrelated review field. The controlled Atlas regression verified that either inference-failure status preserves previously stored feedback. The [test commands](../tasks/nlp_implementation.md#smoke-and-regression-commands) reproduce those checks.

The sustained result covers one optimized 300-review run. Whole-run throughput includes startup and final drain. Latency includes checkpoint work after Atlas acknowledgment. Atlas interruptions between collection writes were not injected, and the collections are updated non-atomically. The integrated run verifies macOS ARM64 with Java 17 and Spark NLP Silicon. Other platforms and longer runs are outside this evidence.

### Spark trigger comparison

Three isolated runs kept the 300-review cohort, 32-review cap, models, T5 batch size and threads, and configured 3 reviews/sec producer rate unchanged. Latency runs from Kafka record timestamp to Spark commit. Validation and Atlas write times are summed across nonempty micro-batches. Atlas write time includes both upserts and stale-feedback cleanup.

| Metric | 1 second | 3 seconds | 5 seconds |
|---|---:|---:|---:|
| Full-run processing, reviews/sec | 2.87 | 2.85 | 2.80 |
| Steady-window processing, reviews/sec | 2.97 | 3.01 | 2.94 |
| Mean / p95 latency | 4.48 / 6.41 s | 6.58 / 10.68 s | 6.75 / 9.33 s |
| Peak sampled backlog | 22 | 38 | 30 |
| Drain after final send | 3.90 s | 4.72 s | 6.43 s |
| Nonempty micro-batches | 35 | 26 | 21 |
| Validation and enrichment total | 8.84 s | 6.09 s | 5.53 s |
| Atlas write total | 29.51 s | 35.31 s | 21.57 s |

Each run stored 300 reviews and 361 feedback records with zero invalid records and zero observed inference or MongoDB write failures. **Retain the 1-second trigger.** It had the lowest latency, peak backlog, and drain time, and kept pace with the approximately 2.96 reviews/sec producer in the steady window. Five seconds reduced Atlas and validation work but increased latency. These comparisons use one run per setting, so Atlas timing differences may include run-to-run variation.


## Feature alias evaluation

The experiment inspected 23 stored feature opinions from 16 Electronics reviews across four products, all positive, and ran 27 synthetic consistency cases through the pinned T5 extractor. The broader local replay reused 500 results and added 1,500 reviews selected by review-ID hash within product and star-rating groups. The combined 2,000 reviews covered 50 products, 43 product types and 400 reviews per star rating. The replay produced 1,465 feature opinions, 811 raw names and 764 names after the existing case, whitespace and legacy alias rules.

Reviewing the inventory with product types, opinions and selected source text produced a 43-mapping proposal covering 37 canonical groups. Applying that proposal offline changed 62 opinions (4.23%), reduced distinct feature names from 764 to 721, reduced singleton names from 585 to 540, and reduced distinct product–feature pairs from 1,105 to 1,076. The replay is balanced rather than traffic-weighted, uses the Electronics category only, and was used to propose and evaluate the aliases. These are grouping counts without human-validated equivalence labels or a held-out accuracy estimate. Name normalization cannot correct misattributed opinions, omissions, or ambiguous feature granularity.

The [production TSV](../src/main/resources/reviewlens/nlp/feature_aliases.tsv) retains 39 proposed mappings plus the three legacy aliases. The production review excluded `shock prevention → shock proofing` (mitigation versus proofing), `earcup → ear cups` (a comparison-model mention and possible part-versus-set distinction), `remote control → remote` (control capability versus handheld device), and `ssid network name → network name` (wireless identifier versus a less specific name). The counts above describe the original proposal. No historical feedback was backfilled.
