# NLP streaming performance

The benchmark used an Apple Silicon machine with a local Kafka broker, Spark Structured Streaming, CPU FP32 T5, conditional Amazon DistilBERT and the local JSON sink. It reused the same 300-review archived Electronics cohort across test rates, with a 15-second warm-up at 2/sec and a separate measured window. End-to-end delay runs from Kafka record timestamp through committed JSON micro-batch. Outstanding work is Kafka-acknowledged events minus completed events at cutoff. Spark manages source offsets in its checkpoint.

| Pipeline | Offered/sec | Completed | Completed/sec | Outstanding at cutoff | End-to-end p50 / p95 |
|---|---:|---:|---:|---:|---:|
| Final | 3 | 895 / 900 | 2.98 | 5 | 2.03 / 4.22 s |
| Final | 5 | 1,427 / 1,500 | 4.76 | 73 | 15.12 / 20.11 s |
| Final | 7 | 1,461 / 2,100 | 4.87 | 639 | 53.17 / 85.42 s |
| Final | 10 | 1,481 / 3,000 | 4.94 | 1,519 | 72.50 / 145.54 s |
| Previous | 10 | 1,321 / 3,000 | 4.40 | 1,679 | 82.33 / 159.04 s |
| Final confirmation | 3 | 1,795 / 1,800 | 2.99 | 5 | 2.18 / 4.73 s |

The first five trials each measured 300 seconds. The confirmation measured 600 seconds, had four events outstanding at midpoint and zero failed batches. Stability requires backlog at cutoff and second-half backlog growth each within two seconds of arrivals without a failed batch. At 5/sec, backlog plateaued above that margin. **Use 3 reviews/sec for this local setup.** The separate MongoDB integration needs its own measurement.

At matched 10/sec load, the final path completed 12.1% more reviews than the previous run. The previous path included language detection and unconditional Amazon inference for accepted English reviews. In a separate matched warm run, conditional Amazon cut median fallback stage time from 13.68 to 6.33 seconds on the same 300-review cohort, scoring the required 118 reviews. Amazon labels were identical on those shared inputs. The T5 stage reached about 5.79 reviews/sec while active in the final 10/sec run, which completed 4.94 reviews/sec through the sink. The 10/sec run used about 3.06 GiB peak sampled RSS. The 3/sec confirmation used 2.88 GiB peak sampled RSS, 531 MiB heap, and 1.14 / 2.58 seconds p50/p95 batch duration. Process RSS includes native and JVM allocations. No MongoDB writes or LLM calls were part of the measured path.

## Reproduce in an isolated test environment

Restore the 300-review cohort at `artifacts/nlp_evaluation/final_absa_comparison/evaluation_reviews.csv` and the [pinned production models](nlp_setup.md). Use a running test Kafka broker. The runner creates fresh topics and temporary Spark checkpoints. To keep inputs outside the checkout, set `REVIEWLENS_BENCHMARK_COHORT` to the cohort CSV and `REVIEWLENS_BENCHMARK_OUTPUT` to a private scratch directory.

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'NlpOffline / runMain reviewlens.nlp.integration.FeedbackKafkaBenchmark 300 3,5,7,10 600'
```

The arguments are measured seconds per rate, comma-separated offered rates, and confirmation seconds. The runner writes the summary and per-trial timings under `artifacts/nlp_evaluation/final_nlp_integration/`. Use a scratch checkout so fresh measurements stay separate from saved results. Preserve the hardware, Java/Spark runtime, model revisions, threads and input order when comparing runs.

## Restore the historical comparison

The verified private historical-experiments archive contains `RESTORE.md`, a SHA-256 manifest, the previous benchmark and language detector, comparison runners, archived build settings and saved CSV/HTML evidence. Verify the manifest, then follow the restoration instructions in a scratch copy with the archived GlotLID checkpoint and the production model assets. The current runner reproduces the final workload without that language model. The table above preserves the measured historical baseline.
