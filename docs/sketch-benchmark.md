# Exact versus approximate analytics benchmark

The standalone `SketchPerformanceBenchmark` compares the same aggregation primitives used by the production CMS and HLL++ jobs. It runs in sbt's test scope. Atlas mode reads the configured feedback collection through the existing Spark MongoDB reader. It does not call the production job entry points or their GridFS writer.

## Run locally

Use the [verified Spark/JVM setup](../tasks/nlp_implementation.md#runtime-setup). The benchmark does not load NLP models. For a synthetic regression with no MongoDB access, run from the repository root:

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.analytics.SketchPerformanceBenchmark --fixture target/sketch-benchmark/fixture 2 2'
```

For the Atlas measurement, export `MONGODB_URI` privately with an authorized read-only credential. Set `MONGODB_DATABASE` and `MONGODB_FEEDBACK_COLLECTION` if needed. Defaults are `reviewlens` and `feedback`. With feedback writers stopped to keep the source stable, run:

```sh
sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'Test / runMain reviewlens.analytics.SketchPerformanceBenchmark --atlas target/sketch-benchmark/atlas-run 4 8'
```

Use a new output directory for each run. The last two arguments are warm-up rounds and measured rounds, respectively. Each round runs both variants for each workload, with the order alternating between rounds. The fixture covers production normalization and filters, duplicate users, blank user IDs, a missing sentiment, and known output counts.

## Comparisons

| Workload | Grouping | Exact | Approximate |
|---|---|---|---|
| CMS feature frequency | Product, normalized feature, normalized sentiment | Count feedback IDs per group | One Count-Min Sketch over the production composite key. Epsilon 0.001, confidence 0.99, seed 42. |
| HLL++ feature customers | Product, normalized feature, normalized sentiment | Count distinct user IDs | Spark `approx_count_distinct` with relative standard deviation 0.05 |
| HLL++ general customers | Product, normalized sentiment | Count distinct user IDs | Spark `approx_count_distinct` with relative standard deviation 0.05 |

Both variants use the production filters for their workload. HLL++ excludes missing and blank user IDs. CMS counts feedback records even when a user ID is missing. For CMS, the approximate trial includes sketch construction, broadcast, discovery of distinct observed groups, and estimating every group. A sketch cannot enumerate its own keys. The benchmark discovers those keys without computing exact counts for the approximate trial. The production job also computes exact counts so it can publish error metrics.

## Measurement method

**Execution time.** Select only the feedback fields needed for the benchmark and materialize the normalized Atlas data into a local Spark checkpoint before timing. Both variants read the same cached, prefiltered input. Run both variants with four local Spark worker threads, four shuffle partitions, and adaptive execution disabled. Time with a monotonic clock through `collect()` so Spark finishes computing all output values. Exclude Atlas access, cache preparation, correctness checks, and CSV export. Timing includes Spark planning and scheduling, aggregation, and collecting results to the driver. The CMS approximate timing also includes materializing the serialized sketch and releasing its broadcast.

**Measured memory.** Sample used JVM heap every 5 ms and at the trial boundaries. Export baseline, peak sampled heap, and their difference. Local-mode heap contains driver and executor objects, cached input, collected results, and Spark overhead. It is sensitive to garbage collection, and samples can miss peaks. The measurement excludes off-heap and native memory and does not represent isolated algorithm allocations. Separately, record the largest Spark-reported peak execution memory among successful tasks in each trial, along with the sums of Spark's memory and disk spill counters. Task execution memory covers internal Spark execution structures. Its per-task maximum is neither a process-wide memory total nor the sum of peak task allocations.

**Sketch storage.** Report the measured length of the serialized CMS byte array and the calculated payload of its counters, `width × depth × 8` bytes. Report HLL++ register storage as a theoretical per-group payload using Spark 4.2.0's layout: precision 9, 512 six-bit registers, ten registers per eight-byte word, and 52 words per group. The resulting 416 bytes exclude aggregate rows, grouping keys, hash tables, partial buffers, and JVM object overhead. None of these payload figures is an exact algorithm memory measurement.

**Error and ratios.** Match exact and approximate outputs by identical group keys. Report exact matches, mean signed error, mean absolute error, mean relative error, and maximum absolute error. Relative error is the per-group absolute error divided by its exact count, with zero used when the exact count is zero. The exported relative error is a fraction. Report ratios as exact median divided by approximate median. Values above one mean the approximate method took less time or used less of the specified memory metric. A ratio with a zero denominator is left blank.

## Atlas measurement on 15 December 2026

The local Apple Silicon run used Spark 4.2.0 and Java 17.0.20. It materialized 28,227 normalized feedback rows and ran four warm-ups and eight measured rounds per variant. CMS and feature HLL++ each used 18,737 eligible rows. General HLL++ used 9,490.

| Workload | Exact matches / groups | Mean absolute error | Mean relative error | Max absolute error | Median time, exact / approx | Time ratio |
|---|---:|---:|---:|---:|---:|---:|
| CMS feature frequency | 695 / 9,032 | 2.309 | 195.09% | 10 | 46.53 / 80.10 ms | 0.58× |
| HLL++ feature customers | 8,934 / 9,032 | 0.015 | 0.089% | 5 | 48.02 / 51.01 ms | 0.94× |
| HLL++ general customers | 22 / 100 | 2.850 | 2.669% | 20 | 34.06 / 33.31 ms | 1.02× |

| Workload | Median sampled heap increase, exact / approx | Median of per-trial maximum task execution memory, exact / approx |
|---|---:|---:|
| CMS feature frequency | 86.0 / 146.0 MiB | 16.25 / 16.25 MiB |
| HLL++ feature customers | 101.0 / 74.0 MiB | 32.50 / 16.25 MiB |
| HLL++ general customers | 81.0 / 116.0 MiB | 16.50 / 16.25 MiB |

The serialized CMS was 112,076 bytes, including a calculated 112,000-byte counter payload. The theoretical HLL++ register payload was 416 bytes per group. Spark reported no spill in the measured trials.

CMS overestimated in this run. The workload averaged about two feedback records per group, so an error of a few counts translated into a high group-relative error. Its single compact sketch coexisted with the Spark work required to enumerate and collect groups. Feature HLL++ halved the measured maximum task execution memory at similar runtime. General HLL++ and its exact count also had similar runtimes. The JVM heap samples show that the lower feature HLL++ task metric did not translate into lower heap use for every workload.

## Local outputs and limitations

- `trials.csv` contains elapsed time, heap samples, task execution memory, spills, and trial order for every measured run.
- `summary.csv` contains input and group counts, error metrics, medians, exact-to-approximate ratios, and sketch storage figures.
- `run.txt` records the source mode, input size, JVM and Spark versions, workload parameters, and measurement settings.

The runs measure warm, single-machine batch aggregation on the current feedback, at its existing cardinalities. The results depend on the distribution of group sizes, the Spark physical plans, host activity, and JVM garbage collection. They do not include streaming, Atlas transfer, CSV production, dashboard performance, or LLM reporting. GPU and distributed Spark performance were outside this benchmark.
