# Audited NLP evaluation

## Frozen checkpoint and results

The canonical local checkpoint is `artifacts/nlp_evaluation/checkpoint_rl900/`. It contains 900 completed artifact-backed Electronics review references drawn from the original 1,000-review sample. The last 100 entries were incomplete at this cutoff. The later `ReviewLens_1000_Completed_Annotations.xlsx` is a separate completed annotation workbook. The frozen reference remains `checkpoint-RL900.xlsx`. Both sets contain AI-generated references pending independent human verification.

| Audited primary metric | Numerator / denominator | Result |
|---|---:|---:|
| T5 feature extraction correctness | 585 / 682 | 85.78% |
| T5 opinion extraction correctness | 641 / 672 | 95.39% |
| T5 conditional feature-level sentiment accuracy | 518 / 536 | 96.64% |
| DistilBERT general sentiment agreement | 288 / 298 | 96.64% |

The [aggregate CSV](nlp_evaluation_summary.csv) contains only the four metric names, counts, and percentages.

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
tr -d '\r' < "$REVIEWLENS_EVAL_DIR/scorecard_audited.csv" | cmp - docs/nlp_evaluation_summary.csv
```

The scorer uses Python's standard library and saved decisions. It validates coverage, statuses, labels, links, and the workbook hash. It writes the audited CSV, JSON, semantic judgment JSONL, findings, and HTML. Keep the frozen manifest for byte comparison of the JSON, which includes its original provenance string.

## Regenerate evidence deliberately

Use a separate scratch directory. The preparation script uses `openpyxl` (verified with 3.1.5) to read the frozen `checkpoint-RL900.xlsx`. The completed 1,000-review workbook belongs to a different checkpoint.

```sh
export REVIEWLENS_EVAL_DIR=/path/to/private/regeneration/checkpoint_rl900
python3 -m tools.evaluation.reviewlens_checkpoint_900_prepare \
  --workbook "$FROZEN_EVAL_DIR/checkpoint-RL900.xlsx"

sbt -batch -Dreviewlens.nlp.artifact=spark-nlp-silicon \
  'NlpOffline / runMain reviewlens.nlp.integration.Checkpoint900Evaluation'

python3 -m tools.evaluation.reviewlens_checkpoint_900_semantic
```

The Scala runner uses the [pinned model paths and settings](nlp_setup.md). It resumes saved T5 predictions and regenerates its Amazon fallback file. The Python semantic tool prepares candidate/reference batches and the fallback join from saved predictions. Semantic judgments and audit overrides are separate inputs. Use the archived judgments only when their prediction identities and saved inputs still match. Score regenerated evidence separately from the frozen results.

The default evidence directory is `artifacts/nlp_evaluation/checkpoint_rl900/`. Use the ignored artifacts tree or a location outside the checkout for raw reviews, annotations, predictions, judgments, and generated reports. The repository contains the finalized code and aggregate CSV. Python evaluation tools live under `tools/evaluation` and the JVM runners use `NlpOffline / runMain`. Compilation and ordinary regression runs do not start the full evaluation or the [Kafka benchmark](nlp_performance.md).
