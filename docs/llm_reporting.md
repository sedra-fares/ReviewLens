# Overall product reporting

ReviewLens produces one logical report per `parent_asin` and keeps each version. Product reports combine feature opinions and general excerpts. The dashboard's feature-level Spark SQL, CMS, and HLL analytics remain separate.

## Run order

1. Finish NLP ingestion and stop all feedback writers. Keep them stopped throughout the Spark export and reporting run.
2. Export the existing Spark SQL analytics and wait for `Spark SQL GridFS snapshot published`.
3. Set `SPARKSQL_EXPECTED_SNAPSHOT_ID` to the UUID from the successful Spark SQL run and verify that exact publication. Start reporting only after verification succeeds.

```sh
export LLM_BASE_URL=http://localhost:11434
export LLM_MODEL=qwen3.5:4b-q4_K_M
export LLM_TIMEOUT_SECONDS=120
export SPARKSQL_OUTPUT_PATH=data/analytics/spark_sql_feedback_results

sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'runMain reviewlens.analytics.SparkSQLAnalytics'
# Copy the UUID from the successful Spark SQL publication line.
export SPARKSQL_EXPECTED_SNAPSHOT_ID=YOUR_SNAPSHOT_UUID
export LLM_MIN_NEW_FEEDBACK=100
sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'runMain reviewlens.llm.VerifySparkSqlSnapshot' &&
  sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'runMain reviewlens.llm.LlmReportJob --once'
```

Export `MONGODB_URI` first. The reporting database and feedback collection default to `reviewlens` and `feedback`. If configured explicitly, use the same `MONGODB_DATABASE` and `MONGODB_FEEDBACK_COLLECTION` for Spark and reporting. Reports and issues are stored in that database. Ollama must already be running with the installed model. Omit `--once` for periodic runs against the same verified export. Use `--once --include-small` to allow a product with one eligible feedback record. Each pass reports committed, already processed, insufficient, failed or deferred, and pending persistence counts. A one-time run exits unsuccessfully if work failed, is deferred, is awaiting persistence, or remains unvisited in the sweep.

| Variable | Default |
|---|---|
| `LLM_BASE_URL` | `http://localhost:11434`, loopback only |
| `LLM_MODEL` | `qwen3.5:4b-q4_K_M` |
| `LLM_TIMEOUT_SECONDS` | 120 |
| `LLM_REPORT_INTERVAL_SECONDS` | 60 seconds after each pass |
| `LLM_MIN_NEW_FEEDBACK` | 100 new records per product, for both initial and incremental reports |
| `LLM_MAX_PRODUCT_SAMPLE` | 100 selected records per product snapshot, configurable from 1 to 100 |
| `LLM_MAX_EVIDENCE_RECORDS` | 10 records per request. Configurable from 1 to 10 |
| `LLM_CONTEXT_SIZE` | 4,096 tokens. Shared by Ollama and the conservative preflight, which reserves 256 for the template and 768 for completion. |
| `LLM_MAX_REQUEST_BYTES` | 5,000 serialized UTF-8 bytes |
| `SPARKSQL_OUTPUT_PATH` | Spark SQL export path only, defaults to `data/analytics/spark_sql_feedback_results` |

For larger cumulative product reports, set `LLM_CONTEXT_SIZE=8192` and `LLM_MAX_REQUEST_BYTES=8000` together. The preflight still counts each message byte as one token. If required history will not fit, the job defers the product with its history and pending feedback intact.

## Exact counts and sample selection

Spark SQL publishes reporting snapshots in the `spark_sql_snapshots` GridFS bucket in the configured reporting database. All five CSV output groups carry one snapshot ID. Spark uploads the fingerprint manifest last, after rechecking feedback. The manifest records each part's object ID, group, length, and SHA-256 checksum. A failed upload can leave parts without a manifest. Prior complete snapshots remain available, and the existing dashboard publication stays in the default GridFS bucket.

The job loads the latest manifest and validates all referenced parts. It parses `feature_sentiment_by_product` and `general_sentiment_by_product` once, sums exact sentiment counts per product, and uses the feature counts to rank discussion volume and negative feedback. It collects product feedback ID membership in one startup fingerprint scan and checks that each product total matches its membership size. A missing, incomplete, invalid, or stale snapshot prevents startup. The reporting job reads exclusively from GridFS for analytics statistics.

For each product, the job considers the newly available IDs from the verified snapshot. Bounded MongoDB reads take deterministic newest-first candidates across positive and negative sentiment, general feedback, the two most discussed features, the two features with the most negative feedback, and neutral feedback. It sanitizes candidates, interleaves the ranked lanes, and removes duplicate IDs before selecting the complete sample. Lanes page when unusable text prevents reaching their target. It includes all usable records when there are fewer than the configured sample limit. The prompt labels feature opinions by their normalized feature name and general excerpts as general feedback. The model sees exact overall counts, general counts, and a short list of relevant feature counts separately from the sampled qualitative text. Application-owned IDs are absent from the prompt.

Native Ollama requests set thinking off, structured JSON, a five-minute keep-alive, and a configurable context (4,096 tokens by default). The generator checks the serialized byte limit and budgets the UTF-8 message bytes conservatively as Qwen byte-level tokens, with 256 tokens for the chat template and 768 reserved for completion. Those allowances are conservative estimates for this native message format. The 100–150-token report size is prompt guidance. The product job sends at most ten records per request. When the budget admits a shorter prefix, the remaining selected records carry forward into later requests. A response that reaches the completion ceiling is rejected. Required historical context is retained, and an oversized context defers the product.

## Incremental snapshots and dashboard contract

Each stored version uses `feature_normalized: null` for its overall product scope. Existing legacy report documents prevent startup pending a migration decision. The job does not migrate historical data.

- `statistics` holds full-product exact positive, negative, and neutral counts.
- `submitted_feedback_ids` contains only original IDs actually sent to Ollama for this version.
- `analyzed_feedback_ids` records membership of the verified full Spark snapshot. It is a dataset boundary, not a claim that each record was individually evaluated by the LLM.
- `new_issue_ids` contains the keys of issues inserted by that version. The four-field response still requires one or two nonblank recommendations.

The first batch uses the prior committed product context when updating an existing product. Subsequent batches use the cumulative summaries, latest recommendations, and historical and newly detected issue names and descriptions. New issues accumulate in memory. Full-product Spark counts remain fixed across all batches of the same snapshot. Blank positive summaries retain their preceding value. For a blank or standalone no-complaints negative summary, the fold retains an established negative summary or uses a known issue description if available. Each intermediate response must pass four-field validation. The validator checks every issue before retaining the first issue for each normalized name and omitting names already in the known issue list. The earlier issue remains intact.

A product publishes one report version only after all selected batches succeed. A model, validation, or context-budget failure leaves the snapshot unpublished and its IDs uncommitted. A later run retries the whole sample. An uncertain database commit retries the completed result idempotently. If cumulative historical context and even one feedback record cannot fit, the job defers the product without discarding known issues. Model paraphrases can still omit a historical finding or repeat an issue under a different name.

Both ID lists are committed with the report and newly detected issues in one idempotent MongoDB transaction. After commit, unsampled IDs in that snapshot do not trigger further reports. A new export with added IDs can produce an incremental version from a sample of only those additions. Prior summaries, recommendations, and known issue names and descriptions are retained in the request. Existing issues are not updated. This historical workflow expects append-only membership across snapshots. Removed IDs defer that product for review. Edits to existing IDs alone do not trigger a new report. Membership storage is bounded at 100,000 IDs per product and 64 UTF-8 bytes per ID.

To display the overall report, read the latest marked product version and resolve its `new_issue_ids` against `issues._id` for the same product and null feature scope. Keep all historical product issues available for future reporting.

```javascript
const scope = {parent_asin: "DEMO-A", feature_normalized: null};
const latest = db.feature_reports.find({...scope, analyzed_feedback_ids: {$exists: true}})
  .sort({version: -1}).limit(1).toArray()[0];
const ids = latest?.new_issue_ids ?? [];
const newlyDetected = ids.length ? db.issues.find({...scope, _id: {$in: ids}}).toArray() : [];
```

Startup verification cannot detect later concurrent MongoDB changes. Stop reporting and rebuild the Spark export before restarting when data changes. Structural validation handles types and known-name duplicates. Semantic duplicate detection and factual grounding still depend on the model.

## Initial 1,000-review production verification on 13 December 2026

The production workflow processed 1,000 stored reviews into 1,199 feedback records. After choosing an 8,192-token Ollama context and an 8,000-byte request budget, the completed run had 14 committed product reports and zero failed or deferred products, as recorded by the operator. The first and last report timestamps were 02:36:01 and 03:02:49 in Asia/Hebron. This 26-minute 48-second span includes the interruption between reporting attempts. Production request-level token totals and inference duration were unavailable for this review.

A read-only audit reverified the Spark export fingerprint in 4.524 seconds. All 14 committed reports were version 1. The exact counts matched both the export and MongoDB for every product, totaling 973 positive, 226 negative, and zero neutral feedback records. The analyzed ID lists covered the full 1,199-record snapshot. The 936 submitted IDs matched the deterministic samples in order and without duplicates. All 134 stored issues were linked exactly once to the report version that first detected them.

The deployment check for the budget change was a separate read-only replay. Its six pending product samples submitted 493 records in 50 requests, used 37,902 prompt and 8,910 completion tokens, and took 286.230 seconds of Ollama-reported inference. The largest request was 6,947 bytes. Ollama reported 3.38 GB of resident model and context memory at 8,192 tokens. These measurements cover the replay rather than the full production run.

Manual review of the 14 reports and all linked issues found semantic limitations. One wireless adapter report denied speed and quality complaints that were present in the sample. The iPod report duplicated the audiobook issue under two names. A headphone report listed praise for sound and ear pads as issues. A laptop sleeve report recommended removing a tag that a reviewer had attributed to a competing sleeve. The speaker report captured low volume and early failure while omitting the sampled missing-bass complaint. Treat these outputs as summaries of sampled feedback and review them before presenting individual issues as verified product defects.

## Full historical production run on 13 December 2026

The historical run resumed after the first 1,000 reviews. The producer acknowledged all **23,336 remaining reviews** in **7,937.74 seconds** (2 h 12 min 18 s, 2.94 reviews/sec). Spark committed Kafka end offset **24,366** in batch **4,001** and verified all **24,336 review IDs** in MongoDB before analytics. The Spark SQL export completed in **59 seconds**. The resulting snapshot contains **28,162 feedback records** across 50 products, with 18,696 feature opinions and 9,466 general records. Exact sentiment totals are 21,928 positive, 6,234 negative, and zero neutral.

The first reporting pass at an 8,192-token context and an 8,000-byte request limit ran for **2,995 seconds** (49 min 55 s). It committed 49 of 50 products. Product `B0B6DPD19Z` failed on batch 3 after two accepted ten-record batches. A diagnostic retry identified duplicate normalized issue names within that response. The product validator now validates every issue, keeps the first entry for each normalized name, and continues filtering known names. It logs the product, batch number, and validator reason when validation fails.

The recovery pass skipped the 49 completed products and committed one version-1 report for `B0B6DPD19Z` after all ten batches passed. It took **103 seconds** overall, including **41.115 seconds** reported by Ollama for the ten requests. The report records all 553 snapshot IDs, the 100 submitted sample IDs, and five newly detected issues. The 63 prior report versions and 933 prior issues were unchanged.

The final inventory contains **50 current reports, 64 report versions, and 938 linked issues**. Fourteen products have two versions. The current reports contain 5,000 submitted IDs. Across all versions, 5,936 submitted IDs were verified against their respective snapshot additions, with no repeats across versions of the same product. The final audit matched product and sentiment counts to both Spark CSV and Atlas, verified analyzed membership and version continuity, and found no missing links, orphan issues, or repeated normalized names within a report.

A final `--once` pass with writers stopped finished in **50.564 seconds** of wall time. It skipped all 50 previously analyzed products, committed zero reports, and recorded zero failed or deferred products. The local Ollama server logged zero generation requests during the pass. A full document comparison confirmed all 64 report versions and 938 issues were identical before and after it.

The audit establishes structural correctness and reproduces all 50 current ordered samples. Evaluating semantic accuracy requires human review of the generated findings against the feedback. Model summaries may omit supported findings, state unsupported conclusions, or describe the same problem under different names. The earlier 1,000-review audit documents examples.

The local historical orchestrator at `scripts/run-historical.sh` is specific to the verified 1,000-review starting boundary. It preserves the existing Spark checkpoint and requires a complete drain before Spark SQL runs. Use the standalone reporting command above for reporting-only checks or recovery on a completed historical snapshot.

See the [backup integration validation](live_demo.md#backup-integration-validation) for the later run with manual recovery and an eligibility-only reporting pass.

## Runner snapshot verification

Both runners verify the latest `spark_sql_snapshots` publication against the UUID logged by their successful Spark SQL job. They use the reporting job’s Scala validator to check the snapshot and match it to MongoDB feedback. Reporting startup checks the same UUID again. Keep the feedback writers stopped through verification and reporting. The demo also verifies each dashboard publication and supports `--skip-llm`.

## Verification

Run the offline GridFS snapshot regression with `Test / runMain reviewlens.llm.SparkGridFSStatisticsTest` and the mocked multi-batch generation regression with `Test / runMain reviewlens.llm.ReportGeneratorTest`. Against a stable demo database with an already published GridFS snapshot, `Test / runMain reviewlens.llm.SparkCsvStatisticsAtlasTest` checks GridFS counts and representative sampling using one startup fingerprint scan. `LlmReportJobAtlasTest` simulates two historical product snapshots in isolated collections. With a demo GridFS snapshot published, `OllamaReportEndToEndTest` calls Ollama and writes to UUID-named test report and issue collections, which it removes afterward.

```sh
sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'Test / runMain reviewlens.llm.OllamaReportEndToEndTest'
```
