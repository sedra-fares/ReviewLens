# Overall product reporting

ReviewLens produces one logical report per `parent_asin` and keeps each version. Product reports combine feature opinions and general excerpts. The dashboard's feature-level Spark SQL, CMS, and HLL analytics remain separate.

## Run order

1. Finish NLP ingestion and stop all feedback writers. Keep them stopped throughout the Spark export and reporting run.
2. Export the existing Spark SQL analytics.
3. Start the reporting job with the same MongoDB settings and local `SPARKSQL_OUTPUT_PATH`.

```sh
export LLM_BASE_URL=http://localhost:11434
export LLM_MODEL=qwen3.5:4b-q4_K_M
export LLM_TIMEOUT_SECONDS=120
export SPARKSQL_OUTPUT_PATH=data/analytics/spark_sql_feedback_results

sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'runMain reviewlens.analytics.SparkSQLAnalytics'
sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'runMain reviewlens.llm.LlmReportJob --once'
```

Export `MONGODB_URI` first. The reporting database and feedback collection default to `reviewlens` and `feedback`. If configured explicitly, use the same `MONGODB_DATABASE` and `MONGODB_FEEDBACK_COLLECTION` for Spark and reporting. Reports and issues are stored in that database. Ollama must already be running with the installed model. Omit `--once` for periodic runs against the same verified export. Use `--once --include-small` to allow a product with one eligible feedback record. Each pass reports committed, already processed, insufficient, failed or deferred, and pending persistence counts. A one-time run exits unsuccessfully if work failed, is deferred, is awaiting persistence, or remains unvisited in the sweep.

| Variable | Default |
|---|---|
| `LLM_BASE_URL` | `http://localhost:11434`, loopback only |
| `LLM_MODEL` | `qwen3.5:4b-q4_K_M` |
| `LLM_TIMEOUT_SECONDS` | 120 |
| `LLM_REPORT_INTERVAL_SECONDS` | 60 seconds after each pass |
| `LLM_MIN_NEW_FEEDBACK` | 2 new records per product |
| `LLM_MAX_PRODUCT_SAMPLE` | 100 selected records per product snapshot, configurable from 1 to 100 |
| `LLM_MAX_EVIDENCE_RECORDS` | 10 records per request. Configurable from 1 to 10 |
| `LLM_CONTEXT_SIZE` | 4,096 tokens. Shared by Ollama and the conservative preflight, which reserves 256 for the template and 768 for completion. |
| `LLM_MAX_REQUEST_BYTES` | 5,000 serialized UTF-8 bytes |
| `SPARKSQL_OUTPUT_PATH` | `data/analytics/spark_sql_feedback_results` |

For larger cumulative product reports, set `LLM_CONTEXT_SIZE=8192` and `LLM_MAX_REQUEST_BYTES=8000` together. The preflight still counts each message byte as one token. If required history will not fit, the job defers the product with its history and pending feedback intact.

## Exact counts and sample selection

The job loads `feature_sentiment_by_product` and `general_sentiment_by_product` once. It sums the exact sentiment counts per product and uses the existing feature counts to rank discussion volume and negative feedback. It collects product feedback ID membership during the existing startup fingerprint scan and checks that every product total matches its membership size. There is no additional full collection read. Invalid or stale exports prevent startup.

For each product, the job considers the newly available IDs from the verified snapshot. Bounded MongoDB reads take deterministic newest-first candidates across positive and negative sentiment, general feedback, the two most discussed features, the two features with the most negative feedback, and neutral feedback. It sanitizes candidates, interleaves the ranked lanes, and removes duplicate IDs before selecting the complete sample. Lanes page when unusable text prevents reaching their target. It includes all usable records when there are fewer than the configured sample limit. The prompt labels feature opinions by their normalized feature name and general excerpts as general feedback. The model sees exact overall counts, general counts, and a short list of relevant feature counts separately from the sampled qualitative text. Application-owned IDs are absent from the prompt.

Native Ollama requests set thinking off, structured JSON, a five-minute keep-alive, and a configurable context (4,096 tokens by default). The generator checks the serialized byte limit and budgets the UTF-8 message bytes conservatively as Qwen byte-level tokens, with 256 tokens for the chat template and 768 reserved for completion. Those allowances are conservative estimates for this native message format. The 100–150-token report size is prompt guidance. The product job sends at most ten records per request. When the budget admits a shorter prefix, the remaining selected records carry forward into later requests. A response that reaches the completion ceiling is rejected. Required historical context is retained, and an oversized context defers the product.

## Incremental snapshots and dashboard contract

Each stored version uses `feature_normalized: null` for its overall product scope. Existing legacy report documents prevent startup pending a migration decision. The job does not migrate historical data.

- `statistics` holds full-product exact positive, negative, and neutral counts.
- `submitted_feedback_ids` contains only original IDs actually sent to Ollama for this version.
- `analyzed_feedback_ids` records membership of the verified full Spark snapshot. It is a dataset boundary, not a claim that each record was individually evaluated by the LLM.
- `new_issue_ids` contains the keys of issues inserted by that version. The four-field response still requires one or two nonblank recommendations.

The first batch uses the prior committed product context when updating an existing product. Subsequent batches use the cumulative summaries, latest recommendations, and historical and newly detected issue names and descriptions. New issues accumulate in memory. Full-product Spark counts remain fixed across all batches of the same snapshot. Blank positive summaries retain their preceding value. For a blank or standalone no-complaints negative summary, the fold retains an established negative summary or uses a known issue description if available. Each intermediate response must pass four-field validation. The fold omits exact normalized names already in the known issue list. The earlier issue remains intact.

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

## Production verification on 13 December 2026

The production workflow processed 1,000 stored reviews into 1,199 feedback records. After choosing an 8,192-token Ollama context and an 8,000-byte request budget, the completed run had 14 committed product reports and zero failed or deferred products, as recorded by the operator. The first and last report timestamps were 02:36:01 and 03:02:49 in Asia/Hebron. This 26-minute 48-second span includes the interruption between reporting attempts. Production request-level token totals and inference duration were unavailable for this review.

A read-only audit reverified the Spark export fingerprint in 4.524 seconds. All 14 committed reports were version 1. The exact counts matched both the export and MongoDB for every product, totaling 973 positive, 226 negative, and zero neutral feedback records. The analyzed ID lists covered the full 1,199-record snapshot. The 936 submitted IDs matched the deterministic samples in order and without duplicates. All 134 stored issues were linked exactly once to the report version that first detected them.

The deployment check for the budget change was a separate read-only replay. Its six pending product samples submitted 493 records in 50 requests, used 37,902 prompt and 8,910 completion tokens, and took 286.230 seconds of Ollama-reported inference. The largest request was 6,947 bytes. Ollama reported 3.38 GB of resident model and context memory at 8,192 tokens. These measurements cover the replay rather than the full production run.

Manual review of the 14 reports and all linked issues found semantic limitations. One wireless adapter report denied speed and quality complaints that were present in the sample. The iPod report duplicated the audiobook issue under two names. A headphone report listed praise for sound and ear pads as issues. A laptop sleeve report recommended removing a tag that a reviewer had attributed to a competing sleeve. The speaker report captured low volume and early failure while omitting the sampled missing-bass complaint. Treat these outputs as summaries of sampled feedback and review them before presenting individual issues as verified product defects.

## Verification

Run the mocked reporting regression, including cumulative multi-batch generation, with `Test / runMain reviewlens.llm.ReportGeneratorTest`. Against a stable demo database and its completed Spark export, `Test / runMain reviewlens.llm.SparkCsvStatisticsAtlasTest` checks exact counts and representative sampling using one startup fingerprint scan. Both commands use the same sbt setup shown below. `LlmReportJobAtlasTest` simulates two historical product snapshots in isolated collections. With the demo Spark export loaded, `OllamaReportEndToEndTest` reads the real source and writes only to UUID-named test report and issue collections, which it removes afterward.

```sh
sbt -Dreviewlens.nlp.artifact=spark-nlp-silicon 'Test / runMain reviewlens.llm.OllamaReportEndToEndTest'
```
