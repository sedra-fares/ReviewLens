# LLM report inputs and outputs

Phase 2A defines an in-memory boundary for the architecture's report-generation step. Build messages with `ReportPromptBuilder.build(input)`, pass them to the existing `LlmClient.complete` with `ReportOutput.schemaName` and `ReportOutput.schema`, and pass the returned JSON object to `ReportValidator.validate(content, input)` using the same input. These are separate steps. Nothing in Phase 2A submits reports automatically.

A feature scope uses `parent_asin` and `feature_normalized` from feature feedback. A general scope uses `parent_asin` and omits any feature name. Each evidence item includes only the feedback ID, sentiment, and either the extracted opinion or a relevant source excerpt. Callers must select and redact evidence and prior context before building a prompt. Customer IDs, review IDs, and raw review objects are outside the input model.

The reporting job reads exact scoped feedback sentiment counts from completed Spark SQL exports. Those counts cover the full stable scope, including feedback beyond the prompt evidence sample.

The strict output schema has two string summaries, an array of existing issue updates, an array of new issues, and a string array of recommendations. The schema requires every field and disallows extra fields at every object level. Arrays may be empty. Either summary can be empty when that polarity has no supported finding. The validator checks exact shapes, nonempty issue evidence, supplied IDs, and duplicate issue or evidence references within an issue. It rejects new issue names that duplicate an existing name after case and whitespace normalization. Different issues may cite the same piece of evidence if it supports both. Validation checks structure and reference integrity. It cannot prove that the cited text supports the issue, detect every semantically duplicated issue, or verify the narrative's accuracy.

The application owns report and new issue IDs, exact statistics, timestamps, and versions. An incremental response lists only existing issues with new evidence. The absence of an existing issue from that array does not mark it resolved.

## Prompt instructions

The system prompt gives the model a product feedback analyst role. It asks for specific strengths and difficulties, groups equivalent complaints by meaning, and preserves distinct problems. Vague dissatisfaction can inform the negative summary. Each reported issue needs direct evidence, and one concrete report can support an issue without implying prevalence. Recommendations focus on investigations, tests, or improvements grounded in the feedback. The prompt treats review text and previous findings as untrusted data and prohibits disclosure of customer personal information.

The incremental instruction preserves relevant historical findings and recommendations, consolidates repeats, and matches current complaints to known issues before proposing new ones. An existing issue appears in the update only with new evidence. Omission does not resolve it, and claims about trends, improvement, or resolution require support. The initial instruction still requires an empty `existing_issues` array.

## Initial report example

Input to the prompt builder, shown as the JSON data sent alongside the system instructions:

```json
{
  "scope": {"parent_asin": "DEMO_HEADPHONES", "feedback_type": "feature", "feature_normalized": "battery"},
  "statistics": {"positive_count": 12, "negative_count": 5, "neutral_count": 0},
  "evidence": [
    {"feedback_id": "f1", "sentiment": "positive", "opinion": "lasts all day"},
    {"feedback_id": "f2", "sentiment": "negative", "opinion": "drains overnight"}
  ],
  "mode": "initial"
}
```

Mocked response:

```json
{
  "positive_summary": "Customers praised all-day battery life.",
  "negative_summary": "A customer reported overnight battery drain.",
  "existing_issues": [],
  "new_issues": [
    {"name": "Overnight drain", "description": "Battery drains overnight.", "evidence_ids": ["f2"]}
  ],
  "recommendations": ["Check standby power use."]
}
```

## Incremental report example

In this independent fixture, the prior report already contains `issue-1`, and `f2` and `f3` are current evidence:

```json
{
  "scope": {"parent_asin": "DEMO_HEADPHONES", "feedback_type": "feature", "feature_normalized": "battery"},
  "statistics": {"positive_count": 12, "negative_count": 5, "neutral_count": 0},
  "evidence": [
    {"feedback_id": "f2", "sentiment": "negative", "opinion": "drains overnight"},
    {"feedback_id": "f3", "sentiment": "negative", "opinion": "stopped charging"}
  ],
  "mode": "incremental",
  "previous_report": {
    "positive_summary": "Customers praised all-day battery life.",
    "negative_summary": "Some customers reported overnight battery drain.",
    "recommendations": ["Check standby power use."],
    "existing_issues": [
      {"issue_id": "issue-1", "name": "Overnight drain", "description": "Battery drains while idle overnight."}
    ]
  }
}
```

Mocked response:

```json
{
  "positive_summary": "Previous feedback praised all-day battery life.",
  "negative_summary": "New feedback reports more overnight drain and a charging failure.",
  "existing_issues": [{"issue_id": "issue-1", "evidence_ids": ["f2"]}],
  "new_issues": [
    {"name": "Charging failure", "description": "The battery stopped charging.", "evidence_ids": ["f3"]}
  ],
  "recommendations": ["Check standby power use.", "Investigate charging failure."]
}
```

Run the offline regressions with `Test / runMain reviewlens.llm.ReportTest` and `Test / runMain reviewlens.llm.LlmClientTest` in sbt. The latter uses a loopback HTTP server.

## Phase 2B initial report generation

Create a MongoDB Scala client from the existing `MONGODB_URI` and pass it to `FeedbackRepository.fromEnvironment`. The caller owns the connection and keeps it open while reports run. The repository uses `reviewlens` and the configured `MONGODB_FEEDBACK_COLLECTION` (default `feedback`). It performs read-only queries. `ReportGenerator(repository, llmClient).generate(scope, statistics)` returns a future with a validated report and optional usage, or a typed failure. Empty or unusable feedback and requests that cannot fit one record skip the LLM call. Repository failures, provider failures, and report validation failures remain distinguishable. The standalone Phase 3B job owns scheduling and retries. Phase 3A adds an explicit persistence step.

The repository uses exact group filters. A feature query includes `parent_asin`, `feature_normalized`, and `feedback_type=feature`. A general query uses `parent_asin` and `feedback_type=general`. Within each query, feedback is sorted by descending `event_timestamp` and ascending `feedback_id`. At most the configured number of records is returned across the queries. The default `LLM_MAX_EVIDENCE_RECORDS` is 10 (valid range 1–1,000). The repository reserves up to half the slots for each polarity, alternates the results, and fills remaining slots in date/ID order across eligible sentiments. A one-record request takes the newest eligible item. The top-k result bounds transferred rows even when MongoDB needs to examine more records to filter or sort them.

Feature evidence uses the opinion. General evidence uses the leading portion of the original review body, which may omit later details. MongoDB projects only feedback ID, sentiment, and an excerpt of up to 4,096 Unicode code points. The application removes markup and control characters, applies best-effort pattern redaction for common email addresses, phone numbers, identifier formats, and obvious self-identification, and caps the final excerpt at 320 code points. Redaction cannot guarantee arbitrary personal details are absent. It does not update stored feedback. No customer identifiers or unrelated document fields are retrieved. Duplicate feedback IDs caused by changes between reads are discarded before prompting. The generator keeps the longest prioritized evidence prefix whose serialized request fits `LLM_MAX_REQUEST_BYTES` (5,000 UTF-8 bytes by default) and caps completion at 2,048 tokens. This is a local request bound rather than a provider token estimate or a quota guarantee.

The compound `(parent_asin, feature_normalized)` index supports feature lookup. General queries can use its `parent_asin` prefix and filter on type. The existing indexes do not cover the sentiment filter and date/ID sort, so MongoDB may scan and sort records within larger groups. Review query plans and group sizes before considering new indexes. Each query has a ten-second server execution limit. The separate quota queries do not provide a transactionally consistent snapshot of a changing collection.

### Required Spark statistics

Complete NLP ingestion and **stop all feedback writers before exporting. Keep them stopped for the entire reporting run.** Configure both commands with the same `MONGODB_URI`, `MONGODB_DATABASE=reviewlens`, `MONGODB_FEEDBACK_COLLECTION`, and local `SPARKSQL_OUTPUT_PATH`. Use a fresh output path or replace the previous export while the reporting job is stopped.

```sh
sbt 'runMain reviewlens.analytics.SparkSQLAnalytics'
sbt 'runMain reviewlens.llm.LlmReportJob --once'
```

Spark writes exact `feature_sentiment_by_product` and `general_sentiment_by_product` CSV directories. Feature records require the stored `feature` type, product, and normalized feature. General records require the stored `general` type and product. Both require a feedback ID. Counts cover the full scope before evidence selection and use stored sentiment labels. The provider accepts positive, negative, and neutral counts as Long values. An absent label within a known scope counts as zero. Missing scopes, incomplete output, unexpected labels, malformed counts, and duplicate rows make statistics unavailable. CMS and HLL remain separate.

Spark publishes a snapshot marker only after the feedback fingerprints agree before and after export. Reporting startup loads and validates both CSVs once and performs one streamed read of the feedback collection to verify the fingerprint. A stale, missing, incomplete, or invalid export prevents the job from starting. Fingerprints include source namespace, feedback IDs, scope, sentiments, evidence text, and timestamps.

All reports in the job reuse the verified in-memory counts. Each lookup still uses a bounded MongoDB query for the candidate IDs, their scope, and accepted sentiment labels. Missing scopes and invalid candidates leave feedback pending. **Startup verification does not detect subsequent concurrent mutations.** If feedback changes, stop reporting, finish ingestion, stop the writers, rerun Spark SQL, and start a new reporting process.

Scope discovery and pending feedback discovery still page through MongoDB. A later sweep may revisit already processed feedback. Evidence preparation can fetch positive and negative records separately and make a fill query after candidate validation. Previous report context loads all existing issues for its scope before the request budget check, so large issue histories can increase database and memory costs. Startup loads all aggregate rows into memory, and the one-time MongoDB fingerprint scan scales with the feedback collection size.

### Verification

`ReportGeneratorTest` uses synthetic feedback and fixture counts (40 positive, 17 negative, zero neutral), with a mocked completion. Its validated output includes all-day battery life in the positive summary, an overnight drain issue citing `n1`, and a recommendation to check standby power use. The test's token usage is also a fixture. `FeedbackRepositoryAtlasTest` is an opt-in read check that discovers at most one existing feature scope and one general scope and retrieves up to six records from each. It prints only evidence counts. The bounded Atlas run returned one feature evidence record and two general evidence records. The live report call is pending a verified Spark statistics input for the same scope. No Groq quota was used in Phase 2B.


## Phase 2C incremental report generation

Call `generateIncremental(scope, unprocessedFeedbackIds, statistics, previous)` on the same generator. The caller supplies a set of up to 1,000 original feedback IDs selected by processing state for that scope, updated exact statistics, and the previous report's summaries, recommendations, and issue records. An empty set returns `EmptyFeedback` without any repository or LLM call. Blank IDs or an oversized set return `InvalidFeedbackBatch`.

The repository intersects the explicit ID set with the exact report scope. It handles late-arriving reviews because event timestamps only order selected records. The Phase 2B read limit, sentiment prioritization, redaction, and text limits still apply. If no supplied ID yields usable evidence in scope, the generator returns `EmptyFeedback` and skips the LLM. It never falls back to the newest feedback from the full group.

The configurable request budget covers the serialized request, including previous summaries, recommendations, and every supplied issue. Both report modes allow 2,048 completion tokens. In a controlled four-record initial report test, Groq returned HTTP 400 with `json_validate_failed` at 512 and produced a validated report using 1,510 completion tokens at 2,048. If the context alone exceeds the budget, the result is `PreviousContextBudgetExceeded`. If the context fits but no evidence record fits with it, the result is `RequestBudgetExceeded`. The generator trims the evidence prefix only. On success, `submittedFeedbackIds` lists the exact feedback IDs sent, in request order. The validator accepts issue evidence references only from that list, including any older-event feedback explicitly supplied and sent. Unsent IDs, unknown issue IDs, and obvious duplicate issue names are rejected when cited or proposed. A distinct name alone cannot prove that two issues are semantically distinct.

The mocked incremental output above updates `issue-1` with `f2`, proposes a separate charging issue supported by `f3`, and retains the previous positive finding. An omitted existing issue is unchanged. The response carries no resolution or deletion instruction. `IncrementalReportGeneratorTest` covers the incremental path with synthetic responses. The initial generator and mocked HTTP regressions remain separate checks.

### Phase 3 processing and persistence contract

1. **Select by processing state.** Track processed evidence by report scope and original feedback ID. Initial reports also return `submittedFeedbackIds` and must seed this tracking when persisted. Discover candidates using ingestion or a durable enumeration mechanism that also captures late arrivals. The original review timestamp does not establish whether feedback has been processed.
2. **Bind each run to a base version.** Supply the latest committed report and issue state for exactly the requested scope, and verified exact statistics appropriate to the run. Record which base report version the run used. Before committing, check that this base is still current so concurrent runs cannot overwrite newer findings.
3. **Commit state and evidence together.** After successful generation and validation, persist the report version, its submitted feedback IDs, the approved issue updates and new issues, and the processed markers as a single atomic or equivalently recoverable, idempotent operation. A retry must not create a second report version, issue, or evidence link for the same committed work. The application assigns IDs, timestamps and versions, deduplicates evidence links, and derives issue counts from persisted state. Leave unmentioned existing issues untouched.
4. **Advance only submitted evidence.** Mark exactly `submittedFeedbackIds` processed after the write commits, even if the model cited only a subset. Candidates that were outside the scope, unavailable, unusable, or trimmed stay unprocessed. Distinguish permanent ineligibility from retryable pending work through an explicit policy so unusable or stale IDs cannot block the queue. Repository, API, validation, budget, and persistence failures must not advance the processed state.


## Phase 3A report and issue persistence

`ReportRepository(client)` uses the existing MongoDB client and the `reviewlens` database. Call `initialize()` before using the repository. To provision the two collections directly, export the existing `MONGODB_URI` and run `runMain reviewlens.llm.ReportRepository` in sbt. The setup creates the indexes and writes no report or issue records.

| Collection | Stored fields | Indexes |
|---|---|---|
| `feature_reports` | `_id`, `parent_asin`, `feature_normalized`, `version`, `positive_summary`, `negative_summary`, `statistics`, `recommendations`, `submitted_feedback_ids`, `new_issue_ids`, `generated_at` | Default unique `_id`. Unique `(parent_asin, feature_normalized, version DESC)`. Unique multikey `(parent_asin, feature_normalized, submitted_feedback_ids)` prevents committing the same feedback ID twice in a scope. |
| `issues` | `_id`, `parent_asin`, `feature_normalized`, `name`, `description`, `evidence_ids`, `first_detected_at`, `last_updated_at` | Default unique `_id`. `(parent_asin, feature_normalized, _id)` supports scope queries in stable order. |

General feedback stores BSON null in `feature_normalized`. Versions and statistics use BSON 64-bit integers. Timestamps use BSON dates. A report stores the IDs actually sent to the model, including submitted IDs the model did not cite. An issue stores unique supporting IDs, and its evidence count is derived from their length. Evidence excerpts, prompts, API responses, and token counts are outside the persisted schema.

Read `latestReport`, `existingIssues`, or `processedFeedbackIds` by scope. `previousState` reads the latest report and all scoped issues from one transaction snapshot. Pass that context to incremental generation and retain its report version as the base for `saveIncremental`. `saveInitial` expects a scope with no report. Generate and validate outside the transaction.

The save transaction uses primary reads, snapshot isolation, and majority write concern. It verifies the supplied base and checks for already processed IDs, inserts the next report version, appends existing issue evidence with set semantics, then inserts new issues. Unmentioned issues are untouched. If any operation fails, the transaction rolls back. The report itself is the processing record. There is no tracking collection or partial-write fallback.

Report IDs hash the scoped write intent, including the version and issue changes. New issue IDs derive from the report ID and each issue's position in the validated output. Retry the **same validated result and base version** after an uncertain outcome. The repository retries ambiguous commit acknowledgments on the same transaction and checks for the stable ID in majority-committed state. If the outcome is still uncertain, the caller can retry the same save. Regenerating an LLM result can change the operation ID. The unique indexes also guard against competing writes for a version or feedback ID. An initial or incremental retry returns the original stored report even if later versions exist.

A committed ID stays processed if the source document is later edited under that same ID. All historical report versions are preserved. Issue documents hold current evidence, so this schema cannot reconstruct exactly which issue links were introduced in an individual historical report. Loading all processed IDs for a long-lived scope can grow in memory. The periodic job uses a scoped indexed membership lookup during discovery.

### Example persisted documents

IDs and timestamps below are illustrative. The second document shows the accumulated evidence after an incremental update.

```json
{
  "_id": "<report hash>",
  "parent_asin": "DEMO-A",
  "feature_normalized": "battery",
  "version": 2,
  "positive_summary": "Lasts all day.",
  "negative_summary": "Overnight drain and charging failures were reported.",
  "statistics": {"positive_count": 40, "negative_count": 19, "neutral_count": 0},
  "recommendations": ["Test standby power use."],
  "submitted_feedback_ids": ["f4", "f5", "f6"],
  "new_issue_ids": ["<issue hash>"],
  "generated_at": {"$date": "2026-12-12T12:00:00Z"}
}
```

```json
{
  "_id": "<issue hash>",
  "parent_asin": "DEMO-A",
  "feature_normalized": "battery",
  "name": "Overnight drain",
  "description": "Battery drains while idle.",
  "evidence_ids": ["f1", "f4"],
  "first_detected_at": {"$date": "2026-12-12T11:00:00Z"},
  "last_updated_at": {"$date": "2026-12-12T12:00:00Z"}
}
```

The opt-in `Test / runMain reviewlens.llm.ReportRepositoryAtlasTest` runs synthetic transactions and rollback checks in two UUID-named collections, then drops only those collections. It uses `MONGODB_URI` and makes no Groq requests.

The isolated suite passed on the configured Atlas deployment with the existing Scala driver. Both temporary collections were removed. The two production collections were then initialized and verified empty with the expected indexes. Exact-save retries were tested after a successful commit. A lost commit acknowledgement was not injected.

## Standalone reporting job

Export the project environment (including the MongoDB and LLM settings) in the launching shell. Start one job process. For a trusted local shell-compatible `.env`, use `set -a; source ./.env; set +a`. Existing exported values override the defaults below. Use the same sbt platform artifact setting as the rest of the project on Apple Silicon.

```sh
sbt 'runMain reviewlens.llm.LlmReportJob'
sbt 'runMain reviewlens.llm.LlmReportJob --once'
sbt 'runMain reviewlens.llm.LlmReportJob --once --include-small'
```

The first command runs immediately and waits the configured interval **after each pass finishes**. Stop it with Ctrl-C. The second runs one bounded pass. The third lowers the per-scope minimum to one for that pass. Both manual modes enforce the same evidence checks, verified statistics requirement, request budget and API limits. A single pass can finish with eligible work pending.

| Environment setting | Default | Meaning |
|---|---:|---|
| `LLM_REPORT_INTERVAL_SECONDS` | 60 | Seconds between completion and the next periodic pass |
| `LLM_MIN_NEW_FEEDBACK` | 2 | Usable unprocessed IDs required in one scope (1–1,000) |
| `LLM_MAX_REQUEST_BYTES` | 5,000 | Serialized UTF-8 request limit (1–32,768 bytes) |
| `LLM_MAX_EVIDENCE_RECORDS` | 10 | Maximum evidence records selected per request (1–1,000) |
| `LLM_MAX_REQUESTS_PER_MINUTE` | 2 | Attempts in a rolling 60 seconds |
| `LLM_MAX_REQUESTS_PER_DAY` | 24 | Attempts in a rolling 24 hours |

These are demonstration settings based on the 37-record Atlas snapshot. It contained 17 feature scopes and four general scopes. Six scopes met a threshold of two and contained 22 records. Full-dataset eligibility and arrival rates remain unmeasured.

**Discovery and fairness.** Within each sweep the job seeks by product and stored normalized feature, through the highest scope key observed at the start. It visits at most 64 scopes per pass and offers each scope one generation attempt before advancing. The cursor survives between periodic passes, including when a busy scope exhausts the minute allowance. Within a scope the job pages by feedback ID, excluding IDs found in committed report versions using the scope/submitted-ID index. Queries return bounded pages, with ten-second server limits and a fifteen-second discovery deadline checked between pages. A visit reads at most four new pages and rechecks any IDs saved from a partial scan. Later passes resume at the saved ID and revalidate pending membership and usable text. The job can revisit later arrivals with older review timestamps. Below-threshold and unusable records retain their pending status. Feedback has separate scope and feedback-ID indexes. A scoped ID sort can still scan or sort within a large group. Full-dataset discovery latency has not been benchmarked.

**Generation and statistics.** Initial and incremental calls read only selected IDs. The generator retains the original redaction, polarity selection, configured request limit, context checks and validation. Only submitted IDs enter the save transaction. The production provider verifies a completed Spark CSV export at process startup. Scope or candidate lookup failures leave feedback pending.

**Failures and restarts.** Each HTTP attempt consumes one slot, including an attempt returning 429 or timing out. A 429 pauses requests globally until Retry-After expires (60 seconds if absent). Other transient scope failures are revisited on later passes with exponential delays from five seconds to fifteen minutes. Credential and configuration failures stop the job. Budget or validation failures preserve prior context and pending evidence. The job retries uncertain writes with the same validated output and base version, independently of the API budget. A stale base triggers rediscovery. Logs contain counts and failure categories. Request counters, cooldowns, the scan cursor and unacknowledged write intents are process-local and reset on restart. The limits apply to one running process. An independently launched manual command starts fresh counters. Keep a single job instance and account for earlier use when restarting or running manually within a quota window. MongoDB retains committed versions and submitted IDs across restarts; if a write never committed and its in-memory intent was lost, generation can be needed again.

Inspect results in `mongosh` connected to the existing database. Substitute the product and feature of interest. Use `feature_normalized: null` for general feedback.

```javascript
const scope = {parent_asin: "DEMO-A", feature_normalized: "battery"};
db.getSiblingDB("reviewlens").feature_reports.find(scope, {version: 1, generated_at: 1, statistics: 1, submitted_feedback_ids: 1}).sort({version: -1}).limit(5)
db.getSiblingDB("reviewlens").issues.find(scope, {name: 1, evidence_ids: 1, last_updated_at: 1}).limit(10)
```

`Test / runMain reviewlens.llm.LlmReportJobAtlasTest` uses a fake clock, synthetic statistics, mocked completions and three UUID-named temporary collections. It forces a transactional save failure with a test-only index and verifies recovery without a second generation attempt.

## Request references and dashboard issue lists

The generator assigns request-local `F1`, `F2`, and subsequent feedback references in final evidence order, and assigns `I1`, `I2`, and subsequent issue references in the supplied context order. It resolves these references to original IDs before validation. Unknown references fail the report. Persistence and processed-feedback tracking use the original IDs.

Strict responses allow empty issue arrays and require at least one evidence reference per issue via `minItems: 1`. The earlier compact Groq experiment accepted this constraint with GPT-OSS 20B. Application validation still checks the restored references. Request size includes all context and the schema. Increase the byte limit explicitly for larger requests within the configured bound.

Find the latest report for the selected scope by sorting on descending version. Resolve only that report's `new_issue_ids` against `issues._id` within the same scope. An empty array displays no newly detected issues. General product feedback uses `feature_normalized: null`. The report and its issue changes commit atomically. Updates to existing issues stay out of `new_issue_ids`, and all historical issues remain in MongoDB. Legacy documents without the field have no version-specific issue links to display.

```javascript
const reporting = db.getSiblingDB("reviewlens");
const selectedScope = {parent_asin: "DEMO-A", feature_normalized: "battery"};
const latest = reporting.feature_reports.find(selectedScope).sort({version: -1}).limit(1).toArray()[0];
const newIssueIds = latest?.new_issue_ids ?? [];
const newlyDetected = newIssueIds.length
  ? reporting.issues.find({...selectedScope, _id: {$in: newIssueIds}}).toArray()
  : [];
```
