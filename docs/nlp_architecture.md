# ReviewLens NLP architecture

```mermaid
flowchart LR
    K[Kafka reviews] --> S[Spark Structured Streaming]
    S --> P[Validate schema and preprocess text]
    P --> T[FP32 T5 feature and opinion generation]
    T --> G[Ground and validate feature opinions]
    G -->|At least one retained pair| N[Normalize feature names]
    G -->|No retained pair on an eligible review| D[Amazon DistilBERT general sentiment]
    N --> U[Unified review and feedback envelope]
    D --> U
    U --> J[Local JSON batches and Spark checkpoint]
```

The Kafka consumer validates each review against the existing schema. Its `foreachBatch` callback applies `FeedbackPipeline`, which preserves the original accepted review and preprocesses its text with Jsoup. Preprocessing removes recognized HTML and normalizes whitespace. The cleaned text retains negation, emojis, and technical punctuation. The active path assumes English. Inputs in other languages and code-heavy reviews can produce incomplete or spurious English outputs.

## Model choices and grounding

- T5 is the primary extractor because it supplies applicable features, opinions, and binary sentiments in the same output. The pinned `tafseer-nayeem/aspect-opinion-sentiment_AOS-triplet` revision is `e4fec879a129fd46de1c9822a7d8c25244781219`. The default uses the FP32 ONNX encoder, initial decoder, and cached decoder with the pinned DJL tokenizer and prompt. INT8 changed extracted opinions in validation. The runtime reuses model sessions, orders inputs by encoded length, and defaults to four ONNX threads and groups of four. The encoder budget is 512 tokens including the prompt. Greedy generation is capped at 250 tokens. Truncation can hide later opinions.
- Grounding requires a resolvable feature and opinion in the cleaned text and a positive or negative native label. It filters malformed records, neutral output, missing or unsupported targets, simple factual predicates, and duplicate records. Revised grounding recovers a repeated phrase only when a directly supported occurrence can be identified. A contrast guard excludes some expectations. Source grounding can still attach words to the wrong product or fail to preserve a qualifier. See [semantic evaluation](nlp_evaluation.md).
- `ReviewSentiment` loads the uncased English Amazon classifier `distilbert_base_uncased_finetuned_sentiment_amazon`, archive revision `en_5.2.0_3.0_1700338170740`. Amazon was selected for the general binary route after an archived comparison with other sentiment models and casing validation. Eligible nonblank reviews get this fallback only when T5 retains zero valid feature pairs. General feedback has a binary sentiment and null feature, opinion, and offset fields. It cannot express mixed sentiment or supply feature coverage. Failures stay visible in the T5 and fallback status fields. Reviews with no classified records still retain an envelope.
- Earlier language-gated, ABSA, segmentation, quantized and embedding workflows are historical evidence. BGE, Qdrant and embedding clustering sit outside the final NLP pipeline.

## Output and storage

See the [unified feedback schema](schemas/unified_feedback.schema.json). Each envelope includes original accepted review fields, cleaned text, stage statuses, a truncation flag and classified records. Feature records preserve raw feature text, normalized feature, literal opinion evidence, model ID and revision, and UTF-16 half-open offsets into cleaned text. The default alias dictionary maps battery life and phone battery to battery, and display to screen. An external TSV can replace the dictionary.

Feature feedback IDs derive from review ID, parent ASIN, both source spans and polarity. General feedback IDs derive from review ID and general scope. The sink writes Spark JSON with explicit nulls to a temporary directory, then atomically moves it into the batch directory. A retry skips an existing committed directory. Keep one active writer per output root and a separate checkpoint for each topic or configuration.

This branch writes the local JSON sink. The team's MongoDB-integrated route is upcoming for NLP, and its integration is tracked separately. Measure storage-integrated throughput independently. See the [project architecture](architecture.md), [runtime setup](nlp_setup.md) and [local Kafka benchmark](nlp_performance.md).
