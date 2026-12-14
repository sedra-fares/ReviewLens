#!/bin/bash
# Resume this historical dataset from its verified 1,000-review boundary.
set -euo pipefail
set +x
umask 077
cd "$(dirname "$0")/.."

case "${1:-}" in
  --check) [[ $# -eq 1 ]] || exit 2 ;;
  "") [[ $# -eq 0 ]] || exit 2
      # caffeinate holds the idle-sleep assertion for the lifetime of this script.
      if [[ ${REVIEWLENS_HISTORICAL_AWAKE:-} != 1 ]]; then
        export REVIEWLENS_HISTORICAL_AWAKE=1
        exec caffeinate -i /bin/bash "$0"
      fi ;;
  *) echo "Usage: $0 [--check]" >&2; exit 2 ;;
esac

python=${REVIEWLENS_PYTHON:-"$PWD/.venv/bin/python"}
[[ -x "$python" && -r .env ]] || { echo "Expected the producer Python environment and .env." >&2; exit 1; }
for tool in sbt mongosh; do command -v "$tool" >/dev/null || exit 1; done
mkdir -p target/historical-run
run=$(mktemp -d "target/historical-run/$(date +%Y%m%d-%H%M%S).XXXXXX")
lock=target/historical-run/active.lock
mkdir "$lock" || { echo "Another orchestration run holds $lock." >&2; exit 1; }
producer_pid= consumer_pid= stage_pid=
# Each launcher creates its own session before exec. The Bash child PID then
# identifies the stage's process group, including any JVM forked by sbt.
set +m
start_stage() {
  local pid_variable=$1 log=$2
  shift 2
  "$python" -c 'import os, sys; os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])' "$@" >"$log" 2>&1 &
  printf -v "$pid_variable" '%s' "$!"
}

stop_stage() {
  local pid=$1
  if ! kill -TERM -- "-$pid" 2>/dev/null; then
    # On early interruption the launcher may still be establishing its group.
    kill -TERM "$pid" 2>/dev/null || true
    kill -TERM -- "-$pid" 2>/dev/null || true
  fi
}

stage_alive() {
  kill -0 -- "-$1" 2>/dev/null || kill -0 "$1" 2>/dev/null
}

cleanup() {
  local pid stop_deadline
  for pid in "$producer_pid" "$consumer_pid" "$stage_pid"; do
    if [[ -n $pid ]]; then stop_stage "$pid"; fi
  done
  stop_deadline=$((SECONDS + 30))
  for pid in "$producer_pid" "$consumer_pid" "$stage_pid"; do
    [[ -n $pid ]] || continue
    while stage_alive "$pid"; do
      if (( SECONDS >= stop_deadline )); then
        echo "A stage is still stopping. Lock retained at $lock." >&2
        return
      fi
      sleep 1
    done
  done
  rmdir "$lock"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
die() { echo "$* See $run" >&2; exit 1; }
echo "Stage logs: $run"

# Parse .env the same way as the producer. Only emit shell-quoted settings to eval.
settings=$("$python" - <<'PY'
import re
import shlex
from dotenv import dotenv_values
for name, value in dotenv_values(".env").items():
    if value is not None and re.fullmatch(r"(?:KAFKA|MONGODB|PRODUCER|REVIEWLENS|LLM|SPARKSQL|PRODUCTS)_[A-Z0-9_]+", name):
        print(f'if [[ ${{{name}+set}} != set ]]; then {name}={shlex.quote(value)}; fi; export {name}')
PY
) || die "Could not load .env."
eval "$settings"
unset settings
export LLM_CONTEXT_SIZE=8192 LLM_MAX_REQUEST_BYTES=8000
export MONGODB_DATABASE=${MONGODB_DATABASE:-reviewlens} MONGODB_COLLECTION=${MONGODB_COLLECTION:-reviews}
export MONGODB_FEEDBACK_COLLECTION=${MONGODB_FEEDBACK_COLLECTION:-feedback}
export PRODUCTS_DATA_PATH=${PRODUCTS_DATA_PATH:-data/processed/products.jsonl}
export SPARKSQL_OUTPUT_PATH=${SPARKSQL_OUTPUT_PATH:-data/analytics/spark_sql_feedback_results}
export REVIEWLENS_NLP_MONGO_CHECKPOINT=${REVIEWLENS_NLP_MONGO_CHECKPOINT:-"data/checkpoints/${KAFKA_TOPIC:-reviews}_nlp_mongodb"}
export HISTORICAL_RUN_DIR=$run
ready_timeout=${REVIEWLENS_HISTORICAL_READY_SECONDS:-900}
drain_timeout=${REVIEWLENS_HISTORICAL_DRAIN_SECONDS:-7200}
for seconds in "$ready_timeout" "$drain_timeout"; do
  [[ $seconds =~ ^[1-9][0-9]{0,6}$ ]] || die "Timeouts must be positive decimal seconds."
done

verify() {
  "$python" - "$1" <<'PY'
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.request import urlopen
from kafka import KafkaConsumer, TopicPartition

mode = sys.argv[1]
root = Path(os.environ["HISTORICAL_RUN_DIR"])
topic = os.environ["KAFKA_TOPIC"]
checkpoint = Path(os.environ["REVIEWLENS_NLP_MONGO_CHECKPOINT"])
prefix_size, dataset_size = 1000, 24336

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

def offsets(line):
    value = json.loads(line)
    require(set(value) == {topic}, "The checkpoint belongs to a different Kafka topic.")
    return {int(part): offset for part, offset in value[topic].items()}

def committed():
    require(bool(json.loads((checkpoint / "metadata").read_text()).get("id")), "Missing Spark query ID.")
    source = (checkpoint / "sources" / "0" / "0").read_text().splitlines()
    require(len(source) == 2 and source[0] == "\0v1", "Unexpected Spark Kafka source metadata.")
    initial = offsets(source[1])
    batches = [int(p.name) for p in (checkpoint / "commits").iterdir() if p.name.isdecimal()]
    require(bool(batches), "No committed Spark batches.")
    batch = max(batches)
    marker = (checkpoint / "commits" / str(batch)).read_text().splitlines()
    rows = (checkpoint / "offsets" / str(batch)).read_text().splitlines()
    require(len(marker) == 2 and marker[0] == "v1" and isinstance(json.loads(marker[1]), dict)
            and len(rows) == 3 and rows[0] == "v1", "Unexpected Spark checkpoint format.")
    current = offsets(rows[2])
    require(initial.keys() <= current.keys(), "Spark checkpoint partition mismatch.")
    return batch, current

def kafka_end():
    consumer = KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                             group_id=None, enable_auto_commit=False, allow_auto_create_topics=False,
                             request_timeout_ms=15000)
    try:
        parts = consumer.partitions_for_topic(topic)
        require(bool(parts), "Configured Kafka topic is unavailable.")
        return {part.partition: end for part, end in
                consumer.end_offsets([TopicPartition(topic, p) for p in sorted(parts)], timeout_ms=10000).items()}
    finally:
        consumer.close()

def mongo():
    # The credential is inherited through the environment, never passed to the shell's arguments.
    script = """
      const conn = new Mongo(process.env.MONGODB_URI);
      const db = conn.getDB("reviewlens");
      const reviews = db.getCollection(process.env.MONGODB_COLLECTION);
      const feedback = db.getCollection(process.env.MONGODB_FEEDBACK_COLLECTION);
      print(JSON.stringify({
        reviews: reviews.find({}, {_id:0, review_id:1, extraction_status:1}).map(
          r => [r.review_id, typeof r.extraction_status === "string" && r.extraction_status.length > 0]).toArray(),
        feedback: feedback.countDocuments({}),
        reports: db.getCollection("feature_reports").countDocuments({}),
        feedbackReviewIds: feedback.distinct("review_id")
      }));
    """
    result = subprocess.run(["mongosh", "--nodb", "--quiet", "--eval", script],
                            capture_output=True, text=True, timeout=90)
    if result.returncode:
        kind = re.search(r"\b(?:Mongo[A-Za-z]*Error|TypeError)\b", result.stderr)
        detail = f" ({kind.group()})" if kind else ""
        raise RuntimeError(f"MongoDB connectivity or inventory query failed{detail}.")
    return json.loads(result.stdout)

def mongo_membership(expected):
    state = mongo()
    rows = state["reviews"]
    require(len(rows) == len(expected) and all(processed for _, processed in rows)
            and {key for key, _ in rows} == set(expected),
            f"MongoDB NLP review IDs do not match the expected dataset boundary ({len(rows)} stored, {len(expected)} expected).")
    print(f"MongoDB verified reviews={len(rows)} feedback={state['feedback']} reports={state['reports']}")
    return state

try:
    if mode == "preflight":
        for key in ("MONGODB_URI", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC", "PRODUCER_DATA_PATH",
                    "PRODUCER_REVIEWS_PER_SECOND"):
            require(bool(os.environ.get(key)), f"Missing {key}.")
        require(re.fullmatch(r"[A-Za-z0-9._-]+", topic) is not None, "Invalid Kafka topic.")
        require(os.environ["MONGODB_DATABASE"] == "reviewlens", "The integrated NLP consumer writes to the reviewlens database.")
        require(os.environ.get("REVIEWLENS_KAFKA_BOOTSTRAP", os.environ["KAFKA_BOOTSTRAP_SERVERS"]) ==
                os.environ["KAFKA_BOOTSTRAP_SERVERS"], "Producer and consumer Kafka brokers differ.")
        require(int(os.environ["PRODUCER_REVIEWS_PER_SECOND"]) > 0 and
                Path(os.environ["PRODUCTS_DATA_PATH"]).is_file(), "Invalid replay rate or missing product catalog.")
        lines = [line for line in Path(os.environ["PRODUCER_DATA_PATH"]).read_bytes().splitlines() if line.strip()]
        ids = [json.loads(line)["review_id"] for line in lines]
        require(len(ids) == dataset_size and len(set(ids)) == dataset_size and all(isinstance(key, str) and key for key in ids),
                "Expected 24,336 unique dataset review IDs.")
        # A live consumer or producer is unsafe even if it was started outside this script.
        processes = subprocess.check_output(["ps", "-axo", "pid=,command="], text=True).splitlines()
        require(not any(re.search(r"(?:reviewlens\.streaming\.KafkaStreamConsumer|producer/producer\.py)(?:\s|$)", line)
                        for line in processes), "An existing Kafka producer or NLP consumer is running.")
        batch, baseline = committed()
        require(baseline == kafka_end(), "Kafka has records beyond the committed checkpoint, or partitions differ.")
        print(f"Kafka and Spark checkpoint agree at batch={batch}, offsets={baseline}.", flush=True)
        state = mongo_membership(ids[:prefix_size])
        require(state["feedback"] == 1199 and state["reports"] == 14
                and set(state["feedbackReviewIds"]) <= set(ids[:prefix_size]),
                "MongoDB feedback or report counts differ from the expected baseline.")
        model = os.environ.get("LLM_MODEL", "qwen3.5:4b-q4_K_M")
        url = os.environ.get("LLM_BASE_URL", "http://localhost:11434").rstrip("/")
        from urllib.parse import urlsplit
        endpoint = urlsplit(url)
        require(endpoint.scheme in ("http", "https") and endpoint.hostname in ("localhost", "127.0.0.1", "::1")
                and endpoint.username is None and not endpoint.query and not endpoint.fragment,
                "Ollama must use a local endpoint.")
        with urlopen(url + "/api/tags", timeout=10) as response:
            require(any(item["name"] == model for item in json.load(response)["models"]),
                    "The configured Ollama model is not installed.")
        (root / "baseline.json").write_text(json.dumps(baseline))
        (root / "dataset-ids.json").write_text(json.dumps(ids))
        (root / "reviews-suffix.jsonl").write_bytes(b"\n".join(lines[prefix_size:]) + b"\n")
        print(f"Verified dataset prefix={prefix_size} suffix={dataset_size-prefix_size}, Spark batch={batch}, Kafka end={baseline}")
    elif mode == "ready":
        baseline = {int(k): v for k, v in json.loads((root / "baseline.json").read_text()).items()}
        require(committed()[1] == baseline == kafka_end(), "Source or checkpoint changed before producer start.")
        print("Consumer ready at the verified Kafka boundary.")
    elif mode == "producer":
        expected = {int(k): v for k, v in json.loads((root / "baseline.json").read_text()).items()}
        count = 0
        for line in (root / "producer.log").read_text().splitlines():
            if match := re.fullmatch(r"Sent review (\d+) \| Partition: (\d+) \| Offset: (\d+)", line):
                sequence, partition, offset = map(int, match.groups())
                count += 1
                require(sequence == count and expected.get(partition) == offset,
                        "Producer acknowledgements are missing, duplicated, or interleaved with other producers.")
                expected[partition] += 1
        require(count == dataset_size - prefix_size and kafka_end() == expected,
                "Incomplete producer acknowledgements or unexpected Kafka end offsets.")
        (root / "producer-end.json").write_text(json.dumps(expected))
        print(f"Verified {count} acknowledged records. Kafka end={expected}")
    elif mode in ("drain", "complete"):
        expected = {int(k): v for k, v in json.loads((root / "producer-end.json").read_text()).items()}
        batch, current = committed()
        require(current.keys() == expected.keys() and all(current[p] <= expected[p] for p in expected),
                "Committed offsets exceed the replay boundary or partitions changed.")
        print(f"Spark batch={batch} committed={current} expected={expected}")
        if current != expected:
            require(mode == "drain", "Spark did not commit all replayed offsets.")
            sys.exit(3)
        if mode == "complete":
            require(kafka_end() == expected, "Kafka source changed during drain.")
            mongo_membership(json.loads((root / "dataset-ids.json").read_text()))
except Exception as error:
    # Avoid dumping provider error objects, connection strings, or review payloads.
    print(str(error) if type(error) is RuntimeError else f"Verification failed ({type(error).__name__}).", file=sys.stderr)
    sys.exit(1)
PY
}

verify preflight >"$run/preflight.log" 2>&1 || die "Preflight failed."
cat "$run/preflight.log"
[[ ${1:-} != --check ]] || exit 0

sbt_args=(-batch -Dreviewlens.nlp.artifact=spark-nlp-silicon)
start_stage consumer_pid "$run/consumer.log" sbt "${sbt_args[@]}" \
  "runMain reviewlens.streaming.KafkaStreamConsumer $KAFKA_TOPIC mongodb earliest"
deadline=$((SECONDS + ready_timeout))
until grep -qF 'Integrated NLP MongoDB stream started!' "$run/consumer.log"; do
  kill -0 "$consumer_pid" 2>/dev/null || die "Consumer exited before readiness."
  (( SECONDS < deadline )) || die "Timed out waiting for consumer readiness."
  sleep 2
done
verify ready >>"$run/preflight.log" 2>&1 || die "Kafka or checkpoint changed before replay."
kill -0 "$consumer_pid" 2>/dev/null || die "Consumer exited before replay."

PRODUCER_DATA_PATH="$PWD/$run/reviews-suffix.jsonl" start_stage producer_pid "$run/producer.log" \
  "$python" -u producer/producer.py --limit 23336
while kill -0 "$producer_pid" 2>/dev/null; do
  kill -0 "$consumer_pid" 2>/dev/null || die "Consumer exited during production."
  sleep 2
done
wait "$producer_pid" || die "Producer failed."
producer_pid=
verify producer >"$run/drain.log" 2>&1 || die "Producer offsets failed verification."

deadline=$((SECONDS + drain_timeout))
while :; do
  kill -0 "$consumer_pid" 2>/dev/null || die "Consumer exited before drain completed."
  if verify drain >>"$run/drain.log" 2>&1; then break; else result=$?; fi
  [[ $result -eq 3 ]] || die "Could not verify committed offsets."
  (( SECONDS < deadline )) || die "Timed out waiting for Spark to commit the replay."
  sleep 5
done
stop_stage "$consumer_pid"
# Wait for the whole group, including Spark's JVM shutdown hooks.
deadline=$((SECONDS + 120))
while stage_alive "$consumer_pid"; do
  (( SECONDS < deadline )) || die "Consumer did not stop within 120 seconds."
  sleep 2
done
consumer_status=0
wait "$consumer_pid" || consumer_status=$?
consumer_pid=
[[ $consumer_status -eq 0 || $consumer_status -eq 143 ]] || die "Consumer exited unexpectedly during shutdown."
verify complete >>"$run/drain.log" 2>&1 || die "Final ingestion verification failed."

run_stage() {
  local stage=$1
  start_stage stage_pid "$run/$stage.log" sbt "${sbt_args[@]}" "$2"
  wait "$stage_pid" || die "$stage failed."
  stage_pid=
}
run_stage analytics 'runMain reviewlens.analytics.SparkSQLAnalytics'
publication=$(sed -nE 's/^(\[info\] )?(Spark SQL GridFS snapshot published: .*)$/\2/p' "$run/analytics.log")
[[ $publication =~ ^Spark\ SQL\ GridFS\ snapshot\ published:\ ([0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12})$ ]] ||
  die "Spark SQL did not log exactly one valid published GridFS snapshot ID."
export SPARKSQL_EXPECTED_SNAPSHOT_ID=${BASH_REMATCH[1]}
run_stage snapshot-verification 'runMain reviewlens.llm.VerifySparkSqlSnapshot'
export LLM_MIN_NEW_FEEDBACK=100
run_stage reporting 'runMain reviewlens.llm.LlmReportJob --once'
echo "Historical pipeline complete. Logs: $run"
