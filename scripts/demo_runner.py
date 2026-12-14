"""Run the live demo using the existing producers, Spark jobs and production sinks."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit
from urllib.request import urlopen

from bson import BSON
from dotenv import dotenv_values
from gridfs import GridFSBucket
from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
from kafka.admin import NewTopic
from kafka.errors import KafkaConfigurationError, KafkaConnectionError, KafkaError, KafkaTimeoutError
from pymongo import MongoClient

RUN_ROOT = Path("target/demo-run")
MAIN_SOURCE = Path("src/main/scala/reviewlens")
DATASETS = {
    "demo": ("B08DBDSVBC", (34, 26)),
    "discussion": ("B0BLD1HN66", (49, 11)),
    "backup": ("B0B6DPD19Z", (47, 13)),
}
WINDOW_STARTS = ("2023-03-24T00:00:00.000Z", "2023-06-22T00:00:00.000Z")
FIELDS = set("review_id asin parent_asin user_id rating title text timestamp "
             "review_datetime helpful_vote verified_purchase".split())
DAY_MS = 86_400_000
WINDOW_MS = 90 * DAY_MS
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
HEX = re.compile(r"[0-9a-f]{64}")
NORMALIZE = re.compile(r"[\t-\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+")
ACK = re.compile(r"^Sent review (\d+) \| Partition: (\d+) \| Offset: (\d+)$", re.M)
SCOPES = {
    "cms": ("CountMinSketchAnalytics", "CMS_OUTPUT_PATH", {"cms_feedback_results": "."}),
    "hll": ("HLLAnalytics", "HLL_OUTPUT_PATH", {
        "hll_feature_feedback": "feature_feedback", "hll_general_feedback": "general_feedback",
    }),
    "spark-sql": ("SparkSQLAnalytics", "SPARKSQL_OUTPUT_PATH", {
        f"sparksql_{name}": name for name in (
            "total_feedback", "overall_sentiment", "feature_sentiment_by_product",
            "general_sentiment_by_product", "feedback_type_counts",
        )
    }),
}
PRODUCTION = {"MONGODB_DATABASE": "reviewlens", "MONGODB_COLLECTION": "reviews",
              "MONGODB_FEEDBACK_COLLECTION": "feedback", "EVENT_TIME_COLLECTION": "review_windows",
              "EVENT_TIME_WINDOW": "90 days", "EVENT_TIME_WATERMARK": "7 days"}


class DemoError(RuntimeError):
    pass


class CleanupError(DemoError):
    pass


def require(condition, message):
    if not condition:
        raise DemoError(message)


def read_jsonl(source):
    return [json.loads(line) for line in source.splitlines()]


def utc(ms):
    return (EPOCH + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def window_for(row):
    start = row["timestamp"] // WINDOW_MS * WINDOW_MS
    fields = dict(parent_asin=row["parent_asin"], window_start=utc(start),
                  window_end=utc(start + WINDOW_MS), window_duration="90 days")
    identity = json.dumps(fields, separators=(",", ":")).encode()
    return hashlib.sha256(identity).hexdigest(), fields


def validate_dataset(mode, source, catalog, historical):
    asin, expected_counts = DATASETS[mode]
    products = [row["parent_asin"] for row in catalog]
    require(len(products) == len(set(products)) == 50 and asin in products,
            "The expected final 50-product catalog is unavailable.")
    rows = read_jsonl(source)
    require(len(rows) == 60, "The selected dataset must contain exactly 60 JSONL records.")
    reviews, windows = {}, {}
    for row in rows:
        require(isinstance(row, dict) and row.keys() == FIELDS, "Invalid 11-field Kafka schema.")
        rid = row["review_id"]
        require(isinstance(rid, str) and HEX.fullmatch(rid) and rid not in reviews and rid not in historical,
                "Invalid, duplicate, or historical review ID.")
        require(row["parent_asin"] == asin, "A review belongs to the wrong product.")
        require(all(isinstance(row[k], str) and row[k].strip() for k in ("asin", "user_id", "text")),
                "Missing required review text or identifier.")
        require(all(isinstance(row[k], str) and row[k] == NORMALIZE.sub(" ", row[k]).strip()
                    for k in ("title", "text")), "Review text or title is not Scala-cleaned.")
        require(type(row["rating"]) is int and 1 <= row["rating"] <= 5, "Invalid review rating.")
        timestamp, votes = row["timestamp"], row["helpful_vote"]
        require(type(timestamp) is int and 0 <= timestamp < 2**63
                and row["review_datetime"] == utc(timestamp), "Invalid UTC review timestamp.")
        require(type(row["verified_purchase"]) is bool and
                (votes is None or (type(votes) is int and 0 <= votes < 2**63)), "Invalid boolean or vote field.")
        reviews[rid] = row
        key, fields = window_for(row)
        window = windows.setdefault(key, dict(fields, review_count=0, **{f"rating_{i}_count": 0 for i in range(1, 6)}))
        window["review_count"] += 1
        window[f"rating_{row['rating']}_count"] += 1
    ordering = [(r["timestamp"], r["review_id"]) for r in rows]
    require(ordering == sorted(ordering), "Dataset order must be chronological with review ID tie-breaking.")
    require(tuple(w["window_start"] for w in windows.values()) == WINDOW_STARTS
            and tuple(w["review_count"] for w in windows.values()) == expected_counts,
            "Dataset window boundaries or counts differ from the approved demo.")
    return reviews, windows


def collision_filter(windows):
    # Also protect against malformed stored IDs for the same product window.
    boundaries = [{k: w[k] for k in ("parent_asin", "window_start", "window_end", "window_duration")}
                  for w in windows.values()]
    return {"$or": [{"window_id": {"$in": list(windows)}}, *boundaries]}


def assert_no_collisions(db, reviews, windows):
    query = {"review_id": {"$in": list(reviews)}}
    require(not any(db[name].find_one(query, {"_id": 1}) for name in ("reviews", "feedback")),
            "Demo review or feedback IDs already exist. The dataset must not be replayed.")
    require(db.review_windows.find_one(collision_filter(windows), {"_id": 1}) is None,
            "An expected demo window already exists. The dataset must not be replayed.")


def verify_atlas_target(db, historical_ids):
    anchors = sorted(historical_ids)[:3]
    require(len(anchors) == 3 and
            db.reviews.count_documents({"review_id": {"$in": anchors}}, maxTimeMS=10_000) == len(anchors)
            and db.review_windows.find_one({}, {"_id": 1}) is not None,
            "Atlas does not contain the expected production review and window baseline.")


def window_fingerprints(db, exclude=()):
    query = {"window_id": {"$nin": list(exclude)}} if exclude else {}
    return {str(row["_id"]): hashlib.sha256(BSON.encode(row)).hexdigest()
            for row in db.review_windows.find(query, max_time_ms=25_000)}


def verify_ingestion(db, reviews, windows, historical_windows):
    query = {"review_id": {"$in": list(reviews)}}
    review_fields = ("review_id", "parent_asin", "asin", "timestamp", "rating", "extraction_status",
                     "t5_status", "fallback_status")
    actual = list(db.reviews.find(query, {k: 1 for k in review_fields}, max_time_ms=25_000))
    require(len(actual) == 60 and {r.get("review_id") for r in actual} == set(reviews),
            "An expected review is missing or duplicated.")
    expected_feedback_type = {}
    for row in actual:
        expected = reviews[row["review_id"]]
        feature_scored = row.get("t5_status") == "feature_scored" and row.get("fallback_status") == "not_run"
        fallback_scored = row.get("t5_status") in ("insufficient_evidence", "no_triplets") and row.get("fallback_status") == "scored"
        require(row.get("extraction_status") == "classified" and all(
            row.get(k) == expected[k] for k in ("parent_asin", "asin", "timestamp", "rating"))
            and (feature_scored or fallback_scored),
            "A stored review is mismatched or NLP did not classify it successfully.")
        expected_feedback_type[row["review_id"]] = "feature" if feature_scored else "general"
    linked, feedback_ids = Counter(), set()
    feedback_fields = ("review_id", "feedback_id", "parent_asin", "asin", "extraction_status", "feedback_type")
    for item in db.feedback.find(query, {k: 1 for k in feedback_fields},
                                 max_time_ms=25_000):
        rid, fid = item["review_id"], item.get("feedback_id")
        expected = reviews[rid]
        require(isinstance(fid, str) and bool(HEX.fullmatch(fid)) and fid not in feedback_ids
                and all(item.get(k) == expected[k] for k in ("parent_asin", "asin"))
                and item.get("feedback_type") == expected_feedback_type[rid]
                and item.get("extraction_status") == "classified", "Invalid feedback linkage or classification status.")
        feedback_ids.add(fid)
        linked[rid] += 1
    require(set(linked) == set(reviews), "At least one classified review is missing linked feedback.")
    docs = list(db.review_windows.find(collision_filter(windows), max_time_ms=25_000))
    require(len(docs) == 2 and {w.get("window_id") for w in docs} == set(windows)
            and all(all(w.get(k) == v for k, v in windows[w["window_id"]].items()) for w in docs),
            "The two stored windows do not match the expected review and rating counts.")
    require(window_fingerprints(db, windows) == historical_windows,
            "A non-demo window changed during the run. Investigate concurrent writers.")
    print(f"MongoDB verified: 60 classified reviews, {len(feedback_ids)} linked feedback records, two new windows.")


def ack_end(log):
    values = [tuple(map(int, row)) for row in ACK.findall(log)]
    require(values == [(i + 1, 0, i) for i in range(60)],
            "Producer acknowledgments do not cover exactly 60 ordered records on partition zero.")
    return values[-1][2] + 1


def committed_end(checkpoint, topic):
    def offset(payload):
        data = json.loads(payload)
        require(data.keys() == {topic} and data[topic].keys() == {"0"}
                and type(data[topic]["0"]) is int, "Unexpected checkpoint topic or partition.")
        return data[topic]["0"]

    commits = checkpoint / "commits"
    if not commits.is_dir():
        return 0
    ids = [int(path.name) for path in commits.iterdir() if path.name.isdecimal()]
    if not ids:
        return 0
    batch = str(max(ids))
    source = (checkpoint / "sources/0/0").read_text().splitlines()
    commit = (commits / batch).read_text().splitlines()
    offsets = (checkpoint / "offsets" / batch).read_text().splitlines()
    require(bool(json.loads((checkpoint / "metadata").read_text()).get("id"))
            and len(source) == 2 and source[0] == "\0v1" and offset(source[1]) == 0
            and len(commit) == 2 and commit[0] == "v1" and isinstance(json.loads(commit[1]), dict)
            and len(offsets) == 3 and offsets[0] == "v1" and isinstance(json.loads(offsets[1]), dict),
            "Unexpected Spark checkpoint format or initial offsets.")
    return offset(offsets[2])


def environment():
    env = {**{k: v for k, v in dotenv_values(".env").items() if v is not None}, **os.environ}
    # Pin the destinations used by the Scala jobs and the verification code.
    for key, value in PRODUCTION.items():
        require(env.get(key, value) == value, f"{key} conflicts with the production demo settings.")
        env[key] = value
    uri = urlsplit(env.get("MONGODB_URI", ""))
    require(uri.scheme == "mongodb+srv" and (uri.hostname or "").endswith(".mongodb.net"),
            "Set MONGODB_URI to the existing MongoDB Atlas deployment.")
    env.setdefault("PRODUCTS_DATA_PATH", "data/processed/products.jsonl")
    broker = env.get("REVIEWLENS_KAFKA_BOOTSTRAP", env.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    env.update(REVIEWLENS_KAFKA_BOOTSTRAP=broker, KAFKA_BOOTSTRAP_SERVERS=broker)
    return env


def command(args, env, seconds=15):
    return subprocess.run(args, env=env, stdin=subprocess.DEVNULL, capture_output=True,
                          text=True, timeout=seconds)


def runtime(env):
    for exe in ("sbt", "docker"):
        require(shutil.which(exe, path=env.get("PATH")), f"Missing {exe}.")
    require(command(["docker", "compose", "version"], env).returncode == 0, "Docker Compose is unavailable.")
    silicon = platform.system() == "Darwin" and platform.machine() == "arm64"
    profile = env.get("REVIEWLENS_DEMO_NLP_PROFILE", "silicon" if silicon else "standard")
    require(profile in ("silicon", "standard") and (profile != "silicon" or silicon),
            "The Silicon profile requires macOS ARM64.")
    if profile == "silicon" and not env.get("JAVA_HOME"):
        java = command(["/usr/libexec/java_home", "-v", "17"], env)
        if java.returncode == 0:
            env["JAVA_HOME"] = java.stdout.strip()
    if env.get("JAVA_HOME"):
        bin_dir = Path(env["JAVA_HOME"]) / "bin"
        require(os.access(bin_dir / "java", os.X_OK), "JAVA_HOME does not provide an executable java.")
        env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
    require(shutil.which("java", path=env.get("PATH")), "Java is unavailable.")
    java = command(["java", "-version"], env)
    major = re.search(r'version "(\d+)', java.stderr)
    require(java.returncode == 0 and major and int(major[1]) in ((17,) if profile == "silicon" else (17, 21)),
            "Use JDK 17 for Apple Silicon NLP or JDK 17/21 for the standard build.")
    return ["sbt", "-batch", *([] if profile == "standard" else ["-Dreviewlens.nlp.artifact=spark-nlp-silicon"])]


def model_assets(env):
    graphs = Path(env.get("REVIEWLENS_T5_GRAPHS", "target/absa-study/final-t5-onnx"))
    tokenizer = Path(env.get("REVIEWLENS_T5_TOKENIZER",
                             "target/absa-study/opinion-aware/aspect-opinion-sentiment_AOS-triplet/tokenizer.json"))
    amazon = Path(env.get("REVIEWLENS_AMAZON_MODEL",
                          "target/sentiment-downloads/distilbert_base_uncased_finetuned_sentiment_amazon_en_5.2.0_3.0_1700338170740"))
    files = [graphs / name for name in ("encoder.onnx", "initial.onnx", "step.onnx", "metadata.json", "prompt.json")]
    files.extend((tokenizer, amazon / "distilbert_classification_onnx"))
    if env.get("REVIEWLENS_FEATURE_ALIASES"):
        files.append(Path(env["REVIEWLENS_FEATURE_ALIASES"]))
    require(all(f.is_file() and os.access(f, os.R_OK) and f.stat().st_size for f in files)
            and all((amazon / d).is_dir() for d in ("metadata", "fields")), "Required NLP model assets are missing.")
    metadata = json.loads((graphs / "metadata.json").read_text())
    require(metadata.get("revision") == "e4fec879a129fd46de1c9822a7d8c25244781219",
            "The T5 model revision differs from the Scala serving configuration.")
    threads, batch, maximum = (int(env.get(k, v)) for k, v in (
        ("REVIEWLENS_T5_THREADS", "4"), ("REVIEWLENS_T5_BATCH_SIZE", "4"), ("REVIEWLENS_NLP_MAX_BATCH_ROWS", "32")))
    require(threads > 0 and 0 < batch <= maximum < 2**31 - 1, "Invalid NLP batch or thread settings.")


def require_safe_publisher():
    root = MAIN_SOURCE / "analytics"
    writer = root / "GridFSAnalyticsWriter.scala"
    require(writer.is_file() and all("GridFSAnalyticsWriter.uploadCsvDirectory" in
            (root / f"{entry}.scala").read_text() for entry, _, _ in SCOPES.values()),
            "GridFS-enabled CMS, HLL and Spark SQL must be integrated before live replay.")
    source = writer.read_text()
    upload = re.search(r"\bbucket\.uploadFromStream\s*\(", source)
    deletes = list(re.finditer(r"\bdelete\s*\(", source))
    # Allow rollback of new uploads and scoped replacement after successful upload.
    cleanup = re.search(
        r'\.find\(new Document\("metadata\.analytics_name", analyticsName\)\).*?'
        r'if \(!uploadedIds\.contains\(oldFile\.getObjectId\)\)\s*\{\s*'
        r'bucket\.(?P<delete>delete)\(oldFile\.getObjectId\)',
        source, re.S)
    rollback = re.search(
        r"uploadedIds\.foreach\s*\{\s*id\s*=>\s*try\s*\{\s*bucket\.(?P<delete>delete)\(id\)", source)
    allowed = {match.start("delete") for match in (cleanup, rollback)
               if match and upload and match.start() > upload.start()}
    require(upload and all(match.start() in allowed for match in deletes),
            "GridFS publisher must upload before scoped cleanup and roll back only new files on failure.")


def published_snapshot_id(log):
    ids = re.findall(r"^(?:\[info\] )?Spark SQL GridFS snapshot published: (.*)$", log, re.M)
    require(len(ids) == 1 and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", ids[0]),
            "Spark SQL did not log exactly one valid published GridFS snapshot ID.")
    return ids[0]


def gridfs_inventory(db, names):
    return {r["_id"] for r in db["fs.files"].find({"metadata.analytics_name": {"$in": list(names)}},
                                                  {"_id": 1}, max_time_ms=25_000)}


def llm_preflight(env):
    require(env.get("LLM_MIN_NEW_FEEDBACK", "").strip() == "100",
            "Reporting requires an effective LLM_MIN_NEW_FEEDBACK=100 or --skip-llm.")
    model = env.get("LLM_MODEL", "qwen3.5:4b-q4_K_M").strip()
    url = env.get("LLM_BASE_URL", "http://localhost:11434").strip().rstrip("/")
    parts = urlsplit(url)
    require(parts.scheme in ("http", "https") and parts.hostname in ("localhost", "127.0.0.1", "::1")
            and not (parts.username or parts.password or parts.query or parts.fragment),
            "Ollama must use a loopback URL.")
    with urlopen(url + "/api/tags", timeout=8) as response:
        require(model in {entry["name"] for entry in json.load(response)["models"]},
                "The configured Ollama model is unavailable.")


def llm_outcome(log):
    matches = re.findall(
        r"Reporting pass status=(complete|incomplete) committed=(\d+) already_processed=(\d+) "
        r"insufficient_new_feedback=(\d+) failed_or_deferred=(\d+) pending_persistence=(\d+) "
        r"remaining_in_sweep=(\d+)", log)
    require(len(matches) == 1, "Reporting did not emit one verifiable one-shot summary.")
    status, committed, existing, insufficient, failed, pending, remaining = matches[0]
    require(status == "complete" and not any(map(int, (failed, pending, remaining))),
            "The reporting job ended with unresolved work.")
    outcome = "generated" if int(committed) else "skipped by reporting eligibility"
    return f"{outcome}: committed={committed}, already processed={existing}, insufficient feedback={insufficient}"


def digest(stream):
    sha = hashlib.sha256()
    for part in iter(lambda: stream.read(1024 * 1024), b""):
        sha.update(part)
    return sha.digest()


def verify_gridfs(db, output, groups, previous):
    bucket = GridFSBucket(db)
    for name, directory in groups.items():
        root = output / directory
        expected = {f"{name}/{p.relative_to(root).as_posix()}": p for p in root.rglob("*.csv")}
        require(expected, f"No CSV files were produced for {name}.")
        docs = list(db["fs.files"].find({"metadata.analytics_name": name, "_id": {"$nin": list(previous)}},
                                        max_time_ms=25_000))
        paths = {doc["metadata"].get("relative_path"): doc for doc in docs}
        require(len(docs) == len(paths) and paths.keys() == expected.keys(),
                f"GridFS did not publish the expected files for {name}.")
        for relative, file in expected.items():
            with file.open("rb") as local, bucket.open_download_stream(paths[relative]["_id"]) as remote:
                require(digest(local) == digest(remote), f"GridFS content differs from the local export for {name}.")


def timeout(env, name, default):
    value = env.get("REVIEWLENS_DEMO_" + name + "_SECONDS", str(default))
    require(bool(re.fullmatch(r"[1-9][0-9]{0,5}", value)), f"Invalid {name} timeout.")
    return int(value)


def wait_for(test, seconds, failure, delay=1):
    deadline = time.monotonic() + seconds
    while not test():
        remaining = deadline - time.monotonic()
        require(remaining > 0, failure)
        time.sleep(min(delay, remaining))


class Stages:
    def __init__(self, root, env):
        self.root = root
        self.env = env
        self.active = {}
        self.durations = root / "stages.log"

    def note(self, stage, result, began):
        line = f"{stage}: {result} ({time.monotonic() - began:.1f}s)"
        print(line, flush=True)
        with self.durations.open("a") as out:
            print(line, file=out)

    def start(self, stage, cmd):
        began = time.monotonic()
        log = (self.root / f"{stage}.log").open("w", encoding="utf-8")
        try:
            process = subprocess.Popen(cmd, env=self.env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                       stderr=subprocess.STDOUT, start_new_session=True,
                                       text=True, encoding="utf-8", errors="replace")
        except BaseException:
            log.close()
            raise

        def output():
            with log, process.stdout:
                for line in process.stdout:
                    clean = line.replace(self.env["MONGODB_URI"], "<redacted>")
                    clean = re.sub(r"mongodb(?:\+srv)?://[^\s\"'<>]+", "<redacted>", clean)
                    log.write(clean)
                    log.flush()

        reader = threading.Thread(target=output, daemon=True)
        self.active[stage] = (process, began, reader)
        reader.start()
        print(f"{stage}: started", flush=True)

    def text(self, stage):
        return (self.root / f"{stage}.log").read_text(errors="replace")

    def alive(self, stages):
        for name in stages:
            require(self.active[name][0].poll() is None, f"{name} exited unexpectedly.")

    def finish(self, stage, seconds, watch=()):
        process, began, reader = self.active[stage]

        def done():
            self.alive(watch)
            return process.poll() is not None

        wait_for(done, seconds, f"{stage} timed out.")
        reader.join(timeout=5)
        require(not reader.is_alive() and not self.group_alive(process), f"{stage} left a process running.")
        self.active.pop(stage)
        self.note(stage, "completed" if process.returncode == 0 else f"failed (exit {process.returncode})", began)
        require(process.returncode == 0, f"{stage} failed.")

    @staticmethod
    def signal_group(process, signum):
        try:
            os.killpg(process.pid, signum)
        except ProcessLookupError:
            pass

    @staticmethod
    def group_alive(process):
        process.poll()
        try:
            os.killpg(process.pid, 0)
            return True
        except ProcessLookupError:
            return False

    def stop(self, names, success=False):
        for name in names:
            self.signal_group(self.active[name][0], signal.SIGTERM)
        forced = set()

        def pending():
            return {name for name in names if self.group_alive(self.active[name][0])}

        try:
            wait_for(lambda: not pending(), 20, "Owned stages are still stopping.")
        except DemoError:
            forced = pending()
            for name in forced:
                self.signal_group(self.active[name][0], signal.SIGKILL)
            try:
                wait_for(lambda: not pending(), 5, "An owned process group did not stop.")
            except DemoError as error:
                raise CleanupError(f"{error} The demo lock was retained.") from None
        failed = False
        for name in names:
            process, began, reader = self.active[name]
            reader.join(timeout=5)
            if reader.is_alive():
                raise CleanupError(f"{name} did not release its output pipe. The demo lock was retained.")
            self.active.pop(name)
            normal = name not in forced and process.returncode in (0, -signal.SIGTERM, 143)
            failed |= not normal
            self.note(name, "drained and stopped" if success and normal else "stopped", began)
        require(not success or not failed, "A consumer failed or needed a forced stop after drain.")


def kafka_options(env):
    return dict(
        bootstrap_servers=env["KAFKA_BOOTSTRAP_SERVERS"],
        request_timeout_ms=5000
    )


def kafka_ready(env):
    try:
        with KafkaAdminClient(**kafka_options(env)) as admin:
            return bool(admin.describe_cluster().get("brokers"))
    except (KafkaConnectionError, KafkaTimeoutError, ConnectionError, TimeoutError):
        return False
    except KafkaConfigurationError as error:
        raise DemoError(f"Kafka readiness configuration error: {error}") from None
    except KafkaError as error:
        raise DemoError(f"Kafka readiness failed ({type(error).__name__}).") from None


def kafka_preflight(env):
    if kafka_ready(env):
        return
    require(env["KAFKA_BOOTSTRAP_SERVERS"] in ("127.0.0.1:9092", "localhost:9092"),
            "Configured Kafka is unavailable and is not the local Compose service.")
    print("Local Kafka is offline. An approved run can start the Compose service.", flush=True)


def kafka_end(env, topic):
    with KafkaConsumer(**kafka_options(env), group_id=None, enable_auto_commit=False,
                       allow_auto_create_topics=False) as consumer:
        require(consumer.partitions_for_topic(topic) == {0}, "The demo topic must have exactly one partition.")
        target = TopicPartition(topic, 0)
        return consumer.end_offsets([target], timeout_ms=5000)[target]


def start_kafka(stages, topic, seconds):
    env = stages.env
    began = time.monotonic()
    if not kafka_ready(env):
        require(env["KAFKA_BOOTSTRAP_SERVERS"] in ("127.0.0.1:9092", "localhost:9092"),
                "Configured Kafka is unavailable and is not the local Compose service.")
        stages.start("kafka-compose", ["docker", "compose", "up", "-d", "kafka"])
        stages.finish("kafka-compose", seconds)
    wait_for(lambda: kafka_ready(env), seconds, "Kafka did not become ready.")
    with KafkaAdminClient(**kafka_options(env)) as admin:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)],
                            timeout_ms=10_000, wait_for_metadata=True)
    require(kafka_end(env, topic) == 0, "The new topic is not empty.")
    stages.note("kafka", "ready with an empty one-partition topic", began)


def ensure_no_historical_run():
    require(not Path("target/historical-run/active.lock").exists(), "The historical runner holds its local lock.")


def check_writer_locks():
    ensure_no_historical_run()
    require(not (RUN_ROOT / "active.lock").exists(), "Another demo holds the local lock.")


@contextmanager
def run_lock():
    RUN_ROOT.mkdir(parents=True, exist_ok=True)
    lock = RUN_ROOT / "active.lock"
    try:
        lock.mkdir()
    except FileExistsError:
        raise DemoError(f"Another demo holds {lock}.") from None
    retain = False
    try:
        yield
    except CleanupError:
        retain = True
        raise
    finally:
        if not retain:
            lock.rmdir()


def run_live(env, sbt, source, reviews, windows, db, skip_llm):
    with run_lock():
        ensure_no_historical_run()
        run = Path(tempfile.mkdtemp(prefix="demo-", dir=RUN_ROOT)).resolve()
        topic = f"reviewlens-{run.name.lower()}"
        print(f"Run logs and checkpoints: {run}", flush=True)
        selected = run / "reviews.jsonl"
        selected.write_bytes(source)
        nlp_cp, event_cp = run / "nlp-checkpoint", run / "event-time-checkpoint"
        env.update(KAFKA_TOPIC=topic, PRODUCER_DATA_PATH=str(selected), PRODUCER_REVIEWS_PER_SECOND="3",
                   REVIEWLENS_NLP_MONGO_CHECKPOINT=str(nlp_cp), EVENT_TIME_CHECKPOINT=str(event_cp),
                   EVENT_TIME_STARTING_OFFSETS="earliest")
        stages = Stages(run, env)
        for stage, (_, setting, _) in SCOPES.items():
            env[setting] = str(run / stage)
        ready = timeout(env, "READY", 900)
        drain = timeout(env, "DRAIN", 1800)
        try:
            start_kafka(stages, topic, timeout(env, "KAFKA", 90))
            assert_no_collisions(db, reviews, windows)
            previous_windows = window_fingerprints(db)
            checks = {"nlp": "Integrated NLP MongoDB stream started!",
                      "event-time": "Streaming query started:"}
            began = time.monotonic()
            stages.start("nlp", sbt + [
                f"Test / runMain reviewlens.streaming.KafkaStreamConsumer {topic} mongodb earliest"])

            def nlp_ready():
                stages.alive(("nlp",))
                return checks["nlp"] in stages.text("nlp")

            # Let the first sbt invocation finish building before launching the second.
            wait_for(nlp_ready, ready, "Timed out waiting for the NLP Spark query.")
            stages.start("event-time", sbt + [f"runMain reviewlens.streaming.EventTimeStream {topic} mongodb"])

            def queries_ready():
                stages.alive(checks)
                return all(marker in stages.text(name) for name, marker in checks.items())

            wait_for(queries_ready, max(0, ready - (time.monotonic() - began)),
                     "Timed out waiting for both Spark queries.")
            stages.note("spark readiness", "both queries started", began)
            ensure_no_historical_run()
            assert_no_collisions(db, reviews, windows)
            require(window_fingerprints(db) == previous_windows and kafka_end(env, topic) == 0,
                    "Historical windows or the Kafka topic changed before replay.")
            require_safe_publisher()
            stages.alive(checks)
            stages.start("producer", [sys.executable, "-u", "producer/producer.py", "--limit", "60"])
            stages.finish("producer", timeout(env, "PRODUCER", 180), watch=checks)
            expected_end = ack_end(stages.text("producer"))
            require(kafka_end(env, topic) == expected_end, "Kafka end offset differs from producer acknowledgments.")

            def drained():
                stages.alive(checks)
                ends = [committed_end(cp, topic) for cp in (nlp_cp, event_cp)]
                require(all(end <= expected_end for end in ends), "A consumer read beyond the approved replay.")
                return all(end == expected_end for end in ends)

            began = time.monotonic()
            wait_for(drained, drain, "Both Spark checkpoints did not commit the full replay.", delay=3)
            stages.note("spark drain", "both checkpoints committed offset 60", began)
            stages.stop(list(checks), success=True)
            require(kafka_end(env, topic) == expected_end, "Unexpected Kafka records arrived during drain.")
            began = time.monotonic()
            verify_ingestion(db, reviews, windows, previous_windows)
            stages.note("ingestion verification", "passed", began)
            for stage, (entry, setting, groups) in SCOPES.items():
                ensure_no_historical_run()
                require_safe_publisher()
                previous = gridfs_inventory(db, groups)
                stages.start(stage, sbt + [f"runMain reviewlens.analytics.{entry}"])
                stages.finish(stage, timeout(env, "ANALYTICS", 1800))
                began = time.monotonic()
                verify_gridfs(db, Path(env[setting]), groups, previous)
                stages.note(f"{stage} publication", "verified new GridFS content", began)
            ensure_no_historical_run()
            env["SPARKSQL_EXPECTED_SNAPSHOT_ID"] = published_snapshot_id(stages.text("spark-sql"))
            stages.start("snapshot-verification", sbt + ["runMain reviewlens.llm.VerifySparkSqlSnapshot"])
            stages.finish("snapshot-verification", timeout(env, "ANALYTICS", 1800))
            if skip_llm:
                stages.note("reporting", "skipped by --skip-llm", time.monotonic())
            else:
                ensure_no_historical_run()
                env["LLM_MIN_NEW_FEEDBACK"] = "100"
                stages.start("reporting", sbt + ["runMain reviewlens.llm.LlmReportJob --once"])
                stages.finish("reporting", timeout(env, "LLM", 2700))
                print(f"Reporting outcome: {llm_outcome(stages.text('reporting'))}.", flush=True)
            require(window_fingerprints(db, windows) == previous_windows,
                    "A non-demo window changed after analytics or reporting.")
        finally:
            handlers = {sig: signal.signal(sig, signal.SIG_IGN) for sig in (signal.SIGINT, signal.SIGTERM)}
            try:
                stages.stop(list(stages.active))
            finally:
                for sig, handler in handlers.items():
                    signal.signal(sig, handler)


def run(args):
    env = environment()
    historical = {row["review_id"] for row in read_jsonl(Path("data/processed/reviews_selected.jsonl").read_bytes())}
    catalog = read_jsonl(Path(env["PRODUCTS_DATA_PATH"]).read_bytes())
    inputs = {}
    seen_ids = set()
    for mode in ((args.mode,) if args.mode else DATASETS):
        source = Path(f"data/demo/{mode}_reviews.jsonl").read_bytes()
        reviews, windows = validate_dataset(mode, source, catalog, historical)
        require(not seen_ids.intersection(reviews), "A review ID is shared by multiple demo datasets.")
        seen_ids.update(reviews)
        inputs[mode] = source, reviews, windows
        print(f"Dataset verified: {mode}, {DATASETS[mode][0]}, 60 unique reviews, two windows.", flush=True)
    failures = []

    def check(label, func):
        try:
            result = func()
            print(f"{label}: passed", flush=True)
            return result
        except Exception as error:
            reason = str(error) if type(error) is DemoError else type(error).__name__
            failures.append(label)
            print(f"{label}: {reason}", file=sys.stderr, flush=True)

    sbt = check("Java, sbt and Docker Compose", lambda: runtime(env))
    check("Docker daemon", lambda: require(command(["docker", "info"], env).returncode == 0,
                                           "Docker daemon is unavailable."))
    check("Kafka connection or local startup configuration", lambda: kafka_preflight(env))
    check("NLP assets", lambda: model_assets(env))
    check("Local writer locks", check_writer_locks)
    check("GridFS publisher integration", require_safe_publisher)
    check("Stage timeouts", lambda: [
        timeout(env, name, default) for name, default in
        (("READY", 900), ("DRAIN", 1800), ("KAFKA", 90), ("PRODUCER", 180), ("ANALYTICS", 1800), ("LLM", 2700))])
    if not args.skip_llm:
        check("Reporting policy and Ollama", lambda: llm_preflight(env))
    with MongoClient(env["MONGODB_URI"], serverSelectionTimeoutMS=8000, connectTimeoutMS=5000,
                     socketTimeoutMS=30_000) as client:
        db = client.reviewlens
        check("Atlas production baseline", lambda: verify_atlas_target(db, historical))
        for mode, (_, reviews, windows) in inputs.items():
            check(f"Atlas exclusions ({mode})", lambda: assert_no_collisions(db, reviews, windows))
        require(not failures, "Preflight blocked: " + ", ".join(failures))
        if args.check:
            print("Read-only preflight passed. Kafka was not started and no pipeline stages ran.")
        else:
            source, reviews, windows = inputs[args.mode]
            run_live(env, sbt, source, reviews, windows, db, args.skip_llm)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=DATASETS, nargs="?")
    parser.add_argument("--check", action="store_true", help="read-only preflight, with no topic or job creation")
    parser.add_argument("--skip-llm", action="store_true")
    args = parser.parse_args()
    if args.mode is None and not args.check:
        parser.error("select demo, discussion or backup for a live run")
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    try:
        run(args)
    except KeyboardInterrupt:
        print("Interrupted. Preserve the run logs and checkpoints. Do not replay a partial dataset.", file=sys.stderr)
        return 130
    except Exception as error:
        reason = str(error) if isinstance(error, DemoError) else f"Demo failed ({type(error).__name__})."
        print(reason, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
