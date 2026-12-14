"""Offline regression tests for the demo runner. No services or jobs are started."""

from contextlib import ExitStack
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import demo_runner as demo


def fixture(mode="demo"):
    asin, counts = demo.DATASETS[mode]
    rows = []
    for start, count in zip(demo.WINDOW_STARTS, counts):
        ms = int((demo.datetime.fromisoformat(start.replace("Z", "+00:00")) - demo.EPOCH).total_seconds() * 1000)
        for n in range(count):
            rows.append(dict(review_id=f"{len(rows):064x}", asin=asin, parent_asin=asin, user_id="fixture",
                             rating=1 + n % 5, title="", text="A fixture review.",
                             timestamp=ms+n, review_datetime=demo.utc(ms+n), helpful_vote=None,
                             verified_purchase=True))
    catalog = [{"parent_asin": x} for x in [asin, *map(str, range(49))]]
    return rows, catalog


def jsonl(rows):
    return ("\n".join(map(json.dumps, rows)) + "\n").encode()


def acknowledgments():
    return "\n".join(f"Sent review {i + 1} | Partition: 0 | Offset: {i}" for i in range(60))


class ValidationTests(unittest.TestCase):
    def test_kafka_options_are_supported_by_installed_clients(self):
        options = demo.kafka_options({"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"})
        for client in (demo.KafkaAdminClient, demo.KafkaConsumer):
            with self.subTest(client=client.__name__):
                self.assertLessEqual(options.keys(), client.DEFAULT_CONFIG.keys())

    def test_kafka_preflight_reports_configuration_failure(self):
        env = {"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"}
        with patch.object(demo, "KafkaAdminClient", side_effect=demo.KafkaConfigurationError("Unrecognized configs")):
            with self.assertRaisesRegex(demo.DemoError, "Kafka readiness configuration error: .*Unrecognized configs"):
                demo.kafka_preflight(env)

    def test_kafka_readiness_allows_connection_timeout(self):
        env = {"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092"}
        with patch.object(demo, "KafkaAdminClient", side_effect=demo.KafkaTimeoutError):
            self.assertFalse(demo.kafka_ready(env))

    def test_all_approved_modes(self):
        for name, (_, counts) in demo.DATASETS.items():
            with self.subTest(mode=name):
                rows, catalog = fixture(name)
                reviews, windows = demo.validate_dataset(name, jsonl(rows), catalog, set())
                self.assertEqual(len(reviews), 60)
                self.assertEqual(tuple(w["review_count"] for w in windows.values()), counts)
                for w in windows.values():
                    self.assertEqual(w["review_count"], sum(w[f"rating_{i}_count"] for i in range(1, 6)))
        # Independently confirmed from the unchanged Spark identity format.
        self.assertEqual(demo.window_for(rows[0])[1]["window_start"], "2023-03-24T00:00:00.000Z")

    def test_invalid_dataset_is_rejected(self):
        rows, catalog = fixture()
        cases = [
            rows[:-1], list(reversed(rows)), [*rows[:-1], rows[0]],
            [dict(rows[0], rating=True), *rows[1:]],
            [dict(rows[0], timestamp=0), *rows[1:]],
            [dict(rows[0], title=" bad "), *rows[1:]],
            [dict(rows[0], extra=1), *rows[1:]],
        ]
        for invalid in cases:
            with self.subTest(first=invalid[0]), self.assertRaises(demo.DemoError):
                demo.validate_dataset("demo", jsonl(invalid), catalog, set())
        with self.assertRaises(demo.DemoError):
            demo.validate_dataset("demo", jsonl(rows), catalog, {rows[0]["review_id"]})

    def test_collision_check_covers_feedback_and_boundaries(self):
        rows, catalog = fixture()
        reviews, windows = demo.validate_dataset("demo", jsonl(rows), catalog, set())
        db = Mock()
        db.__getitem__ = Mock()
        collections = {name: Mock() for name in ("reviews", "feedback")}
        for collection in collections.values():
            collection.find_one.return_value = None
        db.__getitem__.side_effect = collections.__getitem__
        db.review_windows.find_one.return_value = None
        demo.assert_no_collisions(db, reviews, windows)
        selector = db.review_windows.find_one.call_args.args[0]["$or"]
        self.assertEqual(set(selector[0]["window_id"]["$in"]), set(windows))
        self.assertEqual(len(selector[1:]), 2)
        collections["feedback"].find_one.return_value = {"_id": 1}
        with self.assertRaises(demo.DemoError):
            demo.assert_no_collisions(db, reviews, windows)
        collections["feedback"].find_one.return_value = None
        db.review_windows.find_one.return_value = {"_id": 1}
        with self.assertRaises(demo.DemoError):
            demo.assert_no_collisions(db, reviews, windows)

    def test_final_ingestion_checks_real_feedback_field_and_exact_ratings(self):
        rows, catalog = fixture()
        reviews, windows = demo.validate_dataset("demo", jsonl(rows), catalog, set())
        db = Mock()
        db.reviews.find.return_value = [dict(r, extraction_status="classified", t5_status="feature_scored",
                                            fallback_status="not_run") for r in rows]
        db.feedback.find.return_value = [dict(r, feedback_id=r["review_id"], extraction_status="classified",
                                              feedback_type="feature") for r in rows]
        stored_windows = [dict(w, window_id=k) for k, w in windows.items()]
        db.review_windows.find.return_value = stored_windows
        with patch.object(demo, "window_fingerprints", return_value={"historical": "fingerprint"}):
            demo.verify_ingestion(db, reviews, windows, {"historical": "fingerprint"})
            with self.assertRaisesRegex(demo.DemoError, "non-demo window changed"):
                demo.verify_ingestion(db, reviews, windows, {})
            stored_windows[0]["rating_5_count"] += 1
            with self.assertRaisesRegex(demo.DemoError, "rating counts"):
                demo.verify_ingestion(db, reviews, windows, {"historical": "fingerprint"})

    def test_checkpoint_requires_committed_batches(self):
        with tempfile.TemporaryDirectory() as tmp:
            cp = Path(tmp)
            for directory in ("sources/0", "offsets", "commits"):
                (cp / directory).mkdir(parents=True)
            (cp / "metadata").write_text('{"id":"query"}')
            (cp / "sources/0/0").write_text('\0v1\n{"demo-topic":{"0":0}}\n')
            (cp / "offsets/0").write_text('v1\n{}\n{"demo-topic":{"0":60}}\n')
            self.assertEqual(demo.committed_end(cp, "demo-topic"), 0)
            (cp / "commits/0").write_text("v1\n{}\n")
            self.assertEqual(demo.committed_end(cp, "demo-topic"), 60)
            with self.assertRaises(demo.DemoError):
                demo.committed_end(cp, "another-topic")

    def test_acknowledgments_and_reporting_summary(self):
        self.assertEqual(demo.ack_end(acknowledgments()), 60)
        with self.assertRaises(demo.DemoError):
            demo.ack_end(acknowledgments().replace("Offset: 17", "Offset: 18"))
        info = "already_processed=48 insufficient_new_feedback=2 failed_or_deferred=0 pending_persistence=0 remaining_in_sweep=0"
        self.assertIn("eligibility", demo.llm_outcome(f"Reporting pass status=complete committed=0 {info}"))
        self.assertIn("generated", demo.llm_outcome(f"Reporting pass status=complete committed=1 {info}"))
        with self.assertRaises(demo.DemoError):
            demo.llm_outcome(f"Reporting pass status=incomplete committed=0 {info}")

    def test_gridfs_publisher_requires_upload_before_scoped_cleanup(self):
        current = (demo.MAIN_SOURCE / "analytics/GridFSAnalyticsWriter.scala").read_text()
        with tempfile.TemporaryDirectory() as tmp, patch.object(demo, "MAIN_SOURCE", Path(tmp)):
            root = Path(tmp) / "analytics"
            root.mkdir()
            for entry, _, _ in demo.SCOPES.values():
                (root / f"{entry}.scala").write_text("GridFSAnalyticsWriter.uploadCsvDirectory")
            with self.assertRaisesRegex(demo.DemoError, "must be integrated"):
                demo.require_safe_publisher()
            writer = root / "GridFSAnalyticsWriter.scala"
            writer.write_text(current)
            demo.require_safe_publisher()
            for unsafe in ("bucket.delete(prior)\n" + current,
                           current.replace('"metadata.analytics_name"', '"filename"'),
                           current.replace("bucket.delete(id)", "bucket.delete(prior)")):
                writer.write_text(unsafe)
                with self.assertRaisesRegex(demo.DemoError, "upload before scoped cleanup"):
                    demo.require_safe_publisher()

    def test_gridfs_verifies_fresh_file_inventory_and_bytes(self):
        db = Mock()
        db.__getitem__ = Mock()
        docs = db.__getitem__.return_value
        docs.find.return_value = [{"_id": "new", "metadata": {"relative_path": "scope/part.csv"}}]
        with tempfile.TemporaryDirectory() as tmp, patch.object(demo, "GridFSBucket") as bucket:
            root = Path(tmp)
            (root / "part.csv").write_bytes(b"rating,count\n5,60\n")
            open_download = bucket.return_value.open_download_stream
            open_download.return_value = io.BytesIO(b"rating,count\n5,60\n")
            demo.verify_gridfs(db, root, {"scope": "."}, {"old"})
            self.assertEqual(docs.find.call_args.args[0]["_id"], {"$nin": ["old"]})
            open_download.return_value = io.BytesIO(b"incorrect")
            with self.assertRaisesRegex(demo.DemoError, "content differs"):
                demo.verify_gridfs(db, root, {"scope": "."}, {"old"})

    def test_stage_runner_redacts_uri(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            secret = "mongodb+srv://example:secret@example.mongodb.net"
            stages = demo.Stages(path, {"MONGODB_URI": secret})
            stages.start("mock-child", [sys.executable, "-c", "import os; print(os.environ['MONGODB_URI'])"])
            stages.finish("mock-child", 10)
            self.assertEqual(stages.text("mock-child").strip(), "<redacted>")


class SnapshotLogTests(unittest.TestCase):
    snapshot = "bce36c27-d43f-43e9-903b-93dd6cf248e2"
    plain = f"Spark SQL GridFS snapshot published: {snapshot}\n"
    prefixed = "[info] " + plain
    malformed = prefixed.replace(snapshot, "wrong-id")
    cases = (
        ("unprefixed", "[info] running analytics\n" + plain, True),
        ("prefixed", prefixed, True),
        ("missing", "[info] running analytics\n", False),
        ("malformed", malformed, False),
        ("duplicate", plain + prefixed, False),
        ("valid and malformed", plain + malformed, False),
        ("valid and empty ID", plain + prefixed.replace(snapshot, ""), False),
    )

    def test_demo_snapshot_log(self):
        for name, log, valid in self.cases:
            with self.subTest(name=name):
                if valid:
                    self.assertEqual(demo.published_snapshot_id(log), self.snapshot)
                else:
                    with self.assertRaisesRegex(demo.DemoError, "exactly one valid"):
                        demo.published_snapshot_id(log)

    def test_historical_snapshot_log(self):
        script = Path(__file__).with_name("run-historical.sh").read_text()
        # Stub the entry points and run only the verification/reporting tail.
        marker = "\nrun_stage analytics "
        tail = script[script.index(marker):]
        stub = """
set -euo pipefail
run=$1
die() { echo "$*" >&2; exit 1; }
run_stage() {
    case "$1" in
        snapshot-verification|reporting)
            /bin/bash -c 'printf "%s %s\\n" "$1" "$SPARKSQL_EXPECTED_SNAPSHOT_ID"' stage "$1";;
    esac
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            for name, log, valid in self.cases:
                with self.subTest(name=name):
                    (Path(tmp) / "analytics.log").write_text(log)
                    result = subprocess.run(["/bin/bash", "-c", stub + tail, "test", tmp],
                                            capture_output=True, text=True, timeout=5)
                    if valid:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout.splitlines()[:2],
                                         [f"{stage} {self.snapshot}" for stage in ("snapshot-verification", "reporting")])
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("exactly one valid", result.stderr)
                        self.assertEqual(result.stdout, "")


class OrchestrationTests(unittest.TestCase):
    def exercise(self, failed_consumer=False, skip_llm=True, stalled_commit=False, invalid_snapshot=False):
        rows, catalog = fixture()
        source = jsonl(rows)
        reviews, windows = demo.validate_dataset("demo", source, catalog, set())
        actions = []
        snapshot = "12345678-abcd-4321-8765-0123456789ab"
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp) / "runs"
            stack.enter_context(patch.object(demo, "RUN_ROOT", root))
            mocks = {}
            for name in ("start_kafka", "assert_no_collisions", "window_fingerprints", "kafka_end",
                         "ensure_no_historical_run", "require_safe_publisher", "verify_ingestion",
                         "verify_gridfs", "gridfs_inventory", "committed_end", "llm_outcome"):
                mocks[name] = stack.enter_context(patch.object(demo, name))
            mocks["window_fingerprints"].return_value = {"old": "fingerprint"}
            mocks["kafka_end"].side_effect = [0, 60, 60]
            def committed(cp, _):
                actions.append(("commit", cp.name))
                return 59 if stalled_commit and cp.name == "event-time-checkpoint" else 60

            mocks["committed_end"].side_effect = committed
            mocks["gridfs_inventory"].return_value = set()
            mocks["verify_ingestion"].side_effect = lambda *_: actions.append(("verified", "ingestion"))
            mocks["verify_gridfs"].side_effect = lambda _, path, groups, before: actions.append(("published", path.name))
            mocks["llm_outcome"].return_value = "skipped by reporting eligibility"

            class FakeStages:
                def __init__(self, root, env):
                    self.env, self.active = env, {}
                    self.root = root

                def start(self, name, argv):
                    actions.append(("start", name))
                    self.active[name] = None
                    if name == "producer":
                        assert self.env["PRODUCER_REVIEWS_PER_SECOND"] == "3"
                        assert Path(self.env["PRODUCER_DATA_PATH"]).read_bytes() == source
                        assert self.env["REVIEWLENS_NLP_MONGO_CHECKPOINT"] != self.env["EVENT_TIME_CHECKPOINT"]
                        assert self.env["EVENT_TIME_STARTING_OFFSETS"] == "earliest"
                        assert argv[-2:] == ["--limit", "60"]
                    if name in ("snapshot-verification", "reporting"):
                        assert self.env["SPARKSQL_EXPECTED_SNAPSHOT_ID"] == snapshot
                    if name == "reporting":
                        assert self.env["LLM_MIN_NEW_FEEDBACK"] == "100"

                def text(self, name):
                    return {"nlp": "Integrated NLP MongoDB stream started!",
                            "event-time": "Streaming query started:",
                            "spark-sql": f"[info] Spark SQL GridFS snapshot published: {snapshot}\n",
                            "producer": acknowledgments(), "reporting": ""}[name]

                def alive(self, names):
                    if failed_consumer and "event-time" in self.active:
                        raise demo.DemoError("event-time exited unexpectedly.")

                def finish(self, name, seconds, watch=()):
                    self.active.pop(name)
                    if name == "snapshot-verification":
                        demo.require(not invalid_snapshot, "snapshot-verification failed")
                        actions.append(("verified", "snapshot"))

                def stop(self, names, success=False):
                    for name in names:
                        actions.append(("stopped", name))
                        self.active.pop(name)

                def note(self, *args):
                    pass

            stack.enter_context(patch.object(demo, "Stages", FakeStages))
            if stalled_commit:
                def check_once(test, seconds, failure, **_):
                    demo.require(test(), failure)

                stack.enter_context(patch.object(demo, "wait_for", check_once))
            if failed_consumer or stalled_commit:
                error = "event-time exited" if failed_consumer else "did not commit"
                with self.assertRaisesRegex(demo.DemoError, error):
                    demo.run_live({}, ["sbt"], source, reviews, windows, Mock(), skip_llm)
                mocks["verify_ingestion"].assert_not_called()
            elif invalid_snapshot:
                with self.assertRaisesRegex(demo.DemoError, "snapshot-verification failed"):
                    demo.run_live({}, ["sbt"], source, reviews, windows, Mock(), skip_llm)
            else:
                demo.run_live({}, ["sbt"], source, reviews, windows, Mock(), skip_llm)
            self.assertFalse((root / "active.lock").exists())
        return actions

    def test_full_path_with_reporting_and_skip(self):
        for skip in (False, True):
            actions = self.exercise(skip_llm=skip)
            self.assertLess(actions.index(("start", "event-time")), actions.index(("start", "producer")))
            for checkpoint in ("nlp-checkpoint", "event-time-checkpoint"):
                self.assertLess(actions.index(("commit", checkpoint)), actions.index(("verified", "ingestion")))
            self.assertLess(actions.index(("verified", "ingestion")), actions.index(("start", "cms")))
            self.assertLess(actions.index(("published", "cms")), actions.index(("start", "hll")))
            self.assertLess(actions.index(("published", "hll")), actions.index(("start", "spark-sql")))
            self.assertLess(actions.index(("published", "spark-sql")), actions.index(("verified", "snapshot")))
            if skip:
                self.assertNotIn(("start", "reporting"), actions)
            else:
                self.assertLess(actions.index(("verified", "snapshot")), actions.index(("start", "reporting")))

    def test_failed_snapshot_verification_blocks_reporting(self):
        actions = self.exercise(skip_llm=False, invalid_snapshot=True)
        self.assertIn(("start", "snapshot-verification"), actions)
        self.assertNotIn(("start", "reporting"), actions)

    def test_early_consumer_failure_never_replays(self):
        actions = self.exercise(failed_consumer=True)
        self.assertNotIn(("start", "producer"), actions)
        self.assertNotIn(("start", "cms"), actions)
        self.assertIn(("stopped", "nlp"), actions)
        self.assertIn(("stopped", "event-time"), actions)

    def test_uncommitted_event_time_offset_blocks_analytics(self):
        actions = self.exercise(stalled_commit=True)
        self.assertIn(("start", "producer"), actions)
        self.assertIn(("commit", "event-time-checkpoint"), actions)
        self.assertNotIn(("verified", "ingestion"), actions)
        self.assertNotIn(("start", "cms"), actions)


if __name__ == "__main__":
    unittest.main()
