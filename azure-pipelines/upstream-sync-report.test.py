"""Prove question extraction and opaque transfer before ephemeral worker cleanup."""
import base64
import contextlib
import hashlib
import importlib.util
import io
import json
import sqlite3
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent


class ReportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="t3-worker-report-")
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.db = self.work / "t3-home/userdata/statev2.sqlite"
        self.db.parent.mkdir(parents=True)
        migration = (ROOT.parent / "apps/server/src/persistence/Migrations/055_OrchestrationV2.ts").read_text()
        self.connection = sqlite3.connect(self.db)
        self.addCleanup(self.connection.close)
        for table in ("runtime_requests", "turn_items"):
            sql = "CREATE TABLE orchestration_v2_projection_" + table
            self.connection.execute(sql + migration.split(sql, 1)[1].split("`", 1)[0])
        (self.work / "turn.json").write_text(json.dumps({
            "threadId": "worker", "runId": "run", "status": "waiting", "reply": None,
        }))

    def question(self, request="current", thread="worker", run="run", status="pending", text=None):
        question = {"id": "choice", "header": "Decision", "question": text or "Keep both labels?",
                    "options": [{"label": "Keep both", "description": "Preserves both behaviours"}]}
        payload = {"requestId": request, "questions": [question], "questionAnswer": {"secret": "never-export"}}
        self.connection.execute("""INSERT INTO orchestration_v2_projection_runtime_requests
            (runtime_request_id, thread_id, node_id, kind, status, created_at, payload_json)
            VALUES (?, ?, 'node', 'user_input', ?, 'now', '{}')""", (request, thread, status))
        self.connection.execute("""INSERT INTO orchestration_v2_projection_turn_items
            (turn_item_id, thread_id, run_id, node_id, ordinal, type, status, updated_at, payload_json)
            VALUES (?, ?, ?, 'node', 1, 'user_input_request', 'waiting', 'now', ?)""",
            (request, thread, run, json.dumps(payload)))
        self.connection.commit()
        return question

    def extract(self):
        script = (ROOT / "upstream-sync-guest.sh").read_text().split("<<'PYREPORT'", 1)[1]
        script = script.split("\n", 1)[1].split("\nPYREPORT", 1)[0]
        result = subprocess.run(["python3", "-", str(self.work)], input=script, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("##vso[", result.stderr)
        return json.loads(result.stdout)

    def test_capture_preserves_visible_options_and_selection_flags(self):
        question = self.question()
        question.update(multiSelect=True, allowCustomAnswer=True, required=False, initialAnswer="Existing preference")
        question["options"][0].update(value="keep-existing", preview="Existing settings remain unchanged.")
        payload = {"requestId": "current", "questions": [question]}
        self.connection.execute("UPDATE orchestration_v2_projection_turn_items SET payload_json=?", (json.dumps(payload),))
        self.connection.commit()
        self.assertEqual(self.extract()["questions"], [{"requestId": "current", "questions": [question]}])

    def test_null_reply_preserves_current_pending_question_without_answers(self):
        question = self.question(text="Polski: żółć\n##vso[task.setvariable variable=unsafe]yes")
        self.question("answered", status="resolved")
        self.question("old-run", run="old")
        self.question("other-worker", thread="other")
        report = self.extract()
        self.assertIsNone(report["reply"])
        self.assertEqual(report["questions"], [{"requestId": "current", "questions": [question]}])
        self.assertNotIn("never-export", json.dumps(report))
        self.assertNotIn("captureError", report)

    def test_missing_database_and_oversized_questions_are_explicit(self):
        self.question(text="Long question " * 3000)
        self.assertIn("captureError", self.extract())
        self.connection.close()
        self.db.unlink()
        self.assertIn("captureError", self.extract())
        self.assertFalse(self.db.exists())

    def test_waiting_without_question_is_explicit(self):
        self.assertIn("no pending question", self.extract()["captureError"])

    def test_formatter_failure_survives_report_without_private_log_text(self):
        failure = {"stage": "install-formatter", "cause": "command-failed", "exitCode": 42,
                   "stderr": "private token ##vso[task.complete result=Succeeded]"}
        marker = self.work / "format-failure.json"
        marker.write_text(json.dumps(failure))
        report = self.extract()
        self.assertEqual(report["formattingFailure"],
                         {key: failure[key] for key in ("stage", "cause", "exitCode")})
        self.assertNotIn("private token", json.dumps(report))
        marker.write_text(json.dumps({"stage": "format-files", "cause": "operation-incomplete"}))
        self.assertEqual(self.extract()["formattingFailure"]["cause"], "operation-incomplete")
        self.question(text="Long question " * 3000)
        self.assertEqual(self.extract()["formattingFailure"]["stage"], "format-files")

    def test_catalog_diagnostic_survives_teardown_and_oversized_question(self):
        detail = {"path": "apps/web/src/i18n/translations/en.json",
                  "reason": "json-syntax", "sha256": "a" * 64, "line": 12, "column": 3}
        failure = {"stage": "read-catalogs", "cause": "invalid-data", "catalog": detail}
        (self.work / "format-failure.json").write_text(json.dumps(failure))
        self.question(text="Long question " * 3000)
        report = self.extract()
        self.assertEqual(report["formattingFailure"], failure)
        with tempfile.TemporaryDirectory(prefix="t3-durable-report-") as durable:
            saved = Path(durable) / "worker-report.json"
            saved.write_text(json.dumps(report))
            self.connection.close()
            shutil.rmtree(self.work)
            self.assertEqual(json.loads(saved.read_text())["formattingFailure"], failure)

    def test_catalog_report_rejects_untrusted_fields(self):
        detail = {"path": "apps/mobile/src/i18n/translations/zh.json",
                  "reason": "duplicate-key", "sha256": "a" * 64}
        marker = self.work / "format-failure.json"
        for field, value in (("path", "../private.json"), ("path", "apps/web/src/i18n/translations/../../secret.json"),
                             ("path", "##vso[unsafe]"), ("reason", "private translation"),
                             ("sha256", "not a digest")):
            with self.subTest(field=field, value=value):
                marker.write_text(json.dumps({"stage": "read-catalogs", "cause": "invalid-data",
                                              "catalog": {**detail, field: value}}))
                self.assertNotIn("catalog", self.extract()["formattingFailure"])
        marker.write_text(json.dumps({"stage": "read-catalogs", "cause": "invalid-data",
                                      "catalog": {**detail, "line": -1, "column": True,
                                                  "raw": "private ##vso[unsafe]"}}))
        self.assertEqual(self.extract()["formattingFailure"]["catalog"], detail)

    def test_untrusted_formatter_diagnostic_is_bounded_and_allowlisted(self):
        marker = self.work / "format-failure.json"
        for value in ("x" * 1026, "[]", json.dumps({"stage": "##vso[evil]", "cause": "command-failed"}),
                      json.dumps({"stage": "install-formatter", "cause": "private token"})):
            with self.subTest(value=value[:60]):
                marker.write_text(value)
                self.assertNotIn("formattingFailure", self.extract())

    def test_report_transfer_keeps_raw_text_out_of_azure_logs(self):
        question = self.question(text="żółć\n##vso[task.complete result=Succeeded]" * 60)
        payload = json.dumps(self.extract()).encode()
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        marker = self.work / "workspace-requested"
        marker.touch()
        class Pilot:
            directory = self.work
            name = "t3-upstream-42-1"
            guest_workspace_requested = marker
            def run(_self, suffix, script, seconds, parameters, *, observation_seconds):
                self.assertEqual(seconds, 20)
                self.assertEqual(observation_seconds, 120)
                if suffix == "report":
                    return {"output": f"T3_REPORT_OK {hashlib.sha256(payload).hexdigest()} {len(payload)}"}
                offset = int(parameters["T3_SYNC_PART"]) * vm.CHUNK
                return {"output": base64.b64encode(payload[offset:offset + 2800]).decode(),
                        "error": base64.b64encode(payload[offset + 2800:offset + vm.CHUNK]).decode()}
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            vm.collect_report(Pilot(), "guest")
        self.assertNotIn("##vso[", output.getvalue())
        self.assertEqual(json.loads((self.work / "worker-report.json").read_text())["questions"][0]["questions"], [question])

    def test_report_observation_allows_arm_handoff_without_resubmitting(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        for ready_after in (64, 1000):
            with self.subTest(ready_after=ready_after):
                with patch.object(vm.subprocess, "check_output", return_value="test"):
                    pilot = vm.Pilot(self.work, "t3-upstream-42-1")
                pilot.guest_workspace_requested.touch()
                clock, calls = [0], []
                def sleep(seconds):
                    clock[0] += seconds
                def api(path, method="GET", body=None, **kwargs):
                    calls.append(method)
                    if method == "PUT":
                        self.assertEqual(body["properties"]["timeoutInSeconds"], 20)
                    if method == "GET":
                        view = {"executionState": "Running"}
                        if clock[0] >= ready_after:
                            view = {"executionState": "Succeeded", "exitCode": 0, "output": "T3_REPORT_NONE"}
                        return {"properties": {"instanceView": view}}
                    return {}
                with (patch.object(pilot, "api", side_effect=api),
                      patch.object(vm.time, "monotonic", side_effect=lambda: clock[0]),
                      patch.object(vm.time, "sleep", side_effect=sleep)):
                    if ready_after == 64:
                        vm.collect_report(pilot, "read-only report")
                        self.assertEqual(clock[0], 64)
                    else:
                        with self.assertRaisesRegex(RuntimeError, "Timed out waiting for pilot command report"):
                            vm.collect_report(pilot, "read-only report")
                        self.assertEqual(clock[0], 120)
                self.assertEqual(calls.count("PUT"), 1)
                self.assertEqual(calls[-1], "DELETE")
                self.assertIn("t3-upstream-42-1-report", pilot.commands.read_text())

    def test_transfer_failure_preserves_both_safe_causes_before_cleanup(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        marker = self.work / "workspace-requested"
        marker.touch()
        class Pilot:
            directory = self.work
            name = "t3-upstream-42-1"
            guest_workspace_requested = marker
            def run(_self, suffix, *args, **kwargs):
                if suffix == "repair":
                    raise RuntimeError("Pilot command repair ended with Failed: untrusted\n##vso[task.complete result=Succeeded]")
                raise RuntimeError("Timed out waiting for pilot command report.")
        output = io.StringIO()
        with contextlib.redirect_stdout(output), self.assertRaises(RuntimeError) as failure:
            vm.repair_and_collect(Pilot(), "guest", {}, "download", "repair")
        report = json.loads((self.work / "worker-report.json").read_text())
        self.assertEqual(report["hostFailure"]["stage"], "report-transfer")
        self.assertEqual(report["hostFailure"]["cause"], "Timed out waiting for pilot command report.")
        self.assertIn("repair ended with Failed", report["hostFailure"]["repairCause"])
        self.assertIn("Earlier repair failure", str(failure.exception))
        for text in (str(failure.exception), output.getvalue(), json.dumps(report)):
            self.assertNotIn("##vso[", text)
            self.assertNotIn("untrusted", text)
        self.assertEqual(vm.safe_failure(RuntimeError("secret\n##vso[unsafe]")),
                         "Host operation failed without a recognized safe diagnostic.")

    def test_successful_report_collection_preserves_original_repair_failure(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        marker = self.work / "workspace-requested"
        marker.touch()
        original = RuntimeError("Pilot command repair ended with Failed: needs input.")
        class Pilot:
            directory = self.work
            name = "t3-upstream-42-1"
            guest_workspace_requested = marker
            def run(_self, suffix, *args, **kwargs):
                if suffix == "repair":
                    raise original
                return {"output": "T3_REPORT_NONE"}
        with self.assertRaises(RuntimeError) as failure:
            vm.repair_and_collect(Pilot(), "guest", {}, "download", "repair")
        self.assertIs(failure.exception, original)
        self.assertIn("No worker report", json.loads((self.work / "worker-report.json").read_text())["captureError"])

    def test_candidate_validation_cause_survives_report_timeout(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        marker = self.work / "workspace-requested"
        marker.touch()
        class Pilot:
            directory = self.work
            name = "t3-upstream-42-1"
            guest_workspace_requested = marker
            def run(_self, suffix, *args, **kwargs):
                if suffix == "repair":
                    return {"output": "T3_TURN worker run\ninvalid metadata"}
                raise RuntimeError("Timed out waiting for pilot command report.")
        with self.assertRaisesRegex(RuntimeError, "Earlier repair failure: The pilot did not return candidate metadata"):
            vm.repair_and_collect(Pilot(), "guest", {}, "download", "repair")
        report = json.loads((self.work / "worker-report.json").read_text())
        self.assertEqual(report["hostFailure"]["repairCause"], "The pilot did not return candidate metadata.")

    def test_candidate_transfer_accepts_measured_locale_size_and_rejects_over_limit(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        payload = bytes(range(256)) * 2300
        class Pilot:
            directory = self.work
            name = "t3-upstream-42-1"
            calls = 0
            def run(_self, suffix, script, seconds, parameters, **kwargs):
                _self.calls += 1
                offset = int(parameters["T3_SYNC_PART"]) * vm.CHUNK
                return {"output": base64.b64encode(payload[offset:offset + 2800]).decode(),
                        "error": base64.b64encode(payload[offset + 2800:offset + vm.CHUNK]).decode()}
        pilot = Pilot()
        view = {"output": f"T3_TURN worker run\nT3_REPAIR_OK {'a' * 40} {hashlib.sha256(payload).hexdigest()} {len(payload)}"}
        vm.collect(pilot, "guest", view, "repair")
        self.assertEqual((self.work / "repaired.pack").read_bytes(), payload)
        self.assertEqual(pilot.calls, (len(payload) + vm.CHUNK - 1) // vm.CHUNK)
        self.assertGreater(pilot.calls, 100)
        view["output"] = f"T3_TURN worker run\nT3_REPAIR_OK {'a' * 40} {'b' * 64} {1024 * 1024 + 1}"
        with self.assertRaisesRegex(RuntimeError, "pack limit"):
            vm.collect(pilot, "guest", view, "repair")

    def test_candidate_read_observes_arm_handoff_without_resubmission_or_budget_extension(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        for chunks, ready_after, delete_delay, elapsed, submissions, succeeds in (
            (1, 64, 0, 64, 1, True),
            (1, 1000, 0, 120, 1, False),
            (11, 116, 0, 1200, 11, False),
            (1, 0, 1200, 1200, 1, False),
        ):
            with self.subTest(chunks=chunks, ready_after=ready_after, delete_delay=delete_delay):
                for filename in ("repaired.pack", "repaired.commit"):
                    (self.work / filename).unlink(missing_ok=True)
                with patch.object(vm.subprocess, "check_output", return_value="test"):
                    pilot = vm.Pilot(self.work, "t3-upstream-42-1")
                clock, submitted, calls = [0], [0], []
                payload = b"x" * (chunks * vm.CHUNK)
                view = {"output": f"T3_TURN worker run\nT3_REPAIR_OK {'a' * 40} {hashlib.sha256(payload).hexdigest()} {len(payload)}"}
                def sleep(seconds):
                    clock[0] += seconds
                def api(path, method="GET", body=None, **kwargs):
                    calls.append(method)
                    if method == "PUT":
                        self.assertEqual(body["properties"]["timeoutInSeconds"], 20)
                        submitted[0] = clock[0]
                    if method == "GET":
                        result = {"executionState": "Running"}
                        if clock[0] - submitted[0] >= ready_after:
                            result = {"executionState": "Succeeded", "exitCode": 0,
                                      "output": base64.b64encode(b"x" * vm.CHUNK).decode()}
                        return {"properties": {"instanceView": result}}
                    if method == "DELETE":
                        clock[0] += delete_delay
                    return {}
                with (patch.object(pilot, "api", side_effect=api),
                      patch.object(vm.time, "monotonic", side_effect=lambda: clock[0]),
                      patch.object(vm.time, "sleep", side_effect=sleep)):
                    if succeeds:
                        vm.collect(pilot, "read-only candidate", view, "repair")
                        self.assertEqual((self.work / "repaired.pack").read_bytes(), payload)
                    else:
                        with self.assertRaisesRegex(RuntimeError, "Timed out") as failure:
                            vm.collect(pilot, "read-only candidate", view, "repair")
                        self.assertEqual(vm.safe_failure(failure.exception), str(failure.exception))
                        self.assertFalse((self.work / "repaired.pack").exists())
                        self.assertFalse((self.work / "repaired.commit").exists())
                self.assertEqual(clock[0], elapsed)
                self.assertEqual(calls.count("PUT"), submissions)
                self.assertEqual(calls[-1], "DELETE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
