"""Prove question extraction and opaque transfer before ephemeral worker cleanup."""
import base64
import contextlib
import hashlib
import importlib.util
import io
import json
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path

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
            def run(_self, suffix, script, seconds, parameters):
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

    def test_candidate_transfer_accepts_measured_locale_size_and_rejects_over_limit(self):
        spec = importlib.util.spec_from_file_location("vm", ROOT / "upstream-sync-vm.py")
        vm = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(vm)
        payload = bytes(range(256)) * 1200
        class Pilot:
            directory = self.work
            name = "t3-upstream-42-1"
            calls = 0
            def run(_self, suffix, script, seconds, parameters):
                _self.calls += 1
                offset = int(parameters["T3_SYNC_PART"]) * vm.CHUNK
                return {"output": base64.b64encode(payload[offset:offset + 2800]).decode(),
                        "error": base64.b64encode(payload[offset + 2800:offset + vm.CHUNK]).decode()}
        pilot = Pilot()
        view = {"output": f"T3_TURN worker run\nT3_REPAIR_OK {'a' * 40} {hashlib.sha256(payload).hexdigest()} {len(payload)}"}
        vm.collect(pilot, "guest", view, "repair")
        self.assertEqual((self.work / "repaired.pack").read_bytes(), payload)
        self.assertEqual(pilot.calls, (len(payload) + vm.CHUNK - 1) // vm.CHUNK)
        view["output"] = f"T3_TURN worker run\nT3_REPAIR_OK {'a' * 40} {'b' * 64} {512 * 1024 + 1}"
        with self.assertRaisesRegex(RuntimeError, "pack limit"):
            vm.collect(pilot, "guest", view, "repair")


if __name__ == "__main__":
    unittest.main(verbosity=2)
