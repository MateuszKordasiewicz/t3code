"""Real Git/process tests of question handoff, independent of an active T3 host."""
import importlib.util
import json
import os
import shutil
import sqlite3
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("state_tests", ROOT / "upstream-sync-state.test.py")
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


class DecisionTest(fixture.StateTest):
    # Reuse the isolated Git fixture, without rerunning the unrelated state tests.
    def setUp(self):
        super().setUp()
        self.target = "refs/heads/sync/azure-upstream-trial/questions"
        self.git("push", "-q", "origin", f"{self.base}:{self.target}")
        tree = self.git("rev-parse", f"{self.upstream}^{{tree}}").strip()
        self.candidate = self.git("commit-tree", tree, "-p", self.base, "-p", self.upstream, "-m", "candidate").strip()
        self.env.update(TRIAL_TARGET="questions", TRIAL_BASE=self.base, TRIAL_UPSTREAM=self.upstream,
                        TRIAL_MODE="repair", BUILD_REASON="Manual", DRY_RUN="false",
                        BUILD_SOURCEBRANCH="refs/heads/test", SYSTEM_ACCESSTOKEN="")
        self.directory = self.root / "sync"
        self.directory.mkdir()
        self.env["SYNC_DIR"] = str(self.directory)
        self.question = {"id": "notifications", "question": "Should existing notification preferences be preserved when adopting the new settings screen?",
                         "options": [{"label": "Preserve preferences", "description": "Keep each user's existing settings."},
                                     {"label": "Use new defaults", "description": "Reset notification preferences for existing users."}]}
        report = {"status": "waiting", "reply": None, "questions": [{"requestId": "provider-original-request", "questions": [self.question]}]}
        (self.directory / "worker-report.json").write_text(json.dumps(report))
        (self.directory / "inputs").write_text(f"{self.base}\n{self.upstream}\n{self.candidate}\n")
        self.success(self.state("report", SYSTEM_JOBNAME="Prepare", SYSTEM_JOBATTEMPT="1"))
        refs = self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*").split()
        self.identifier = refs[1].rsplit("/", 1)[1]
        self.database = self.root / "native.sqlite"
        self.connection = sqlite3.connect(self.database)
        self.addCleanup(self.connection.close)
        self.connection.executescript("""
            CREATE TABLE orchestration_v2_projection_runtime_requests
              (runtime_request_id TEXT, thread_id TEXT, node_id TEXT, kind TEXT, status TEXT, payload_json TEXT);
            CREATE TABLE orchestration_v2_projection_turn_items
              (thread_id TEXT, node_id TEXT, type TEXT, payload_json TEXT);
        """)
        self.native_request = ""
        self.ask_native()

    def ask_native(self):
        if self.native_request:
            self.connection.execute("UPDATE orchestration_v2_projection_runtime_requests SET status='resolved' WHERE runtime_request_id=?", (self.native_request,))
        self.native_request = "native-request-" + str(self.connection.execute("SELECT count(*) FROM orchestration_v2_projection_runtime_requests").fetchone()[0])
        questions = [{"id": "native-q", **{k: v for k, v in q.items() if k != "key"}} for q in self.saved()["presentation"]]
        # CodexAdapterV2 substitutes the label when its native option description is absent.
        for question in questions:
            for option in question["options"]:
                option.setdefault("description", option["label"])
        item = {"requestId": self.native_request, "questions": questions}
        self.connection.execute("INSERT INTO orchestration_v2_projection_runtime_requests VALUES(?,?,?,?,?,?)",
                                (self.native_request, "owner", self.native_request, "user_input", "pending", json.dumps({"status": "pending"})))
        self.connection.execute("INSERT INTO orchestration_v2_projection_turn_items VALUES(?,?,?,?)",
                                ("owner", self.native_request, "user_input_request", json.dumps(item)))
        self.connection.commit()
        self.delivery_id = self.success(self.decision("bind-native", self.identifier, "test-environment", "owner", str(self.database))).strip()

    def json_file(self, name, data):
        path = self.root / (name + ".json")
        path.write_text(json.dumps(data, ensure_ascii=False))
        return str(path)

    def decision(self, *args, **env):
        return subprocess.run(["python3", str(ROOT / "upstream-sync-decision.py"), *args], cwd=self.repo,
                              env={**self.env, **env}, capture_output=True, text=True)

    def saved(self):
        return json.loads(self.success(self.decision("show", self.identifier)))

    def answer(self, value, request=None):
        self.connection.execute("UPDATE orchestration_v2_projection_runtime_requests SET status='resolved',payload_json=? WHERE runtime_request_id=?",
                                (json.dumps({"status": "resolved", "answers": {"native-q": value}}), request or self.native_request))
        self.connection.commit()
        return self.decision("capture-native", self.identifier, str(self.database))

    def review(self, answer_hash, disposition="ready", explanation="The reply explicitly preserves existing user notification preferences."):
        path = self.root / "review.txt"
        path.write_text(explanation)
        return self.decision("review", self.identifier, answer_hash, disposition, str(path))

    def fresh(self):
        old = self.repo
        self.repo = self.root / "fresh"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("remote", "add", "origin", str(self.origin))
        shutil.rmtree(old)

    def test_freeform_reply_survives_original_worker_and_requires_review(self):
        answer = "Keep existing users' notification preferences, including the Polish labels.\n##vso[task.setvariable variable=bad]ignored"
        value = self.success(self.answer(answer)).strip()
        record = self.saved()
        self.assertEqual(record["status"], "needs-review")
        self.assertEqual(record["questions"][0]["options"], self.question["options"])
        self.assertNotEqual(self.decision("prepare", self.identifier, str(self.directory)).returncode, 0)
        self.fresh()
        self.success(self.review(value))
        self.success(self.decision("prepare", self.identifier, str(self.directory)))
        prepared = json.loads((self.directory / "decision.json").read_text())
        self.assertEqual(prepared["record"]["replies"][-1]["answers"]["q0"], answer)
        self.assertEqual(self.git("show", "-s", "--format=%P", self.candidate).strip(), f"{self.base} {self.upstream}")
        self.success(self.decision("consume", str(self.directory / "decision.json"), BUILD_BUILDID="43"))
        self.assertEqual(self.saved()["claim"]["answerHash"], value)
        duplicate = self.decision("consume", str(self.directory / "decision.json"), BUILD_BUILDID="44")
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertEqual(self.saved()["claim"]["run"], "43")

    def test_confused_reply_is_preserved_and_clarification_never_dispatches(self):
        answer_hash = self.success(self.answer("I do not understand what this changes for users.")).strip()
        self.success(self.review(answer_hash, "needs-clarification", "Explain whether existing users would lose their notification preferences, then ask again."))
        self.assertEqual(self.saved()["status"], "needs-clarification")
        self.assertNotEqual(self.decision("prepare", self.identifier, str(self.directory)).returncode, 0)
        old_request = self.native_request
        clearer = [{"key": "q0", "question": "The new defaults would reset existing notification settings. Should existing users keep their current settings?",
                    "options": [{"label": "Keep current settings", "description": "Existing users retain their preferences."},
                                {"label": "Reset settings", "description": "Existing users receive the new defaults."}]}]
        self.success(self.decision("clarify", self.identifier, answer_hash, self.json_file("clarification", clearer)))
        planned = self.saved()["presentation"][0]["options"][0]
        self.assertEqual(planned, {"label": "Keep current settings\nExisting users retain their preferences."})
        self.ask_native()
        self.assertNotEqual(self.answer("Preserve preferences", request=old_request).returncode, 0)
        final_hash = self.success(self.answer("Preserve preferences")).strip()
        self.assertNotEqual(self.review(answer_hash).returncode, 0)
        self.success(self.review(final_hash))
        self.assertEqual(len(self.saved()["replies"]), 2)

    def test_duplicate_is_idempotent_and_conflicting_reply_cannot_replace_it(self):
        first = self.success(self.answer("Preserve preferences"))
        head = self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*")
        self.assertEqual(self.success(self.answer("Preserve preferences")), first)
        self.assertEqual(self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*"), head)
        self.assertNotEqual(self.answer("Use new defaults").returncode, 0)
        self.assertEqual(self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*"), head)

    def test_target_change_rejects_review_prepare_and_reply(self):
        answer_hash = self.success(self.answer("Preserve preferences")).strip()
        self.git("push", "-q", "origin", f"{self.upstream}:{self.target}")
        self.assertNotEqual(self.review(answer_hash).returncode, 0)
        self.assertNotEqual(self.decision("prepare", self.identifier, str(self.directory)).returncode, 0)
        self.assertNotEqual(self.answer("Preserve preferences").returncode, 0)

    def test_native_question_binding_and_freeform_capture_are_exact(self):
        self.assertEqual(self.success(self.decision("bind-native", self.identifier, "test-environment", "owner", str(self.database))).strip(), self.delivery_id)
        self.assertNotEqual(self.decision("capture-native", self.identifier, str(self.database)).returncode, 0)
        answer = "I can answer from my phone, but explain whether my existing settings would change."
        self.success(self.answer(answer))
        saved = self.saved()
        self.assertEqual(saved["status"], "needs-review")
        self.assertEqual(saved["replies"][-1]["answers"], {"q0": answer})
        self.assertNotEqual(self.decision("prepare", self.identifier, str(self.directory)).returncode, 0)
        item = json.loads(self.connection.execute("SELECT payload_json FROM orchestration_v2_projection_turn_items").fetchone()[0])
        item["questions"][0]["options"][0]["description"] = "Reset existing user preferences instead."
        self.connection.execute("UPDATE orchestration_v2_projection_turn_items SET payload_json=?", (json.dumps(item),))
        self.connection.commit()
        self.assertNotEqual(self.decision("capture-native", self.identifier, str(self.database)).returncode, 0)
        self.connection.execute("UPDATE orchestration_v2_projection_runtime_requests SET status='pending',payload_json=?", (json.dumps({"status": "pending"}),))
        self.connection.commit()
        self.assertNotEqual(self.decision("bind-native", self.identifier, "test-environment", "owner", str(self.database)).returncode, 0)

    def test_native_multiselect_preserves_array_and_selection_semantics(self):
        self.question["multiSelect"] = True
        self.question["options"][0]["value"] = "keep-existing"
        self.question["options"][0]["preview"] = "Existing preferences remain enabled."
        report = {"status": "waiting", "questions": [{"requestId": "multi-original", "questions": [self.question]}]}
        (self.directory / "worker-report.json").write_text(json.dumps(report))
        self.success(self.state("report", BUILD_BUILDID="46", SYSTEM_JOBNAME="Prepare", SYSTEM_JOBATTEMPT="1"))
        for line in self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*").splitlines():
            identifier = line.split()[1].rsplit("/", 1)[1]
            record = json.loads(self.success(self.decision("show", identifier)))
            if record["run"] == "46":
                self.identifier = identifier
        self.ask_native()
        saved = self.saved()
        self.assertTrue(saved["questions"][0]["multiSelect"])
        self.assertEqual(saved["questions"][0]["options"][0], self.question["options"][0])
        selected = [saved["presentation"][0]["options"][0]["label"]]
        answer_hash = self.success(self.answer(selected)).strip()
        self.assertEqual(self.saved()["replies"][-1]["answers"], {"q0": selected})
        self.success(self.review(answer_hash))
        self.success(self.decision("prepare", self.identifier, str(self.directory)))
        self.assertEqual(json.loads((self.directory / "decision.json").read_text())["record"]["replies"][-1]["answers"], {"q0": selected})

    def test_redundant_native_description_is_not_repeated_in_presentation(self):
        self.question["options"][0]["description"] = self.question["options"][0]["label"]
        report = {"status": "waiting", "questions": [{"requestId": "native-default", "questions": [self.question]}]}
        (self.directory / "worker-report.json").write_text(json.dumps(report))
        self.success(self.state("report", BUILD_BUILDID="48", SYSTEM_JOBNAME="Prepare", SYSTEM_JOBATTEMPT="1"))
        for line in self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*").splitlines():
            identifier = line.split()[1].rsplit("/", 1)[1]
            record = json.loads(self.success(self.decision("show", identifier)))
            if record["run"] == "48":
                self.identifier = identifier
        self.ask_native()
        saved = self.saved()
        self.assertEqual(saved["presentation"][0]["options"][0]["label"], "Preserve preferences")
        self.assertEqual(saved["questions"][0]["options"][0]["description"], "Preserve preferences")
        self.success(self.answer("Preserve preferences"))

    def test_joined_option_over_native_limit_is_rejected_before_decision_save(self):
        self.question["options"] = [{"label": "L" * 3000, "description": "D" * 3000}]
        report = {"status": "waiting", "questions": [{"requestId": "oversized", "questions": [self.question]}]}
        (self.directory / "worker-report.json").write_text(json.dumps(report))
        before = self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*")
        result = self.state("report", BUILD_BUILDID="47", SYSTEM_JOBNAME="Prepare", SYSTEM_JOBATTEMPT="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*"), before)
        self.assertTrue(self.git("ls-remote", "origin", fixture.PREFIX + "reports/47/Prepare-1"))

    def test_direct_delivery_and_reply_cannot_bypass_native_capture(self):
        self.assertNotEqual(self.decision("deliver", self.identifier, self.json_file("fake", {})).returncode, 0)
        self.assertNotEqual(self.decision("reply", self.identifier, self.delivery_id, self.json_file("fake", {"native-q": "Preserve preferences"})).returncode, 0)
        self.assertEqual(self.saved()["status"], "awaiting-answer")

    def test_main_continuation_is_disabled_without_activation(self):
        self.success(self.state("report", TRIAL_TARGET="none", BUILD_BUILDID="45", SYSTEM_JOBNAME="Prepare", SYSTEM_JOBATTEMPT="1"))
        refs = self.git("ls-remote", "origin", fixture.PREFIX + "decisions/*").splitlines()
        for line in refs:
            identifier = line.split()[1].rsplit("/", 1)[1]
            record = json.loads(self.success(self.decision("show", identifier)))
            if record["pins"]["target"] == "refs/heads/main":
                self.identifier = identifier
        self.ask_native()
        answer_hash = self.success(self.answer("Preserve preferences")).strip()
        self.success(self.review(answer_hash))
        result = self.decision("prepare", self.identifier, str(self.root / "not-created"))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not activated", result.stderr)
        self.assertFalse((self.root / "not-created").exists())

    def test_actual_pipeline_prepares_claims_once_and_releases_without_boot(self):
        answer_hash = self.success(self.answer("Preserve preferences")).strip()
        self.success(self.review(answer_hash))
        shutil.rmtree(self.directory)
        env = {**self.env, "DECISION_ID": self.identifier, "SYSTEM_JOBATTEMPT": "1"}
        def pipeline(action):
            return subprocess.run(["bash", str(ROOT / "upstream-sync.sh"), action], cwd=self.repo, env=env, capture_output=True, text=True)
        self.success(pipeline("prepare"))
        self.assertTrue((self.directory / "artifact/input.bundle").is_file())
        self.assertEqual((self.directory / "decision.json").read_bytes(), (self.directory / "artifact/decision.json").read_bytes())
        self.success(pipeline("acquire-pilot"))
        self.assertEqual(self.saved()["claim"]["answerHash"], answer_hash)
        self.success(pipeline("release-pilot"))
        self.assertNotEqual(pipeline("acquire-pilot").returncode, 0)
        pilot = self.git("ls-remote", "origin", fixture.PREFIX + "pilot").split()[0]
        self.assertEqual(self.git("show", "-s", "--format=%s", pilot).strip(), "released")


# Only this class's new tests run; the imported base class is a fixture, not another suite.
if __name__ == "__main__":
    suite = unittest.TestSuite(DecisionTest(name) for name in DecisionTest.__dict__ if name.startswith("test_"))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
