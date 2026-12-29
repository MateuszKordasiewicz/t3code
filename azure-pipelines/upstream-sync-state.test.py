"""Exercise durable state across independent processes and disposable Git clients."""
import json
import importlib.util
import io
import os
import subprocess
import tempfile
import unittest
import urllib.request
from unittest.mock import patch
from pathlib import Path

SCRIPT = Path(__file__).with_name("upstream-sync-state.py").resolve()
PREFIX = "refs/heads/sync/azure-upstream-control/"


class StateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("upstream_sync_state", SCRIPT)
        cls.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.module)

    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="t3-sync-state-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repo = self.root / "worker"
        self.repo.mkdir()
        self.origin = self.root / "origin.git"
        self.git("init", "--bare", "-q", str(self.origin))
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.com")
        self.git("remote", "add", "origin", str(self.origin))
        (self.repo / "file").write_text("base")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD").strip()
        self.git("push", "-q", "origin", "HEAD:main")
        (self.repo / "file").write_text("upstream")
        self.git("commit", "-qam", "upstream")
        self.upstream = self.git("rev-parse", "HEAD").strip()
        self.env = {**os.environ, "BUILD_BUILDID": "42", "TARGET_REF": "refs/heads/main",
                    "CANDIDATE_BASE": self.base, "UPSTREAM_COMMIT": self.upstream,
                    "CANDIDATE_COMMIT": self.upstream, "RESULT_PREPARE": "Succeeded",
                    "RESULT_VALIDATE": "Failed", "RESULT_REPAIR": "Skipped",
                    "RESULT_REPLACEMENT": "Skipped", "RESULT_PR": "Skipped"}

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.repo, text=True, stderr=subprocess.PIPE)

    def state(self, *args, **env):
        return subprocess.run(["python3", str(SCRIPT), *args], cwd=self.repo,
                              env={**self.env, **env}, capture_output=True, text=True)

    def success(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def test_claim_survives_worker_destruction_and_blocks_next_run(self):
        args = ("claim", "refs/heads/main", self.base, self.upstream, self.upstream, "translation-catalog")
        self.success(self.state(*args))
        first = self.git("ls-remote", "origin", PREFIX + "repairs/*")
        self.git("push", "-q", "origin", f"{self.upstream}:refs/heads/fixture-upstream")
        fresh = self.root / "fresh"
        self.git("clone", "-q", str(self.origin), str(fresh))
        self.repo = fresh
        retry = self.state(*args, BUILD_BUILDID="43")
        self.assertNotEqual(retry.returncode, 0)
        self.assertIn("buildId=42", retry.stderr)
        self.assertEqual(first, self.git("ls-remote", "origin", PREFIX + "repairs/*"))
        self.git("push", "-q", "origin", f"{self.upstream}:main")
        stale = self.state("claim", "refs/heads/main", self.base, self.upstream, "a" * 40, "translation-catalog")
        self.assertNotEqual(stale.returncode, 0)
        self.assertIn("Target changed", stale.stderr)

    def test_failed_outcome_deduplicates_and_reports_verified_recovery(self):
        failed = self.state("finalize")
        self.assertNotEqual(failed.returncode, 0)
        first = self.git("ls-remote", "origin", PREFIX + "runs/*")
        self.assertNotEqual(self.state("finalize").returncode, 0)
        self.assertEqual(first, self.git("ls-remote", "origin", PREFIX + "runs/*"))
        notices = json.loads(self.success(self.state("inbox")))
        self.assertEqual(len(notices), 1)
        notice = notices[0]
        self.assertEqual(notice["state"], "failed")
        self.success(self.state("ack", notice["incident"], "failed", "t3-visible-message-42"))
        self.assertEqual(json.loads(self.success(self.state("inbox"))), [])
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="43").returncode, 0)
        self.assertEqual(json.loads(self.success(self.state("inbox"))), [])
        self.git("push", "-q", "origin", f"{self.upstream}:main")
        recovered = json.loads(self.success(self.state("inbox")))
        self.assertEqual(recovered[0]["state"], "recovered")
        self.assertIn("No repair or reply is needed", recovered[0]["action"])
        self.assertEqual(first, self.git("ls-remote", "origin", PREFIX + "runs/42"))
        self.success(self.state("ack", notice["incident"], "recovered", "t3-visible-recovery-43"))
        self.assertEqual(json.loads(self.success(self.state("inbox"))), [])

    def test_successful_outcomes_have_state_specific_next_actions(self):
        self.success(self.state("finalize", RESULT_VALIDATE="Succeeded", RESULT_PR="Succeeded"))
        self.git("fetch", "-q", "origin", PREFIX + "runs/42")
        record = json.loads(self.git("show", "FETCH_HEAD:record.json"))
        self.assertEqual(record["state"], "validated-awaiting-policy")
        self.assertIn("protected pull request checks", record["action"])
        self.assertNotIn("failed job", record["action"])
        self.success(self.state("finalize", BUILD_BUILDID="43", RESULT_VALIDATE="Skipped"))
        self.git("fetch", "-q", "origin", PREFIX + "runs/43")
        record = json.loads(self.git("show", "FETCH_HEAD:record.json"))
        self.assertEqual(record["state"], "no-candidate")
        self.assertIn("No repair or reply is needed", record["action"])

    def test_scan_fetches_target_once_and_keeps_head_across_receipt_fetches(self):
        self.assertNotEqual(self.state("finalize", UPSTREAM_COMMIT=self.base).returncode, 0)
        self.git("fetch", "-q", "origin", PREFIX + "runs/42")
        incident = self.module.key(json.loads(self.git("show", "FETCH_HEAD:record.json"))["pins"])
        self.success(self.state("ack", incident, "failed", "visible-failure"))
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="43").returncode, 0)
        second = next(notice for notice in json.loads(self.success(self.state("inbox")))
                      if notice["record"]["run"] == "43")
        self.success(self.state("ack", second["incident"], "failed", "second-failure"))
        self.git("push", "-q", "origin", f"{self.upstream}:main")
        original = Path.cwd()
        try:
            os.chdir(self.repo)
            with patch.object(self.module, "git", wraps=self.module.git) as calls:
                notices = self.module.notices("refs/heads/main", include_receipted=True)
            states = {notice["record"]["run"]: notice["state"] for notice in notices}
            self.assertEqual(states, {"42": "recovered", "43": "recovered"})
            target_fetches = [call for call in calls.call_args_list
                              if call.args[0] == "fetch" and call.args[-1] == "refs/heads/main"]
            self.assertEqual(len(target_fetches), 1)
            self.git("push", "-q", "--force", "origin", f"{self.base}:main")
            refreshed = self.module.notices("refs/heads/main", include_receipted=True)
            self.assertEqual({notice["record"]["run"]: notice["state"] for notice in refreshed},
                             {"42": "recovered", "43": "failed"})
        finally:
            os.chdir(original)

    def test_deleted_trial_does_not_block_other_failure_notices(self):
        target = "refs/heads/sync/azure-upstream-trial/deleted"
        self.git("push", "-q", "origin", f"{self.base}:{target}")
        self.assertNotEqual(self.state("finalize", TARGET_REF=target).returncode, 0)
        self.git("push", "-q", "origin", f":{target}")
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="43").returncode, 0)
        notices = json.loads(self.success(self.state("inbox")))
        self.assertEqual({notice["record"]["target"] for notice in notices}, {target, "refs/heads/main"})
        self.assertEqual({notice["state"] for notice in notices}, {"failed"})

    def test_shallow_client_can_verify_recovery(self):
        self.assertNotEqual(self.state("finalize").returncode, 0)
        notice = json.loads(self.success(self.state("inbox")))[0]
        self.success(self.state("ack", notice["incident"], "failed", "t3-visible-failure"))
        (self.repo / "file").write_text("after upstream")
        self.git("commit", "-qam", "later target")
        self.git("push", "-q", "origin", "HEAD:main")
        shallow = self.root / "shallow"
        self.git("clone", "-q", "--depth=1", "--branch=main", self.origin.as_uri(), str(shallow))
        self.repo = shallow
        self.assertEqual(self.git("rev-parse", "--is-shallow-repository").strip(), "true")
        notices = json.loads(self.success(self.state("inbox")))
        self.assertEqual(notices[0]["state"], "recovered")

    def test_fresh_inbox_verifies_recovery_without_downloading_target_files(self):
        self.assertNotEqual(self.state("finalize").returncode, 0)
        notice = json.loads(self.success(self.state("inbox")))[0]
        self.success(self.state("ack", notice["incident"], "failed", "t3-visible-failure"))
        blob = self.git("rev-parse", "HEAD:file").strip()
        self.git("push", "-q", "origin", "HEAD:main")
        self.git("config", "--file", str(self.origin / "config"), "uploadpack.allowFilter", "true")
        fresh = self.root / "inbox"
        self.git("init", "-q", str(fresh))
        self.repo = fresh
        self.git("remote", "add", "origin", self.origin.as_uri())
        notices = json.loads(self.success(self.state("inbox")))
        self.assertEqual(notices[0]["state"], "recovered")
        objects = self.git("cat-file", "--batch-all-objects", "--batch-check=%(objectname)").splitlines()
        self.assertIn(self.upstream, objects)
        self.assertNotIn(blob, objects)

    def test_question_report_survives_worker_directory_deletion(self):
        import shutil
        directory = self.root / "repair"
        directory.mkdir()
        report = {"status": "waiting", "reply": None, "questions": [
            {"requestId": "choice", "questions": [{"question": "żółć\n##vso[task.complete result=Succeeded]"}]}]}
        (directory / "worker-report.json").write_text(json.dumps(report))
        for marker in ("pilot-deallocated", "pilot-guest-workspace-cleaned", "pilot-released"):
            (directory / marker).touch()
        result = self.state("report", SYNC_DIR=str(directory), SYSTEM_JOBNAME="RepairCandidate", SYSTEM_JOBATTEMPT="1")
        self.success(result)
        self.assertNotIn("##vso[", result.stdout)
        shutil.rmtree(directory)
        ref = PREFIX + "reports/42/RepairCandidate-1"
        self.git("fetch", "-q", "origin", ref)
        saved = json.loads(self.git("show", "FETCH_HEAD:record.json"))
        self.assertEqual(saved["untrustedWorkerReport"], report)
        self.assertTrue(saved["cleanup"]["pilot-deallocated"])
        self.assertTrue(saved["cleanup"]["pilot-released"])

    def test_translation_repair_can_only_add_missing_locale_entries(self):
        folder = self.repo / "apps/web/src/i18n/translations"
        folder.mkdir(parents=True)
        (folder / "en.json").write_text('{"old":"Old", "new":"New"}')
        (folder / "pl.json").write_text('{"old":"Stary"}')
        self.git("add", ".")
        self.git("commit", "-qm", "catalogs")
        baseline = self.git("rev-parse", "HEAD").strip()
        (folder / "pl.json").write_text('{"old":"Stary", "new":"Nowy"}')
        self.git("commit", "-qam", "translation")
        replacement = self.git("rev-parse", "HEAD").strip()
        self.success(self.state("verify-translations", baseline, replacement))
        (folder / "pl.json").write_text('{"old":"Changed", "new":"Nowy"}')
        self.git("commit", "-qam", "changed existing")
        bad = self.state("verify-translations", baseline, self.git("rev-parse", "HEAD").strip())
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("existing entries", bad.stderr)

    def test_prevalidation_timeout_cause_survives_teardown_and_is_immutable(self):
        job_id, task_id = "bd639b04-dc14-5fa7-827d-3577fb6957be", "58f179c0-4dab-5599-07db-55dc14b44f2c"
        timeline = {"records": [
            {"type": "Job", "id": job_id, "identifier": "UpstreamSync.Prepare.__default"},
            {"type": "Task", "id": task_id, "parentId": job_id, "order": 6, "result": "failed",
             "issues": [{"message": "Azure PUT did not return a usable response (TimeoutError)."},
                        {"message": "##vso[task.complete result=Succeeded] secret-token"}]}]}
        environment = {**self.env, "SYSTEM_ACCESSTOKEN": "test-token", "RESULT_PREPARE": "Failed",
                       "RESULT_VALIDATE": "Skipped", "VALIDATION_FAILURE": ""}
        previous_cwd = os.getcwd()
        self.addCleanup(os.chdir, previous_cwd)
        os.chdir(self.repo)
        with (patch.dict(os.environ, environment),
              patch.object(urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(timeline).encode())) as fetch):
            with self.assertRaisesRegex(RuntimeError, "Upstream sync stopped"):
                self.module.finalize()
        self.git("fetch", "-q", "origin", PREFIX + "runs/42")
        head = self.git("rev-parse", "FETCH_HEAD").strip()
        record = json.loads(self.git("show", "FETCH_HEAD:record.json"))
        self.assertIn("failureDetail", record)
        self.assertEqual(fetch.call_args.kwargs["timeout"], 10)
        detail = record["failureDetail"]
        self.assertEqual(detail["stage"], "prepare")
        self.assertEqual(detail["capture"], "host-diagnostic")
        self.assertIn("TimeoutError", detail["cause"])
        self.assertIn("acceptance is unknown", detail["cause"])
        self.assertEqual(detail["evidenceUrl"], f"https://dev.azure.com/Instablinds/t3code/_build/results?buildId=42&view=logs&j={job_id}&t={task_id}")
        self.assertNotIn("secret", json.dumps(record))
        self.assertNotIn("##", json.dumps(record))
        with patch.dict(os.environ, environment), patch.object(self.module.urllib.request, "urlopen") as fetch:
            with self.assertRaisesRegex(RuntimeError, "Upstream sync stopped"):
                self.module.finalize()
            fetch.assert_not_called()
        self.assertEqual(self.git("ls-remote", "origin", PREFIX + "runs/42").split()[0], head)
        fresh = self.root / "fresh-reader"
        self.git("clone", "-q", str(self.origin), str(fresh))
        self.repo = fresh
        notices = json.loads(self.success(self.state("inbox")))
        self.assertEqual(notices[0]["record"]["failureDetail"], detail)

    def test_failure_details_remain_safe_when_timeline_is_unavailable_or_untrusted(self):
        statuses = {"prepare": "Failed"}
        with patch.dict(os.environ, {"SYSTEM_ACCESSTOKEN": "test"}):
            for response in (TimeoutError("secret"), io.BytesIO(b"x" * 262145)):
                with patch.object(self.module.urllib.request, "urlopen", side_effect=response if isinstance(response, Exception) else None,
                                  return_value=response):
                    detail = self.module.failure_detail("42", statuses, "")
                self.assertEqual(detail["capture"], "unavailable")
                self.assertIn("prepare", detail["cause"])
                self.assertNotIn("secret", json.dumps(detail))
            timeline = {"records": [
                {"type": "Job", "id": "a" * 36, "identifier": "UpstreamSync.Prepare.__default"},
                {"type": "Task", "id": "b" * 36, "parentId": "a" * 36, "order": 1, "result": "failed",
                 "issues": [{"message": "Azure PUT did not return a usable response (TimeoutError).\n##vso[secret]"}]}]}
            with patch.object(self.module.urllib.request, "urlopen", return_value=io.BytesIO(json.dumps(timeline).encode())):
                detail = self.module.failure_detail("42", statuses, "")
            self.assertEqual(detail["capture"], "task-log")
            self.assertNotIn("##", json.dumps(detail))
            self.assertNotIn("secret", json.dumps(detail))

    def test_later_stage_failure_does_not_reuse_initial_validation_cause(self):
        with patch.dict(os.environ, {"SYSTEM_ACCESSTOKEN": ""}):
            for stage in ("repair", "replacement"):
                detail = self.module.failure_detail("42", {"prepare": "Succeeded", "validate": "Succeeded", stage: "Failed"},
                                                    "dependency-lockfile")
                self.assertEqual(detail["stage"], stage)
                self.assertIn(f"Hosted {stage} job failed", detail["cause"])
                self.assertNotIn("dependency-lockfile", detail["cause"])

    def test_notices_bulk_fetches_runs_and_receipts_in_one_round_trip(self):
        self.assertNotEqual(self.state("finalize", UPSTREAM_COMMIT=self.base).returncode, 0)
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="43").returncode, 0)
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="44").returncode, 0)
        self.git("fetch", "-q", "origin", PREFIX + "runs/42")
        first_incident = self.module.key(json.loads(self.git("show", "FETCH_HEAD:record.json"))["pins"])
        self.success(self.state("ack", first_incident, "failed", "visible-first"))
        self.git("fetch", "-q", "origin", PREFIX + "runs/43")
        second_incident = self.module.key(json.loads(self.git("show", "FETCH_HEAD:record.json"))["pins"])
        self.success(self.state("ack", second_incident, "failed", "visible-second"))

        fresh = self.root / "bulk-reader"
        self.git("init", "-q", str(fresh))
        self.repo = fresh
        self.git("remote", "add", "origin", self.origin.as_uri())

        previous_cwd = Path.cwd()
        self.addCleanup(os.chdir, previous_cwd)
        os.chdir(fresh)
        with patch.object(self.module, "git", wraps=self.module.git) as calls:
            notices = self.module.notices(include_receipted=True)

        self.assertEqual({notice["record"]["run"]: notice["receipt"]["messageId"] for notice in notices},
                         {"42": "visible-first", "44": "visible-second"})
        control_ls = [call for call in calls.call_args_list
                      if call.args[:2] == ("ls-remote", "origin") and any(PREFIX in arg for arg in call.args[2:])]
        self.assertEqual(len(control_ls), 1)
        self.assertEqual(control_ls[0].args, ("ls-remote", "origin", PREFIX + "runs/*", PREFIX + "receipts/*"))

        fetches = [call for call in calls.call_args_list if call.args[0] == "fetch"]
        bulk_fetches = [call for call in fetches if "--no-filter" in call.args]
        self.assertEqual(len(bulk_fetches), 1)
        self.assertIn("--stdin", bulk_fetches[0].args)
        self.assertNotIn("--depth=1", bulk_fetches[0].args)
        fetched_lines = bulk_fetches[0].kwargs["data"].splitlines()
        self.assertEqual(len(fetched_lines), 5)
        self.assertTrue(all(":" not in line for line in fetched_lines))
        per_ref_fetches = [call for call in fetches
                           if call is not bulk_fetches[0] and any(PREFIX in arg for arg in call.args)]
        self.assertEqual(per_ref_fetches, [])

    def test_notices_bulk_fetch_in_partial_clone_avoids_lazy_fetches(self):
        self.assertNotEqual(self.state("finalize", UPSTREAM_COMMIT=self.base).returncode, 0)
        self.git("fetch", "-q", "origin", PREFIX + "runs/42")
        first_incident = self.module.key(json.loads(self.git("show", "FETCH_HEAD:record.json"))["pins"])
        self.success(self.state("ack", first_incident, "failed", "visible-first"))
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="43").returncode, 0)
        second = next(item for item in json.loads(self.success(self.state("inbox"))) if item["record"]["run"] == "43")
        self.success(self.state("ack", second["incident"], "failed", "visible-second"))
        target_blob = self.git("rev-parse", "main:file").strip()
        self.git("config", "--file", str(self.origin / "config"), "uploadpack.allowFilter", "true")

        partial = self.root / "partial-reader"
        self.git("init", "-q", str(partial))
        self.repo = partial
        self.git("remote", "add", "origin", self.origin.as_uri())
        self.git("fetch", "--no-tags", "--filter=tree:0", "origin", "refs/heads/main")
        self.assertEqual(self.git("config", "--local", "remote.origin.partialclonefilter").strip(), "tree:0")

        trace = self.root / "lazy-trace.log"
        real_git = self.module.git

        def traced_git(*args, **kwargs):
            if args[0] in {"cat-file", "show"} or args[:2] == ("--no-lazy-fetch", "cat-file"):
                with patch.dict(os.environ, {"GIT_TRACE_PACKET": str(trace)}):
                    return real_git(*args, **kwargs)
            return real_git(*args, **kwargs)

        previous_cwd = Path.cwd()
        self.addCleanup(os.chdir, previous_cwd)
        os.chdir(partial)
        with patch.object(self.module, "git", side_effect=traced_git):
            notices = self.module.notices(include_receipted=True)

        self.assertEqual({item["record"]["run"]: item["state"] for item in notices},
                         {"42": "recovered", "43": "failed"})
        self.assertEqual(trace.read_text() if trace.exists() else "", "")
        objects = self.git("cat-file", "--batch-all-objects", "--batch-check=%(objectname)").splitlines()
        self.assertNotIn(target_blob, objects)

    def test_notices_falls_back_to_read_when_ref_moves_after_ls_remote(self):
        self.assertNotEqual(self.state("finalize").returncode, 0)
        notice = json.loads(self.success(self.state("inbox")))[0]
        self.success(self.state("ack", notice["incident"], "failed", "visible-before"))

        fresh = self.root / "race-reader"
        self.git("init", "-q", str(fresh))
        self.git("-C", str(fresh), "remote", "add", "origin", self.origin.as_uri())

        real_git = self.module.git
        raced = False

        def racing_git(*args, **kwargs):
            nonlocal raced
            if not raced and args[0] == "fetch" and "--no-filter" in args:
                raced = True
                # Replace the receipt ref with a new non-ancestor commit between ls-remote and bulk fetch.
                payload = json.dumps({"state": "recovered", "messageId": "visible-after"}, sort_keys=True) + "\n"
                blob = subprocess.check_output(["git", "hash-object", "-w", "--stdin"], cwd=self.repo, input=payload, text=True).strip()
                tree = subprocess.check_output(["git", "mktree"], cwd=self.repo, input=f"100644 blob {blob}\trecord.json\n", text=True).strip()
                commit = subprocess.check_output(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.com",
                                                  "commit-tree", tree, "-m", "race"], cwd=self.repo, text=True).strip()
                self.git("push", "-q", "--force", "origin", f"{commit}:{PREFIX}receipts/{notice['incident']}")
            return real_git(*args, **kwargs)

        previous_cwd = Path.cwd()
        self.addCleanup(os.chdir, previous_cwd)
        os.chdir(fresh)
        with patch.object(self.module, "git", side_effect=racing_git) as calls:
            notices = self.module.notices(include_receipted=True)

        self.assertEqual(notices[0]["receipt"]["messageId"], "visible-after")
        fallback_fetches = [call for call in calls.call_args_list
                            if call.args[:3] == ("fetch", "--no-tags", "origin")
                            and call.args[-1] == PREFIX + "receipts/" + notice["incident"]]
        self.assertEqual(len(fallback_fetches), 1)

    def test_notices_handles_empty_receipts_and_empty_control_refs(self):
        fresh = self.root / "empty-reader"
        self.git("init", "-q", str(fresh))
        self.git("-C", str(fresh), "remote", "add", "origin", self.origin.as_uri())

        previous_cwd = Path.cwd()
        self.addCleanup(os.chdir, previous_cwd)
        os.chdir(fresh)
        with patch.object(self.module, "git", wraps=self.module.git) as calls:
            self.assertEqual(self.module.notices(), [])
        self.assertEqual([call for call in calls.call_args_list if call.args[0] == "fetch"], [])

        os.chdir(self.repo)
        self.assertNotEqual(self.state("finalize", UPSTREAM_COMMIT=self.base).returncode, 0)
        self.assertNotEqual(self.state("finalize", BUILD_BUILDID="43").returncode, 0)
        os.chdir(fresh)
        with patch.object(self.module, "git", wraps=self.module.git) as calls:
            notices = self.module.notices()

        self.assertEqual({item["record"]["run"] for item in notices}, {"43"})
        bulk_fetches = [call for call in calls.call_args_list if call.args[0] == "fetch" and "--no-filter" in call.args]
        self.assertEqual(len(bulk_fetches), 1)
        fetched_lines = bulk_fetches[0].kwargs["data"].splitlines()
        self.assertEqual(sorted(fetched_lines), [PREFIX + "runs/42", PREFIX + "runs/43"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
