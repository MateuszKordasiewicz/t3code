"""Exercise durable state across independent processes and disposable Git clients."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("upstream-sync-state.py").resolve()
PREFIX = "refs/heads/sync/azure-upstream-control/"


class StateTest(unittest.TestCase):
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
        self.success(self.state("ack", notice["incident"], "recovered", "t3-visible-recovery-43"))
        self.assertEqual(json.loads(self.success(self.state("inbox"))), [])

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


if __name__ == "__main__":
    unittest.main(verbosity=2)
