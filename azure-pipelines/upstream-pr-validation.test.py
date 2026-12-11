"""Exercise the upstream PR gate using real disposable Git merge objects."""

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(os.environ.get("T3_PIPELINE_TEST_DIR", Path(__file__).parent)).resolve()
VERIFY = ROOT / "verify-upstream-merge.sh"


class UpstreamPullRequestTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(prefix="t3-upstream-pr-")
        self.addCleanup(scratch.cleanup)
        self.repo = Path(scratch.name)
        self.git("init", "-q")
        self.git("config", "user.name", "PR fixture")
        self.git("config", "user.email", "fixture@example.com")
        (self.repo / "fork.txt").write_text("fork\n")
        self.git("add", ".")
        self.git("commit", "-qm", "target")
        self.base = self.git("rev-parse", "HEAD")
        (self.repo / "upstream.txt").write_text("upstream\n")
        self.git("add", ".")
        self.git("commit", "-qm", "upstream")
        self.upstream = self.git("rev-parse", "HEAD")
        self.tree = self.git("rev-parse", "HEAD^{tree}")
        self.candidate = self.commit(self.tree, self.base, self.upstream)
        self.preview(self.tree, self.base, self.candidate)

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.repo, text=True,
                                       stderr=subprocess.PIPE).strip()

    def commit(self, tree, *parents):
        return self.git("commit-tree", tree, *[a for p in parents for a in ("-p", p)],
                        "-m", "fixture")

    def preview(self, tree, *parents):
        self.git("checkout", "-q", "--detach", self.commit(tree, *parents))

    def verify(self, *args, **env):
        return subprocess.run(["bash", str(VERIFY), *args], cwd=self.repo,
                              env={**os.environ, "SYSTEM_PULLREQUEST_SOURCEBRANCH":
                                   f"refs/heads/sync/azure-upstream/{self.candidate}", **env},
                              capture_output=True, text=True)

    def test_verified_base_is_exported_and_required(self):
        result = self.verify()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f"##vso[task.setvariable variable=upstreamSourceBase]{self.base}", result.stdout)
        self.assertEqual(self.verify("require-base", T3_SOURCE_BASE=self.base).returncode, 0)

    def test_missing_unexpanded_or_wrong_base_cannot_skip_checks(self):
        for base in ("", "$(upstreamSourceBase)", self.upstream):
            with self.subTest(base=base):
                result = self.verify("require-base", T3_SOURCE_BASE=base)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("verified upstream base", result.stdout)

    def test_source_movement_is_rejected(self):
        result = self.verify(SYSTEM_PULLREQUEST_SOURCEBRANCH=
                             f"refs/heads/sync/azure-upstream/{self.upstream}")
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("task.setvariable", result.stdout)

    def test_target_movement_and_tree_change_are_rejected(self):
        for tree, base in ((self.tree, self.upstream),
                           (self.git("rev-parse", f"{self.base}^{{tree}}"), self.base)):
            with self.subTest(tree=tree, base=base):
                self.preview(tree, base, self.candidate)
                result = self.verify()
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("task.setvariable", result.stdout)

    def test_preview_requires_two_parents(self):
        self.preview(self.tree, self.candidate)
        self.assertNotEqual(self.verify().returncode, 0)

    def test_blank_ordinary_build_does_not_select_candidate_checks(self):
        steps = (ROOT / "linux-server-steps.yml").read_text()
        conditions = re.findall(r"    condition: (.*)", steps)
        self.assertEqual(conditions, [
            "and(succeeded(), ne(variables['upstreamSourceBase'], ''))",
            "and(succeeded(), ne(variables['upstreamSourceBase'], ''))",
        ])
        for condition in conditions:
            self.assertNotIn("$(", condition)
            self.assertNotIn("${{", condition)

    def test_guarded_pipeline_passes_base_to_existing_checks(self):
        pipeline = (ROOT / "linux-server.yml").read_text()
        steps = (ROOT / "linux-server-steps.yml").read_text()
        self.assertIn('upstreamSourceBase: ""', pipeline)
        self.assertRegex(pipeline, r"template: linux-server-steps.yml\s+parameters:\s+sourceBase: \$\(upstreamSourceBase\)")
        self.assertIn("bash: bash azure-pipelines/verify-upstream-merge.sh require-base", pipeline)
        self.assertIn("T3_SOURCE_BASE: $(upstreamSourceBase)", pipeline)
        conditions = re.findall(r"condition: \|\n((?:          .*\n)+)", pipeline)
        self.assertEqual(len(conditions), 2)
        self.assertEqual(conditions[0], conditions[1])
        self.assertIn("eq(variables['Build.Reason'], 'PullRequest')", conditions[0])
        self.assertIn("startsWith(variables['System.PullRequest.SourceBranch'], 'refs/heads/sync/azure-upstream/')", conditions[0])
        check = re.search(r"  - bash: \|\n(.*?)\n    displayName: Check candidate changes and translations\n(.*?)(?=\n  - )", steps, re.S)
        self.assertIsNotNone(check)
        body = check.group(1).split("  - bash: |\n")[-1]
        self.assertIn('vp run check:changed "$T3_SOURCE_BASE" --timeout 2400', body)
        self.assertIn("vp run i18n:check", body)
        self.assertIn("condition: and(succeeded(), ne(variables['upstreamSourceBase'], ''))", check.group(2))
        self.assertIn("T3_SOURCE_BASE: ${{ parameters.sourceBase }}", check.group(2))
        tool = self.repo / "vp"
        calls = self.repo / "calls"
        tool.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >> "$CALLS"\n')
        tool.chmod(0o700)
        result = subprocess.run(["bash", "-c", body], cwd=self.repo, capture_output=True,
                                text=True, env={**os.environ, "T3_SOURCE_BASE": self.base,
                                                "CALLS": str(calls),
                                                "PATH": f"{self.repo}:{os.environ['PATH']}"})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls.read_text().splitlines(),
                         [f"run check:changed {self.base} --timeout 2400", "run i18n:check"])



if __name__ == "__main__":
    unittest.main()
