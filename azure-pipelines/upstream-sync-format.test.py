"""Exercise the guest's repaired-file formatting boundary with disposable Git repos."""
import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOCALE = "apps/web/src/i18n/translations/"


class FormatTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="t3-locale-format-")
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.repo = self.work / "checkout"
        self.repo.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Format test")
        self.git("config", "user.email", "format@example.invalid")
        (self.repo / "pnpm-workspace.yaml").write_text("catalog:\n  vite-plus: 1.8.0\n")
        (self.repo / "package.json").write_text('{"engines":{"node":"26.13.1"}}')
        (self.repo / LOCALE).mkdir(parents=True)
        for name in ("pl.json", "fr.json", "en.json"):
            (self.repo / LOCALE / name).write_text('{"existing":"Keep {value}"}\n')
        self.git("add", ".")
        self.git("commit", "-qm", "baseline")
        self.base = self.git("rev-parse", "HEAD").strip()
        self.script = self.work / "format.py"
        source = (ROOT / "upstream-sync-guest.sh").read_text()
        self.script.write_text(source.split("<<'PYFORMAT'", 1)[1].split("\n", 1)[1].split("\nPYFORMAT", 1)[0])
        self.tools = self.work / "bin"
        self.tools.mkdir()
        for name in ("node", "npm", "vp"):
            program = self.tools / name
            program.write_text("""#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
name = Path(sys.argv[0]).name
with Path(os.environ['CALLS']).open('a') as stream:
    print(json.dumps([name, *sys.argv[1:]]), file=stream)
if name == 'npm':
    if os.environ.get('INSTALL_FAIL'):
        print('private diagnostic ##vso[task.complete result=Succeeded]', file=sys.stderr)
        sys.exit(42)
    tool = Path(sys.argv[sys.argv.index('--prefix') + 1]) / 'node_modules/vite-plus'
    tool.mkdir(parents=True)
    (tool / 'package.json').write_text(json.dumps({'version': os.environ.get('INSTALLED_VERSION', '1.8.0')}))
if name == 'node':
    if os.environ.get('FORMAT_KILL'):
        os.kill(os.getppid(), 9)
        sys.exit(0)
    if os.environ.get('FORMAT_FAIL'):
        sys.exit(1)
    for path in sys.argv[3:]:
        if path.endswith('.tsx'):
            Path(path).write_text(Path(path).read_text().replace('if (\\n  !page\\n) return;', 'if (!page) return;'))
            continue
        value = json.loads(Path(path).read_text())
        if os.environ.get('ALTER_CONTENT'):
            value['existing'] = 'Changed'
        if os.environ.get('ALTER_ORDER'):
            value['added'][0] = dict(reversed(list(value['added'][0].items())))
        Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\\n')
""")
            program.chmod(0o755)
        self.calls = self.work / "calls.jsonl"

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.repo, text=True, stderr=subprocess.PIPE)

    def repair(self, value=None):
        value = value or {"existing": "Keep {value}", "added": [{"c": [" ", "żółć"], "other": "Keep order"}]}
        raw = json.dumps(value, ensure_ascii=False)
        for name in ("pl.json", "en.json"):
            (self.repo / LOCALE / name).write_text(raw)
        self.git("add", ".")
        return value, raw

    def run_format(self, **env):
        return subprocess.run(["python3", str(self.script), self.base, str(self.work / "formatter")],
                              cwd=self.repo, capture_output=True, text=True,
                              env={**os.environ, "PATH": f"{self.tools}:{os.environ['PATH']}",
                                   "CALLS": str(self.calls), **env})

    def test_only_repaired_locales_are_formatted_and_staged_with_exact_pins(self):
        value, raw = self.repair()
        untouched = (self.repo / LOCALE / "fr.json").read_bytes()
        (self.repo / LOCALE / "fr.json").write_bytes(untouched + b" ")
        result = self.run_format()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(self.git("show", ":" + LOCALE + "pl.json")), value)
        self.assertNotEqual(self.git("show", ":" + LOCALE + "pl.json"), raw)
        self.assertNotEqual(self.git("show", ":" + LOCALE + "en.json"), raw)
        self.assertEqual(json.loads(self.git("show", ":" + LOCALE + "en.json")), value)
        self.assertEqual((self.repo / LOCALE / "fr.json").read_bytes(), untouched + b" ")
        self.assertEqual(self.git("show", ":" + LOCALE + "fr.json").encode(), untouched)
        self.assertEqual(self.git("diff", "--name-only").strip(), LOCALE + "fr.json")
        calls = [json.loads(line) for line in self.calls.read_text().splitlines()]
        self.assertEqual(calls[0], ["vp", "env", "use", "26.13.1"])
        self.assertEqual(calls[1][-1], "vite-plus@1.8.0")
        self.assertIn("--ignore-scripts", calls[1])
        self.assertEqual(calls[2][3:], [LOCALE + "en.json", LOCALE + "pl.json"])
        self.assertFalse((self.work / "format-failure.json").exists())

    def test_rejected_catalog_records_bounded_reason_and_exact_byte_digest(self):
        cases = [(b'{"secret": }', "json-syntax", {"line": 1, "column": 12}),
                 (b'{"secret":1,"secret":2}', "duplicate-key", {}),
                 (b'["private"]', "non-object", {}),
                 (b'{"secret":"\xff"}', "invalid-encoding", {})]
        for raw, reason, location in cases:
            with self.subTest(reason=reason):
                (self.repo / LOCALE / "pl.json").write_bytes(raw)
                self.git("add", ".")
                staged = self.git("write-tree")
                result = self.run_format()
                self.assertNotEqual(result.returncode, 0)
                failure = json.loads((self.work / "format-failure.json").read_text())
                self.assertEqual(failure, {"stage": "read-catalogs", "cause": "invalid-data",
                    "catalog": {"path": LOCALE + "pl.json", "reason": reason,
                                "sha256": hashlib.sha256(raw).hexdigest(), **location}})
                self.assertNotIn("secret", json.dumps(failure))
                self.assertEqual(self.git("write-tree"), staged)

    def test_failed_install_retains_stage_and_exit_without_raw_output(self):
        self.repair()
        staged = self.git("write-tree")
        result = self.run_format(INSTALL_FAIL="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("private diagnostic", result.stderr)
        failure = json.loads((self.work / "format-failure.json").read_text())
        self.assertEqual(failure, {"stage": "install-formatter", "cause": "command-failed", "exitCode": 42})
        self.assertEqual(self.git("write-tree"), staged)

    def test_repaired_tsx_is_formatted_but_unmodified_source_is_not(self):
        source = "apps/web/src/components/issue/IssuesPage.tsx"
        untouched = "apps/web/src/components/Untouched.tsx"
        raw = "if (\n  !page\n) return;\n"
        for path in (source, untouched):
            file = self.repo / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(raw)
        self.git("add", ".")
        self.git("commit", "-qm", "source baseline")
        self.base = self.git("rev-parse", "HEAD").strip()
        (self.repo / source).write_text(raw + "loadPage();\n")
        self.git("add", source)
        result = self.run_format()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.git("show", ":" + source), "if (!page) return;\nloadPage();\n")
        self.assertEqual((self.repo / untouched).read_text(), raw)
        calls = [json.loads(line) for line in self.calls.read_text().splitlines()]
        self.assertEqual(calls[-1][3:], [source])
        self.assertEqual(self.git("diff", "--name-only"), "")

    def test_interrupted_formatter_leaves_the_last_stage_for_cleanup(self):
        self.repair()
        staged = self.git("write-tree")
        result = self.run_format(FORMAT_KILL="1")
        self.assertEqual(result.returncode, -9)
        self.assertEqual(json.loads((self.work / "format-failure.json").read_text()),
                         {"stage": "format-files", "cause": "operation-incomplete"})
        self.assertEqual(self.git("write-tree"), staged)

    def test_content_change_or_formatter_failure_cannot_enter_candidate_index(self):
        self.repair()
        staged = self.git("write-tree")
        for env in ({"ALTER_CONTENT": "1"}, {"ALTER_ORDER": "1"}, {"FORMAT_FAIL": "1"}):
            with self.subTest(env=env):
                self.git("checkout", "--", ".")
                result = self.run_format(**env)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.git("write-tree"), staged)
                failure = json.loads((self.work / "format-failure.json").read_text())
                self.assertEqual(failure["stage"], "verify-content" if "FORMAT_FAIL" not in env else "format-files")
                self.assertEqual(failure["cause"], "invalid-data" if "FORMAT_FAIL" not in env else "command-failed")

    def test_missing_repaired_locales_need_no_formatter_and_wrong_version_stops(self):
        result = self.run_format()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.calls.exists())
        self.assertFalse((self.work / "format-failure.json").exists())
        self.repair()
        staged = self.git("write-tree")
        result = self.run_format(INSTALLED_VERSION="1.7.0")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match candidate pin", result.stderr)
        self.assertEqual(self.git("write-tree"), staged)

    def test_duplicate_keys_are_rejected_before_formatter(self):
        (self.repo / LOCALE / "pl.json").write_text('{"existing":"first","existing":"second"}')
        self.git("add", ".")
        result = self.run_format()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("duplicate keys", result.stderr)
        self.assertFalse(self.calls.exists())
        self.assertEqual(json.loads((self.work / "format-failure.json").read_text()),
                         {"stage": "read-catalogs", "cause": "invalid-data",
                          "catalog": {"path": LOCALE + "pl.json", "reason": "duplicate-key",
                                      "sha256": hashlib.sha256((self.repo / LOCALE / "pl.json").read_bytes()).hexdigest()}})


if __name__ == "__main__":
    unittest.main(verbosity=2)
