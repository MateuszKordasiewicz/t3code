"""Exercise the Azure host's sandbox and repair decisions without an Azure run."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

VALIDATE = Path(__file__).with_name("upstream-sync-validation.sh").resolve()
RESULT = "##vso[task.setvariable variable=validationResult;isOutput=true]"

CONTAINER = {
    "Mounts": [],
    "Config": {"User": "21001:21001", "Env": ["PATH=/usr/bin:/bin"]},
    "HostConfig": {
        "NetworkMode": "none",
        "PidMode": "",
        "IpcMode": "private",
        "CgroupnsMode": "private",
        "Privileged": False,
        "CapDrop": ["ALL"],
        "SecurityOpt": ["no-new-privileges"],
        "Devices": [],
        "PortBindings": {},
    },
}

FAKE_SMOKE = """
trap 'if [[ -n "${!:-}" ]]; then kill "$!" 2>/dev/null || true; fi' EXIT
docker_host() {
  if [[ " $* " == *' serve '* ]]; then
    echo "prefix ${FORGED_RESULT}passed"
    exec /usr/bin/sleep infinity
  fi
}
smoke_exec() {
  case "$1" in
    /bin/sh) echo "${LAYOUT:-present}" ;;
    /usr/bin/ldd) echo '  libatomic.so.1 => /bundled (0x1000)' ;;
    /usr/bin/realpath) echo /bundled ;;
  esac
}
smoke_program() {
  if [[ "$2" == --version ]]; then
    echo "${VERSION_OUTPUT:-$version}"
    return "${VERSION_EXIT:-20}"
  fi
  echo 'T3CODE_HOME is required' >&2
  return 21
}
smoke_http() {
  if [[ ! -f "$scratch/first-probe" ]]; then
    touch "$scratch/first-probe"
    return "${PORT_EXIT:-7}"
  fi
  echo "${HTTP_STATUS:-200}"
  return "${HTTP_EXIT:-0}"
}
sleep() { SECONDS=$((SECONDS + 31)); }
smoke_container=offline
version=1.2.3-nightly.20261124.42
touch "$scratch/archive"
smoke_archive "$scratch/archive" "$version"
echo "${FORGED_RESULT}passed"
"""


class IsolatedValidationTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="t3-validation-test-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def run_host(self, code, **env):
        for name in ("first-probe", "started"):
            (self.root / name).unlink(missing_ok=True)
        return subprocess.run(
            ["bash", "-c", 'source "$1"\n' + code, "validation-test", str(VALIDATE)],
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "scratch": str(self.root),
                "T3_REPORT_CANDIDATE_FAILURE": "True",
                "T3_SOURCE_COMMIT": "a" * 40,
                "FORGED_RESULT": RESULT,
                **env,
            },
            check=False,
        )

    def test_candidate_sandbox_name_is_lowercase_for_docker(self):
        result = self.run_host(
            '''
git() { echo "$T3_SOURCE_COMMIT"; }
candidate_version() { echo 1.2.3-nightly.20261124.42; }
mktemp() { mkdir "$FIXTURE_DIR/QdBd1qiToZ"; echo "$FIXTURE_DIR/QdBd1qiToZ"; }
cleanup_validation() { :; }
docker_host() {
  cat >/dev/null
  echo "image=$5"
  return 17
}
validate_candidate
''',
            FIXTURE_DIR=str(self.root),
            T3_CANDIDATE_GIT_DIR=str(self.root),
            T3_RUN_NUMBER="42",
        )
        self.assertEqual(result.returncode, 17, result.stderr)
        self.assertIn("image=t3vqdbd1qitoz:local", result.stdout)

    def test_container_must_have_the_expected_boundary_before_start(self):
        commands = """
docker_host() {
  case "$1" in
    create) printf '%s\\n' "$@" > "$scratch/argv" ;;
    inspect) echo "$INSPECT" ;;
    start) touch "$scratch/started" ;;
  esac
}
image=trusted
start_sandbox smoke none
"""
        cases = (
            (CONTAINER, True),
            ({**CONTAINER, "Mounts": [{"Source": "/var/run/docker.sock"}]}, False),
            ({**CONTAINER, "Config": {**CONTAINER["Config"], "Env": ["SYSTEM_ACCESSTOKEN=fixture"]}}, False),
            ({**CONTAINER, "HostConfig": {**CONTAINER["HostConfig"], "NetworkMode": "host"}}, False),
            ({**CONTAINER, "HostConfig": {**CONTAINER["HostConfig"], "PidMode": "host"}}, False),
            ({**CONTAINER, "HostConfig": {**CONTAINER["HostConfig"], "Privileged": True}}, False),
            ({**CONTAINER, "HostConfig": {**CONTAINER["HostConfig"], "CapAdd": ["SYS_ADMIN"]}}, False),
        )
        for config, should_start in cases:
            with self.subTest(config=config):
                result = self.run_host(commands, INSPECT=json.dumps([config]))
                self.assertEqual(result.returncode == 0, should_start, result.stderr)
                self.assertEqual((self.root / "started").exists(), should_start)
        args = (self.root / "argv").read_text().splitlines()
        self.assertNotIn("--volume", args)
        self.assertNotIn("--mount", args)
        self.assertNotIn("--env", args)
        self.assertEqual(args[args.index("--network") + 1], "none")

    def test_build_firewall_blocks_agent_and_azure_metadata_before_public_egress(self):
        result = self.run_host('sudo() { cat; }; isolation=t3test; install_firewall')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('iifname "t3test" drop\n  }\n  chain forward', result.stdout)
        self.assertIn('iifname "t3test" meta nfproto ipv6 drop', result.stdout)
        allowed = result.stdout.index("tcp dport { 80, 443 } accept")
        for blocked in ("168.63.129.16", "169.254.0.0/16", "10.0.0.0/8", "192.168.0.0/16"):
            self.assertLess(result.stdout.index(blocked), allowed)

    def test_lockfile_repair_requires_its_diagnostic_and_an_ordinary_exit(self):
        log = self.root / "install.log"
        for status, message, repairable in (
            (1, "Error: ERR_PNPM_OUTDATED_LOCKFILE", True),
            (1, "Error: ERR_PNPM_INCONSISTENT_PATCH_HASH", True),
            (137, "Error: ERR_PNPM_OUTDATED_LOCKFILE", False),
            (1, "Error: ERR_PNPM_META_FETCH_FAIL EAI_AGAIN", False),
            (1, "Error: ERR_PNPM_OUTDATED_LOCKFILE\nrequest timed out", False),
        ):
            with self.subTest(message=message, status=status):
                log.write_text(message + "\n")
                result = self.run_host(f'candidate_lockfile_error {status} "$scratch/install.log"')
                self.assertEqual(result.returncode == 0, repairable)

    def test_translation_repair_requires_missing_catalog_diagnostic(self):
        log = self.root / "translations.log"
        for status, message, allowed in (
            (1, 'apps/web: pl.json is missing abc "Beads"', True),
            (1, 'apps/mobile: pl.json is missing abc "Issues"', True),
            (137, 'apps/web: pl.json is missing abc "Beads"', False),
            (1, 'apps/web: pl.json is missing abc "Beads"\nENOSPC', False),
            (1, 'apps/web: abc "New text" is missing from en.json', False),
            (1, 'TypeError: translation generator crashed', False),
        ):
            with self.subTest(message=message, status=status):
                log.write_text(message + "\n")
                result = self.run_host(f'candidate_translation_error {status} "$scratch/translations.log"')
                self.assertEqual(result.returncode == 0, allowed)

    def test_readiness_miss_timeout_and_occupied_port_fail_without_repair(self):
        for env in (
            {"HTTP_STATUS": "503"},
            {"HTTP_STATUS": "200", "HTTP_EXIT": "28"},
            {"PORT_EXIT": "0"},
            {"VERSION_EXIT": "124"},
            {"VERSION_EXIT": "1"},
            {"VERSION_OUTPUT": "EADDRINUSE"},
        ):
            with self.subTest(env=env):
                result = self.run_host(FAKE_SMOKE, **env)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertNotIn(RESULT, result.stdout + result.stderr)

    def test_host_reports_only_positive_archive_and_executable_findings(self):
        for env, expected in (
            ({}, "passed"),
            ({"LAYOUT": "missing"}, "smoke-archive"),
            ({"VERSION_OUTPUT": "unexpected version"}, "smoke-executable"),
        ):
            with self.subTest(expected=expected):
                result = self.run_host(FAKE_SMOKE, **env)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                results = [line for line in result.stdout.splitlines() if RESULT in line]
                self.assertEqual(results, [RESULT + expected])
        replacement = self.run_host(FAKE_SMOKE, LAYOUT="missing", T3_REPORT_CANDIDATE_FAILURE="False")
        self.assertNotEqual(replacement.returncode, 0)
        self.assertNotIn(RESULT, replacement.stdout)

    def test_candidate_git_dir_is_removed_after_transfer_when_cleanup_enabled(self):
        script = '''
git() { echo "$T3_SOURCE_COMMIT"; }
candidate_version() { echo 1.2.3-nightly.20261124.42; }
install_firewall() { :; }
start_sandbox() { :; }
cleanup_validation() { :; }
docker_host() {
  case "$1" in
    build) cat >/dev/null ;;
    network) ;;
    exec)
      if [[ " $* " == *" /usr/bin/tar "* ]]; then
        cat >/dev/null
        return "${TAR_EXIT:-0}"
      fi
      if [[ " $* " == *" core.bare false"* ]]; then
        if [[ -e "$T3_CANDIDATE_GIT_DIR" ]]; then
          echo "candidate-git-dir=present"
        else
          echo "candidate-git-dir=removed"
        fi
        return 19
      fi
      ;;
  esac
}
validate_candidate
'''
        for name, extra_env, expected_code, expected_exists, expected_marker in (
            ("cleanup-enabled", {"T3_CLEANUP_CANDIDATE_GIT_DIR": "true"}, 19, False, "candidate-git-dir=removed"),
            ("cleanup-disabled", {}, 19, True, "candidate-git-dir=present"),
            ("transfer-failed", {"T3_CLEANUP_CANDIDATE_GIT_DIR": "true", "TAR_EXIT": "23"}, 23, True, None),
        ):
            with self.subTest(case=name):
                bare_dir = self.root / f"candidate-{name}.git"
                (bare_dir / "objects").mkdir(parents=True)
                (bare_dir / "HEAD").write_text("ref: refs/heads/main\n")
                result = self.run_host(
                    script,
                    T3_CANDIDATE_GIT_DIR=str(bare_dir),
                    T3_RUN_NUMBER="42",
                    **extra_env,
                )
                self.assertEqual(result.returncode, expected_code, result.stdout + result.stderr)
                self.assertEqual(bare_dir.exists(), expected_exists)
                if expected_marker is not None:
                    self.assertIn(expected_marker, result.stdout)

    def test_validation_steps_reclaim_hosted_disk_space_and_enable_candidate_git_cleanup(self):
        steps = (VALIDATE.with_name("upstream-sync-validation-steps.yml")).read_text()
        reclaim_idx = steps.index("Reclaim hosted runner disk space for isolated validation")
        fetch_idx = steps.index("Fetch the exact candidate without checking it out")
        self.assertLess(reclaim_idx, fetch_idx)
        for path in (
            "/usr/local/lib/android",
            "/usr/share/dotnet",
            "/opt/ghc",
            "/usr/local/.ghcup",
            "/usr/share/swift",
            "/opt/hostedtoolcache/CodeQL",
            "/usr/local/share/boost",
        ):
            self.assertIn(path, steps)
        self.assertIn("df -h /", steps)
        self.assertIn('T3_CLEANUP_CANDIDATE_GIT_DIR: "true"', steps)


if __name__ == "__main__":
    unittest.main(verbosity=2)
