"""Exercise trusted Linux validation with local stand-ins for hosted build tools."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

BUILD = Path(__file__).with_name("linux-server-build.sh").resolve()
RESULT = "##vso[task.setvariable variable=validationResult;isOutput=true]"
TOOLS = """#!/usr/bin/env bash
set -euo pipefail
case "${0##*/}:$1" in
  sudo:apt-get)
    if [[ -n "${BOOTSTRAP_ERROR:-}" ]]; then
      echo "$BOOTSTRAP_ERROR" >&2
      exit 1
    fi
    ;;
  curl:*) echo 'exit 0' ;;
  vp:install)
    if [[ -n "${INSTALL_ERROR:-}" ]]; then
      echo "$INSTALL_ERROR" >&2
      exit "${INSTALL_EXIT:-1}"
    fi
    ;;
  vp:env|vp:run) ;;
  cargo:build)
    mkdir -p native/resource-monitor/target/release
    touch native/resource-monitor/target/release/t3-resource-monitor
    ;;
  node:azure-pipelines/resolve-nightly-release.cjs) echo 'version=1.2.3-nightly.20261124.42' ;;
  node:scripts/update-release-package-versions.ts|node:scripts/apply-web-brand-assets.ts|node:apps/server/scripts/cli.ts) ;;
  node:scripts/build-cli-archive.ts)
    mkdir -p release-cli
    echo 'test archive' > release-cli/t3-1.2.3-nightly.20261124.42-linux-x64.tar.gz
    ;;
  node:scripts/smoke-cli-archive.ts)
    if [[ -n "${SMOKE_ERROR:-}" ]]; then
      echo "$SMOKE_ERROR" >&2
      exit 1
    fi
    ;;
  *) exit 99 ;;
esac
"""


class LinuxBuildTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory(prefix="t3-linux-build-test-")
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "candidate"
        self.source.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        (self.root / ".vite-plus/bin").mkdir(parents=True)
        self.output = self.root / "artifacts" / "t3-linux-server"
        tool = self.bin / "tool"
        tool.write_text(TOOLS)
        tool.chmod(0o700)
        for command in ("sudo", "curl", "cargo", "node"):
            (self.bin / command).symlink_to(tool)
        (self.root / ".vite-plus/bin/vp").symlink_to(tool)

        (self.source / "pnpm-workspace.yaml").write_text("catalog:\n  vite-plus: 1.4.0\n")
        (self.source / "package.json").write_text('{"engines":{"node":"26.13.1"}}')
        (self.source / ".env.example").write_text("".join(
            f"T3CODE_{key}=test\n" for key in (
                "CLERK_PUBLISHABLE_KEY", "CLERK_JWT_TEMPLATE", "CLERK_CLI_OAUTH_CLIENT_ID", "RELAY_URL",
            )
        ))
        self.git("init", "-q")
        self.git("add", ".")
        self.git("-c", "user.name=Build Fixture", "-c", "user.email=build@example.com", "commit", "-qm", "candidate")
        self.sha = self.git("rev-parse", "HEAD").strip()
        self.env = {
            **os.environ,
            "HOME": str(self.root),
            "PATH": f"{self.bin}:{os.environ['PATH']}",
            "T3_SOURCE_DIR": str(self.source),
            "T3_SOURCE_COMMIT": self.sha,
            "T3_SOURCE_REF": f"refs/heads/sync/azure-upstream/{self.sha}",
            "T3_RUN_NUMBER": "42",
            "AGENT_TEMPDIRECTORY": str(self.root),
            "BUILD_ARTIFACTSTAGINGDIRECTORY": str(self.output.parent),
            "SYSTEM_COLLECTIONURI": "https://dev.azure.com/test/",
            "SYSTEM_TEAMPROJECT": "build",
            "BUILD_BUILDID": "42",
            "AGENT_NAME": "fixture",
        }

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.source, text=True)

    def build(self, **env):
        return subprocess.run(["bash", str(BUILD)], cwd=self.root, capture_output=True, text=True,
                              env={**self.env, **env})

    def test_passing_candidate_produces_archive_and_exact_build_metadata(self):
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(RESULT + "passed", result.stdout)
        metadata = json.loads((self.output / "build-info.json").read_text())
        self.assertEqual(metadata["commit"], self.sha)
        self.assertEqual(metadata["branch"], f"sync/azure-upstream/{self.sha}")
        subprocess.run(["sha256sum", "--check", "SHA256SUMS"], cwd=self.output, check=True, capture_output=True)

    def test_candidate_browser_storage_ends_with_validation(self):
        shared = self.root / ".cache/ms-playwright/shared"
        shared.parent.mkdir(parents=True)
        shared.write_text("keep")
        browser_path = self.root / "browser-path"
        for command in ("node",):
            (self.bin / command).unlink()
            (self.bin / command).write_text("""#!/usr/bin/env bash
set -eu
browsers=${PLAYWRIGHT_BROWSERS_PATH:-$HOME/.cache/ms-playwright}
printf '%s' "$browsers" > "$BROWSER_PATH_FILE"
mkdir -p "$browsers"
printf 'browser' > "$browsers/installed"
exit "${BROWSER_INSTALL_EXIT:-0}"
""")
            (self.bin / command).chmod(0o700)
        vp = self.root / ".vite-plus/bin/vp"
        vp.unlink()
        vp.write_text("""#!/usr/bin/env bash
set -eu
test -f "${PLAYWRIGHT_BROWSERS_PATH:-$HOME/.cache/ms-playwright}/installed"
exit "${CHECK_EXIT:-0}"
""")
        vp.chmod(0o700)
        for install_exit, check_exit in ((0, 0), (0, 17), (23, 0)):
            with self.subTest(install_exit=install_exit, check_exit=check_exit):
                result = subprocess.run(
                    ["bash", "-c", 'source "$BUILD_SCRIPT"; check_candidate_changes'],
                    cwd=self.source, capture_output=True, text=True,
                    env={**self.env, "BUILD_SCRIPT": str(BUILD), "T3_SOURCE_BASE": self.sha,
                         "T3_BUILD_TEMP_DIR": str(self.root), "BROWSER_PATH_FILE": str(browser_path),
                         "BROWSER_INSTALL_EXIT": str(install_exit), "CHECK_EXIT": str(check_exit),
                         "PATH": f"{vp.parent}:{self.env['PATH']}"},
                )
                self.assertEqual(result.returncode, install_exit or check_exit, result.stderr)
                installed = Path(browser_path.read_text())
                self.assertNotEqual(installed, shared.parent)
                self.assertFalse(installed.exists(), "validation browser storage must be released")
                self.assertEqual(shared.read_text(), "keep")

    def test_regular_build_failures_publish_no_artifact_or_candidate_result(self):
        for env in (
            {"BOOTSTRAP_ERROR": "Could not resolve archive.ubuntu.com"},
            {"INSTALL_ERROR": f"Error: ERR_PNPM_OUTDATED_LOCKFILE\nprefix {RESULT}passed"},
            {"SMOKE_ERROR": "CLI archive smoke test failed while running --version: exit 1"},
        ):
            with self.subTest(env=env):
                result = self.build(**env)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertNotIn(RESULT, result.stdout)
                self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
