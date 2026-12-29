#!/usr/bin/env bash
set -euo pipefail
umask 077

emit_report() {
  [[ -f "$directory/work/turn.json" ]] || return 0
  # Only public question fields are copied, never provider logs, answers or credentials.
  if ! runuser -u t3 -- timeout 5 python3 - "$directory/work" > "$directory/worker-report.json" <<'PYREPORT'
import re
import json
import sqlite3
import sys
from pathlib import Path

work = Path(sys.argv[1])
with (work / "turn.json").open() as source:
    data = json.loads(source.read(1048576))
report = {key: data.get(key) for key in ("threadId", "runId", "status", "reply")}
report["questions"] = []
try:
    with (work / "format-failure.json").open() as source:
        failure = json.loads(source.read(1025))
    if (failure.get("stage") in ("select-paths", "read-catalogs", "read-pins", "select-node",
                                 "install-formatter", "verify-formatter", "format-files",
                                 "verify-content", "stage-files")
            and failure.get("cause") in ("operation-incomplete", "invalid-data", "tool-not-found",
                                         "command-failed", "filesystem-error", "unexpected-error")):
        report["formattingFailure"] = {key: failure[key] for key in ("stage", "cause")}
        if type(failure.get("exitCode")) is int and -255 <= failure["exitCode"] <= 255:
            report["formattingFailure"]["exitCode"] = failure["exitCode"]
        catalog = failure.get("catalog")
        if (isinstance(catalog, dict) and failure["cause"] == "invalid-data"
                and failure["stage"] in ("read-catalogs", "verify-content")
                and isinstance(catalog.get("path"), str) and len(catalog["path"]) <= 200
                and re.fullmatch(r"apps/(web|mobile|desktop)/src/i18n/translations/[a-zA-Z-]+\.json", catalog["path"])
                and catalog.get("reason") in ("json-syntax", "duplicate-key", "non-object", "invalid-encoding")
                and isinstance(catalog.get("sha256"), str)
                and re.fullmatch(r"[0-9a-f]{64}", catalog["sha256"])):
            detail = {key: catalog[key] for key in ("path", "reason", "sha256")}
            if (catalog["reason"] == "json-syntax" and
                    all(type(catalog.get(key)) is int and 1 <= catalog[key] <= 2097153
                        for key in ("line", "column"))):
                detail.update({key: catalog[key] for key in ("line", "column")})
            report["formattingFailure"]["catalog"] = detail
except (OSError, ValueError, AttributeError, TypeError):
    pass
try:
    db = work / "t3-home/userdata/statev2.sqlite"
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=1) as connection:
        rows = connection.execute("""
            SELECT substr(item.payload_json, 1, 24577) FROM orchestration_v2_projection_turn_items item
            JOIN orchestration_v2_projection_runtime_requests request
              ON request.runtime_request_id = json_extract(item.payload_json, '$.requestId')
              AND request.thread_id = item.thread_id AND request.node_id = item.node_id
            WHERE item.thread_id = ? AND item.run_id = ?
              AND item.type = 'user_input_request' AND request.status = 'pending'
              AND request.kind = 'user_input'
            ORDER BY item.ordinal LIMIT 17
        """, (data.get("threadId"), data.get("runId"))).fetchall()
        for row, in rows:
            item = json.loads(row)
            questions = [{key: question[key] for key in ("id", "header", "question", "options", "multiSelect", "allowCustomAnswer", "initialAnswer", "required")
                          if key in question} for question in item["questions"]]
            for question in questions:
                question["options"] = [{key: option[key] for key in ("label", "description", "value", "preview") if key in option}
                                       for option in question.get("options", [])]
            report["questions"].append({"requestId": item["requestId"], "questions": questions})
        if data.get("status") == "waiting" and not report["questions"]:
            report["captureError"] = "Worker needs input but no pending question text was found"
        if len(rows) > 16:
            raise ValueError("too many questions")
except (sqlite3.Error, KeyError, TypeError, ValueError):
    report["captureError"] = "Pending questions could not be fully captured; inspect the failed run before acting"
encoded = json.dumps(report, ensure_ascii=True).encode()
if len(encoded) > 24576:
    encoded = json.dumps({"threadId": data.get("threadId"), "runId": data.get("runId"),
                          "status": data.get("status"),
                          "formattingFailure": report.get("formattingFailure"),
                          "captureError": "Worker report exceeds the 24 KiB limit; no answer may be applied"}).encode()
sys.stdout.buffer.write(encoded)
PYREPORT
  then
    printf '%s\n' '{"captureError":"Worker question capture failed"}' > "$directory/worker-report.json"
  fi
}

finish_failed_guest() {
  emit_report
  if systemctl is-active --quiet "$unit"; then
    systemctl stop "$unit"
  fi
  # Retain only the bounded report until the hosted collector's cleanup runs.
  rm -rf -- "$directory/work" "$directory/input.bundle" "$directory/input.zip" \
    "$directory/worker.sh" "$directory/worker.log" "$directory/candidate.pack" "$directory/decision.json"
}

guest_error() {
  printf 'T3_REPAIR_ERROR %s\n' "$*"
  exit 1
}

[[ "$T3_SYNC_NAME" =~ ^t3-upstream-[0-9]+-[0-9]+$ ]]
directory="/srv/t3/$T3_SYNC_NAME"
unit="$T3_SYNC_NAME.service"

remove_checkout() {
  if systemctl is-active --quiet "$unit"; then
    systemctl stop "$unit"
  fi
  rm -rf -- "$directory"
}

case "$T3_SYNC_ACTION" in
  cleanup)
    remove_checkout
    exit
    ;;
  report)
    if [[ -f "$directory/worker-report.json" ]]; then
      read -r checksum _ < <(sha256sum "$directory/worker-report.json")
      printf 'T3_REPORT_OK %s %s\n' "$checksum" "$(stat -c %s "$directory/worker-report.json")"
    else
      printf 'T3_REPORT_NONE\n'
    fi
    exit
    ;;
  report-read)
    [[ "$T3_SYNC_PART" =~ ^[0-9]{1,2}$ ]]
    part=$((10#$T3_SYNC_PART * 2))
    dd if="$directory/worker-report.json" bs=2800 skip="$part" count=1 status=none | base64 -w0
    dd if="$directory/worker-report.json" bs=2800 skip="$((part + 1))" count=1 status=none | base64 -w0 >&2
    exit
    ;;
  read)
    [[ "$T3_SYNC_PART" =~ ^[0-9]{1,3}$ ]]
    # Run Command retains at most 4 KiB per stream. Each half fits after Base64 encoding.
    part=$((10#$T3_SYNC_PART * 2))
    dd if="$directory/candidate.pack" bs=2800 skip="$part" count=1 status=none | base64 -w0
    dd if="$directory/candidate.pack" bs=2800 skip="$((part + 1))" count=1 status=none | base64 -w0 >&2
    exit
    ;;
  repair) ;;
  *) guest_error 'unknown guest action' ;;
esac

mountpoint -q /srv/t3
mkdir -m 0711 "$directory"
trap finish_failed_guest EXIT
install -d -o t3 -g t3 -m 0700 "$directory/work"
if ! python3 - "$directory" 2>/dev/null <<'PY'
import hashlib
import json
import os
import shutil
import sys
import urllib.request
import zipfile
from pathlib import Path, PurePosixPath

directory = Path(sys.argv[1])
url = os.environ["T3_SYNC_DOWNLOAD"]
if not url.startswith("https://"):
    sys.exit(1)
archive = directory / "input.zip"
bundle = directory / "input.bundle"
with urllib.request.urlopen(url, timeout=90) as source, archive.open("wb") as dest:
    shutil.copyfileobj(source, dest)
with zipfile.ZipFile(archive) as zipped, bundle.open("wb") as dest:
    member, = (name for name in zipped.namelist() if PurePosixPath(name).name == "input.bundle")
    with zipped.open(member) as source:
        shutil.copyfileobj(source, dest)
    decision_sha = os.environ.get("T3_SYNC_DECISION_SHA256", "")
    if decision_sha:
        decision_member, = (name for name in zipped.namelist() if PurePosixPath(name).name == "decision.json")
        with zipped.open(decision_member) as source:
            payload = source.read(65537)
        if len(payload) > 65536 or hashlib.sha256(payload).hexdigest() != decision_sha:
            sys.exit(1)
        record = json.loads(payload)["record"]
        if record["pins"]["candidate"] != os.environ["T3_SYNC_BASELINE"] or record["status"] != "ready":
            sys.exit(1)
        decision = directory / "decision.json"
        decision.write_bytes(payload)
        decision.chmod(0o444)
with bundle.open("rb") as source:
    if hashlib.file_digest(source, "sha256").hexdigest() != os.environ["T3_SYNC_CHECKSUM"]:
        sys.exit(1)
archive.unlink()
bundle.chmod(0o444)
PY
then
  guest_error 'input download or checksum failed'
fi

cat > "$directory/worker.sh" <<'WORKER'
#!/usr/bin/env bash
set -euo pipefail
work=$1 base=$2 upstream=$3 baseline=$4 mode=$5 failure=$6
deadline=$((SECONDS + 1290))
cd "$work"
git -c init.defaultBranch=merge init -q checkout
cd checkout
git config core.hooksPath /dev/null
git fetch -q "$work/../input.bundle" refs/t3-upstream/input:refs/t3-upstream/input
test "$(git rev-parse refs/t3-upstream/input)" = "$baseline"
test "$(git show -s --format=%P "$baseline")" = "$base $upstream"
if [[ -z "$failure" ]]; then
  git checkout -q --detach "$base"
  merge_status=0
  git -c user.name='T3 Code upstream sync' -c user.email='t3code-upstream-sync@users.noreply.github.com' \
    merge --no-commit --no-ff "$upstream" || merge_status=$?
  test "$merge_status" = 1
  test "$(git rev-parse MERGE_HEAD)" = "$upstream"
  test -n "$(git ls-files -u)"
  expected_head=$base
  title='Repair Azure upstream merge conflicts'
  prompt=$(cat <<PROMPT
Task: Sync upstream and prepare a full-send candidate

This is the conflict-resolution step of sync-upstream for one bounded batch. The disposable checkout has Azure target $base and is merging pinned public upstream $upstream.
Follow AGENTS.md. Inspect both parents and the merge base. Keep upstream's structure and reapply the fork's behavior, including Beads and issue links, where both can coexist. For locale JSON files under apps/*/src/i18n/translations/, preserve upstream's exact key order and append fork-only keys at the end; never sort locale JSON keys alphabetically. Resolve and stage every conflict. Use focused checks where practical.
Azure handles the full-send steps after your turn: frozen install, changed-file checks, archive build, protected PR and completion on main. Leave HEAD and MERGE_HEAD in place. Do not commit, push, change other workspaces, launch another agent, or edit Azure pipeline or pilot configuration.
If preserving the fork requires a product choice, leave the conflict and ask a native input question with the user-visible consequence and options. If you cannot resolve the batch for another reason, report the specific blocker. Azure will stop without changing main.
PROMPT
)
else
  test "$mode" = repair
  case "$failure" in
    translation-catalog) reason='Locale catalogs are missing translations for existing English strings. Run vp run i18n:check to identify them. Add faithful translations only in non-English locale JSON files; preserve placeholders and plural forms, existing entries and product behavior.' ;;
    dependency-lockfile) reason='Frozen dependency installation rejected the pnpm workspace lockfile.' ;;
    smoke-archive) reason='The Linux CLI smoke test found a required file missing from the archive.' ;;
    smoke-libatomic) reason='The Linux CLI smoke test could not load the bundled libatomic.' ;;
    smoke-executable) reason='The Linux CLI smoke test failed the version or service launcher check.' ;;
    *) exit 1 ;;
  esac
  git checkout -q --detach "$baseline"
  expected_head=$baseline
  title='Repair failed Azure upstream candidate'
  prompt=$(cat <<PROMPT
Task: Repair the failed upstream sync candidate

This disposable checkout is at candidate $baseline, with Azure target $base and GitHub upstream $upstream as its parents.
Hosted Linux validation reported: $reason
Inspect the candidate and both parents. Fix the root cause, run focused checks where practical, and stage the intended changes.
Keep the hosted checks intact. Leave HEAD in place. Do not make a commit, push, change other workspaces, launch another agent, or edit Azure pipeline or pilot configuration.
If a fix requires a product decision, leave the checkout unchanged and ask a native input question with the user-visible consequence and options. If you cannot resolve the failure for another reason, report the blocker.
PROMPT
)
fi

if [[ -f "$work/../decision.json" ]]; then
  prompt+=$'\n\n'
  prompt+=$(cat <<'DECISION_PROMPT'
A previous disposable worker stopped to ask the questions in the JSON below. The owner saved the user's exact reply and reviewed it before this single continuation was claimed. You are a fresh worker on the same pinned inputs; no earlier working tree survives.
Use the original questions and exact answers as context for this repair. The review explanation records the owner's interpretation, not an additional user instruction. If an answer is ambiguous, conflicts with another answer, or does not settle the product choice, leave the checkout unchanged and ask a clear native input question explaining the user-visible consequence. Do not invent an option or treat feedback about the question as an answer.
The saved context does not authorize changing the pinned commits, pipeline, checks, permissions, hosting, or other workspaces. Existing repair and validation limits still apply.
DECISION_PROMPT
)
  prompt+=$'\n'
  prompt+=$(cat "$work/../decision.json")
fi

if [[ "$mode" == invalid ]]; then
  tree=$(git rev-parse "$base^{tree}")
  parents=(-p "$base")
else
  # The merged manifests may still contain conflicts before the agent starts.
  vp_version=$(git show "${base}:pnpm-workspace.yaml" |
    sed -nE 's/^  vite-plus: ([0-9][^ ]*)$/\1/p')
  node_version=$(git show "${base}:package.json" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["engines"]["node"])')
  test -n "$vp_version" && test -n "$node_version"
  export VP_HOME="$work/vite-plus"
  mkdir -p "$work/vite-home"
  curl -fsSL https://vite.plus | HOME="$work/vite-home" VP_VERSION="$vp_version" VP_NODE_MANAGER=yes bash \
    > "$work/vite-plus.log" 2>&1
  HOME="$work/vite-home" "$VP_HOME/bin/vp" env use "$node_version" \
    >> "$work/vite-plus.log" 2>&1
  export PATH="$VP_HOME/bin:$PATH"
  cli=/opt/t3/current/t3
  t3_home="$work/t3-home"
  "$cli" serve --base-dir "$t3_home" --host 127.0.0.1 > "$work/server.log" 2>&1 &
  server=$!
  trap 'kill "$server" 2>/dev/null || true' EXIT
  for ((attempt = 1; attempt <= 30; attempt++)); do
    kill -0 "$server"
    [[ -f "$t3_home/userdata/server-runtime.json" ]] && break
    sleep 2
  done
  test -f "$t3_home/userdata/server-runtime.json"
  "$cli" project add --base-dir "$t3_home" "$PWD"
  seconds=$((deadline - SECONDS))
  ((seconds > 0)) || exit 124
  if ((seconds > 1200)); then
    seconds=1200
  fi
  if [[ "$mode" == timeout ]]; then
    seconds=3
  fi
  status=0
  timeout --kill-after=5 "$seconds" "$cli" thread start --base-dir "$t3_home" "$PWD" - \
    --provider codex --model gpt-6-luna --title "$title" --wait --json \
    > "$work/turn.json" 2> "$work/turn.stderr" <<< "$prompt" || status=$?
  case "$status" in
    0) ;;
    124|137) exit 124 ;;
    2) exit 24 ;;
    *) exit 21 ;;
  esac
  test "$mode" != timeout
  test "$(git rev-parse HEAD)" = "$expected_head"
  if [[ -z "$failure" ]]; then
    test "$(git rev-parse MERGE_HEAD)" = "$upstream"
  else
    ! git rev-parse --verify --quiet MERGE_HEAD >/dev/null || exit 22
  fi
  test -z "$(git ls-files -u)" || exit 22
  if ! HOME="$work/vite-home" vp install --lockfile-only --frozen-lockfile \
    > "$work/lockfile-check.log" 2>&1; then
    if ! grep -Eq 'ERR_PNPM_(INCONSISTENT_PATCH_HASH|LOCKFILE_CONFIG_MISMATCH|LOCKFILE_MISSING_DEPENDENCY)' \
      "$work/lockfile-check.log"; then
      exit 25
    fi
    HOME="$work/vite-home" vp install --lockfile-only --no-frozen-lockfile --fix-lockfile \
      > "$work/lockfile-fix.log" 2>&1 || exit 25
    HOME="$work/vite-home" vp install --lockfile-only --frozen-lockfile \
      > "$work/lockfile-check.log" 2>&1 || exit 25
    git add pnpm-lock.yaml
  fi
  git diff --quiet || exit 23
  seconds=$((deadline - SECONDS))
  ((seconds > 0)) || exit 124
  if ! HOME="$work/vite-home" timeout --kill-after=5 "$seconds" python3 - "$baseline" "$work/formatter" \
    > "$work/format.log" 2>&1 <<'PYFORMAT'
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

diagnostic = Path(sys.argv[2]).parent / "format-failure.json"
stage = "select-paths"

class CatalogError(ValueError):
    def __init__(self, path, raw, reason, **location):
        super().__init__("Locale catalog contains duplicate keys" if reason == "duplicate-key" else "Locale catalog rejected")
        self.detail = {"path": path, "reason": reason,
                       "sha256": hashlib.sha256(raw).hexdigest(), **location}

def phase(name):
    global stage
    stage = name
    diagnostic.write_text(json.dumps({"stage": stage, "cause": "operation-incomplete"}))

def failed(kind, error, traceback):
    cause = ("command-failed" if isinstance(error, subprocess.CalledProcessError) else
             "tool-not-found" if isinstance(error, FileNotFoundError) else
             "filesystem-error" if isinstance(error, OSError) else
             "invalid-data" if isinstance(error, (ValueError, KeyError, TypeError)) else
             "unexpected-error")
    record = {"stage": stage, "cause": cause}
    if isinstance(error, CatalogError):
        record["catalog"] = error.detail
    if isinstance(error, subprocess.CalledProcessError):
        record["exitCode"] = error.returncode
    diagnostic.write_text(json.dumps(record))
    sys.__excepthook__(kind, error, traceback)

sys.excepthook = failed
phase(stage)

def git(*args):
    return subprocess.check_output(["git", *args], text=True)

changed = git("diff", "--cached", "--name-only", "--diff-filter=AM", "-z", sys.argv[1]).split("\0")
catalogs = [path for path in changed
            if re.fullmatch(r"apps/(web|mobile|desktop)/src/i18n/translations/[a-zA-Z-]+\.json", path)]
sources = [path for path in changed if re.fullmatch(r"apps/(web|mobile|desktop)/src/.+\.tsx", path)]
paths = catalogs + sources
if not paths:
    diagnostic.unlink()
    sys.exit(0)

for path in paths:
    file = Path(path)
    if len(path) > 200 or file.is_symlink() or not file.is_file() or file.stat().st_size > 2 * 1024 * 1024:
        raise ValueError("Formatting requires a bounded regular file")

def catalog(path):
    raw = Path(path).read_bytes()
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise CatalogError(path, raw, "duplicate-key")
        return result
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique)
    except UnicodeDecodeError:
        raise CatalogError(path, raw, "invalid-encoding") from None
    except json.JSONDecodeError as error:
        raise CatalogError(path, raw, "json-syntax", line=error.lineno, column=error.colno) from None
    if not isinstance(value, dict):
        raise CatalogError(path, raw, "non-object")
    return json.dumps(value, ensure_ascii=True)

phase("read-catalogs")
before = {path: catalog(path) for path in catalogs}
phase("read-pins")
version = re.search(r"^  vite-plus: ([0-9]+\.[0-9]+\.[0-9]+)$", git("show", ":pnpm-workspace.yaml"), re.M)
if not version:
    raise ValueError("Candidate formatter version is not pinned")
version = version[1]
node_version = json.loads(git("show", ":package.json"))["engines"]["node"]
phase("select-node")
subprocess.run(["vp", "env", "use", node_version], check=True)
package = Path("node_modules/vite-plus")
if not package.exists():
    phase("install-formatter")
    tool = Path(sys.argv[2])
    tool.mkdir()
    (tool / "package.json").write_text('{"private":true}\n')
    subprocess.run(["npm", "install", "--prefix", str(tool), "--ignore-scripts", "--no-package-lock",
                    "--no-audit", "--no-fund", "vite-plus@" + version], cwd=tool, check=True)
    package.parent.mkdir(exist_ok=True)
    package.symlink_to(tool / "node_modules/vite-plus", target_is_directory=True)
phase("verify-formatter")
if json.loads((package / "package.json").read_text())["version"] != version:
    raise ValueError("Installed formatter does not match candidate pin")
phase("format-files")
subprocess.run(["node", str(package / "bin/vp"), "fmt", *paths], check=True)
phase("verify-content")
if any(catalog(path) != before[path] for path in catalogs):
    raise ValueError("Locale formatting changed translation content")
phase("stage-files")
subprocess.run(["git", "add", "--", *paths], check=True)
diagnostic.unlink()
print(f"Formatted {len(sources)} repaired TSX files and {len(catalogs)} locale catalogs; translation content preserved.")
PYFORMAT
  then
    exit 26
  fi
  git diff --quiet || exit 23
  tree=$(git write-tree)
  parents=(-p "$base" -p "$upstream")
fi

commit=$(git -c user.name='T3 Code upstream sync' -c user.email='t3code-upstream-sync@users.noreply.github.com' \
  commit-tree "$tree" "${parents[@]}" -m 'chore: repair T3 Code upstream merge')
# Transfer a gzipped binary diff against the baseline tree instead of a thin Git pack.
# Thin packs fail to delta-compress large locale catalogs that share path tails across web and mobile.
python3 - "$baseline" "$commit" "$tree" "$work/candidate.pack" <<'PYPACK'
import base64
import gzip
import json
import subprocess
import sys
from pathlib import Path

baseline, commit, tree, output = sys.argv[1:5]
raw_commit = subprocess.check_output(["git", "cat-file", "commit", commit])
patch = subprocess.check_output(
    ["git", "-c", "core.autocrlf=false", "diff", "--binary", "--full-index", "--no-renames", baseline, commit]
)
header = json.dumps({
    "format": "t3-patch-v1",
    "commit": commit,
    "tree": tree,
    "rawCommit": base64.b64encode(raw_commit).decode("ascii"),
}, separators=(",", ":")).encode("utf-8") + b"\n"
Path(output).write_bytes(gzip.compress(header + patch, compresslevel=9, mtime=0))
PYPACK
printf '%s\n' "$commit" > "$work/candidate.commit"
WORKER

chmod 0555 "$directory/worker.sh"
status=0
systemd-run --quiet --wait --pipe --collect --unit "$unit" --uid=t3 --gid=t3 \
  --property=RuntimeMaxSec=1350 --property=TimeoutStopSec=8 --property=ProtectSystem=strict \
  --property=PrivateTmp=true --property=NoNewPrivileges=true \
  --property="ReadWritePaths=$directory/work /srv/t3/home/.codex" \
  --setenv=HOME=/srv/t3/home --setenv=PATH=/usr/local/bin:/usr/bin:/bin \
  --setenv=DISABLE_AUTOUPDATER=1 \
  "$directory/worker.sh" "$directory/work" "$T3_SYNC_BASE" "$T3_SYNC_UPSTREAM" \
  "$T3_SYNC_BASELINE" "$T3_SYNC_MODE" "${T3_SYNC_FAILURE:-}" > "$directory/worker.log" 2>&1 || status=$?
case "$status" in
  0) ;;
  124|137) guest_error 't3 turn timed out' ;;
  21)
    # Provider diagnostics may contain credentials. Only emit recognized error categories.
    reason=$(runuser -u t3 -- timeout 5 python3 - "$directory/work" 2>/dev/null <<'PY' || true
import json
import re
import sys
from pathlib import Path

work = Path(sys.argv[1])
with (work / "turn.stderr").open(errors="replace") as source:
    error = source.read(65536)
with (work / "turn.json").open(errors="replace") as source:
    try:
        error += "\n" + (json.loads(source.read(65536)).get("error") or "")
    except ValueError:
        pass
for pattern, message in (
    (r"read-only file system|os error 30", "read only filesystem"),
    (r"permission denied|operation not permitted|os error 13", "permission denied"),
    (r"not authenticated|unauthorized|login required|authentication failed", "provider authentication failed"),
    (r"usage limit|rate.limit|too many requests|quota exceeded", "provider usage limit"),
    (r"model.*(?:not found|does not exist|not supported|unavailable)", "provider model unavailable"),
    (r"no available provider|no provider.*available|provider.*not ready", "provider unavailable"),
    (r"could not reach|connection refused|server is not running", "t3 server unavailable"),
):
    if re.search(pattern, error, re.IGNORECASE):
        print(message)
        break
PY
)
    guest_error "t3 turn failed ${reason:-without a recognized diagnostic}"
    ;;
  22) guest_error 'unresolved merge paths remain' ;;
  23) guest_error 'unstaged tracked changes remain' ;;
  24) guest_error 't3 turn requested input' ;;
  25) guest_error 'lockfile consistency check or repair failed' ;;
  26) guest_error 'repaired file formatting or content verification failed' ;;
  *) guest_error 'guest checkout or t3 worker failed' ;;
esac

emit_report

# Read workspace files as t3. The model controls that directory.
runuser -u t3 -- timeout 5 head -c 1048577 "$directory/work/candidate.pack" > "$directory/candidate.pack"
size=$(stat -c %s "$directory/candidate.pack")
((size > 0 && size <= 1048576)) || guest_error 'candidate pack exceeds the transfer limit'
commit=$(runuser -u t3 -- timeout 5 head -c 42 "$directory/work/candidate.commit")
[[ "$commit" =~ ^[0-9a-f]{40}$ ]] || guest_error 'invalid candidate id'
if [[ "$T3_SYNC_MODE" == repair ]]; then
  if ! runuser -u t3 -- timeout 5 python3 -c '
import json
import re
import sys

turn = json.load(sys.stdin)
ids = (turn["threadId"], turn["runId"])
if turn["status"] != "completed" or not all(re.fullmatch(r"[\w:%.-]{1,300}", id, re.ASCII) for id in ids):
    sys.exit(1)
print("T3_TURN", *ids)
' < <(runuser -u t3 -- timeout 5 head -c 1048576 "$directory/work/turn.json") 2>/dev/null; then
    guest_error 'completed t3 turn evidence missing'
  fi
fi
read -r checksum _ < <(sha256sum "$directory/candidate.pack")
printf 'T3_REPAIR_OK %s %s %s\n' "$commit" "$checksum" "$size"
trap - EXIT
