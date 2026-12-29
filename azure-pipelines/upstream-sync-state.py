#!/usr/bin/env python3
"""Keep repair claims and run outcomes in Azure Git, outside the disposable VM.

Uses the leased-ref publication pattern proved by the standalone decision trial.
Question replies are handled by upstream-sync-decision.py before a gated continuation.
"""

import hashlib
import json
import os
import re
import subprocess
import sys
import urllib.request
from pathlib import Path
from datetime import datetime, timezone

PREFIX = "refs/heads/sync/azure-upstream-control/"
SHA = r"[0-9a-f]{40}"
TARGET = r"refs/heads/(main|sync/azure-upstream-trial/[a-z0-9][a-z0-9-]{0,59})"


def git(*args, data=None, check=True):
    env = dict(os.environ)
    token = env.pop("SYSTEM_ACCESSTOKEN", "")
    if token:
        env.update(GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="http.extraheader",
                   GIT_CONFIG_VALUE_0=f"AUTHORIZATION: bearer {token}")
    result = subprocess.run(["git", "-c", "core.hooksPath=/dev/null", *args],
                            input=data, text=True, capture_output=True, env=env, timeout=120)
    if check and result.returncode:
        raise RuntimeError(f"Git {args[0]} failed (exit {result.returncode}); no credentials logged.")
    return result


def checked(value, pattern):
    if not re.fullmatch(pattern, value):
        raise ValueError("Invalid durable sync identity.")
    return value


def _read_record(ref, head):
    head = checked(head, SHA)
    size = int(git("cat-file", "-s", f"{head}:record.json").stdout)
    if not 0 < size <= (65536 if ref.startswith(PREFIX + "decisions/") else 32768):
        raise ValueError("Invalid durable sync record size.")
    return json.loads(git("show", f"{head}:record.json").stdout)


def read(ref):
    checked(ref, re.escape(PREFIX) + r"(repairs/[0-9a-f]{64}|runs/[1-9][0-9]*|reports/[1-9][0-9]*/[A-Za-z0-9_-]+|receipts/[0-9a-f]{64}|decisions/[0-9a-f]{64}|question-bindings/[0-9a-f]{64})")
    remote = git("ls-remote", "origin", ref).stdout.strip()
    if not remote:
        return None, None
    head = checked(remote.split()[0], SHA)
    git("fetch", "--no-tags", "origin", ref)
    return head, _read_record(ref, head)


def write(ref, record, previous=None, parents=()):
    payload = json.dumps(record, sort_keys=True, ensure_ascii=True) + "\n"
    if len(payload.encode()) > (65536 if ref.startswith(PREFIX + "decisions/") else 32768):
        raise ValueError("Durable sync record exceeds its size limit.")
    blob = git("hash-object", "-w", "--stdin", data=payload).stdout.strip()
    tree = git("mktree", data=f"100644 blob {blob}\trecord.json\n").stdout.strip()
    args = ["-p", previous] if previous else []
    for parent in parents:
        args.extend(["-p", checked(parent, SHA)])
    commit = git("-c", "user.name=T3 Code upstream sync", "-c",
                 "user.email=t3code-upstream-sync@users.noreply.github.com",
                 "commit-tree", tree, *args, "-m", "Record upstream sync state").stdout.strip()
    result = git("-c", "push.followTags=false", "push", "--no-verify",
                 f"--force-with-lease={ref}:{previous or ''}", "origin", f"{commit}:{ref}", check=False)
    if result.returncode:
        raise RuntimeError("Durable state publication lost its lease or failed; no repair is allowed.")
    return commit


def run_id():
    return checked(os.environ["BUILD_BUILDID"], r"[1-9][0-9]*")


def run_url(run):
    return f"https://dev.azure.com/Instablinds/t3code/_build/results?buildId={run}"


def identity(target, base, upstream, candidate):
    return {"target": checked(target, TARGET), "base": checked(base, SHA),
            "upstream": checked(upstream, SHA), "candidate": checked(candidate, SHA)}


def key(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def claim(target, base, upstream, candidate, failure):
    pins = identity(target, base, upstream, candidate)
    ref = PREFIX + "repairs/" + key(pins)
    head, record = read(ref)
    if head:
        raise RuntimeError(f"This exact candidate already reserved its one repair in {run_url(record['run'])}. "
                           "Inspect that result and submit a reviewed fix; automatic repair will not repeat.")
    if git("ls-remote", "origin", target).stdout.strip() != f"{base}\t{target}":
        raise RuntimeError("Target changed before the repair claim; start a fresh pinned sync.")
    record = {"schema": 1, "pins": pins, "run": run_id(), "failure": failure, "state": "repair-reserved"}
    write(ref, record)
    print(f"Reserved the single repair for {candidate}; durable record {ref}.")


def failure_detail(run, statuses, category):
    stage = next((name for name, result in statuses.items() if result in {"Failed", "Canceled"}), "validate")
    detail = {"stage": stage, "cause": f"Hosted {stage} job {statuses[stage].lower() or 'did not complete'}; inspect its log.",
              "evidenceUrl": run_url(run), "capture": "unavailable"}
    if stage == "validate" and category and category != "passed":
        detail["cause"] = f"Candidate validation reported {category}; inspect the failed job."
    token = os.environ.get("SYSTEM_ACCESSTOKEN", "")
    if not token:
        return detail
    url = f"https://dev.azure.com/Instablinds/t3code/_apis/build/builds/{run}/timeline?api-version=7.1"
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            payload = response.read(262145)
        if len(payload) > 262144:
            return detail
        records = json.loads(payload)["records"]
        names = {"prepare": "Prepare", "validate": "Validate", "repair": "RepairCandidate",
                 "replacement": "ValidateReplacement", "pr": "OpenPullRequest"}
        job = next(record for record in records if record.get("type") == "Job" and
                   record.get("identifier", "").startswith(f"UpstreamSync.{names[stage]}."))
        tasks = sorted((record for record in records if record.get("type") == "Task" and
                        record.get("parentId") == job["id"] and record.get("result") in {"failed", "canceled"}),
                       key=lambda record: record["order"])
        if not tasks:
            return detail
        task = tasks[0]
        job_id, task_id = (checked(item["id"], r"[0-9a-f-]{36}") for item in (job, task))
        detail["evidenceUrl"] += f"&view=logs&j={job_id}&t={task_id}"
        detail["capture"] = "task-log"
        # Timeline issues can include worker text or secrets. Persist only known host diagnostics.
        for issue in task.get("issues") or []:
            message = issue.get("message", "")
            if len(message) > 256:
                continue
            if re.fullmatch(r"Azure (GET|PUT|POST|DELETE) did not return a usable response \((TimeoutError|URLError|JSONDecodeError|ConnectionResetError|RemoteDisconnected)\)\.", message):
                detail["cause"] = message
                if message.startswith(("Azure PUT ", "Azure POST ")):
                    detail["cause"] += " Request acceptance is unknown; do not resubmit blindly."
            elif re.fullmatch(r"Azure returned HTTP [1-5][0-9]{2} for (GET|PUT|POST|DELETE)\.", message):
                detail["cause"] = message
            elif re.fullmatch(r"Timed out waiting for pilot command (repair|refresh|cleanup|part-[0-9]{1,3}|report(?:-[0-9]{1,3})?)\.", message):
                detail["cause"] = message + " No command was resubmitted."
            else:
                continue
            detail["capture"] = "host-diagnostic"
            break
    except (OSError, ValueError, KeyError, TypeError, AttributeError, StopIteration):
        # Failure reporting must still survive an unavailable Azure timeline.
        pass
    return detail


def next_action(state):
    return {
        "failed": "Inspect the linked failed job and repair report. Resolve product choices with Mat; submit a reviewed fix on the current target. Do not retry a consumed repair claim.",
        "validated-awaiting-policy": "Wait for the protected pull request checks and required review. Merge only after they pass; do not start another repair.",
        "no-candidate": "No candidate was produced. No repair or reply is needed for this run.",
        "recovered": "The pinned upstream commit is now in the target. No repair or reply is needed for this incident.",
    }[state]


def finalize():
    run = run_id()
    statuses = {name: os.environ.get("RESULT_" + name.upper(), "") for name in
                ("prepare", "validate", "repair", "replacement", "pr")}
    allowed = {"Succeeded", "SucceededWithIssues", "Failed", "Canceled", "Skipped", ""}
    if any(value not in allowed for value in statuses.values()):
        raise ValueError("Unexpected Azure job status.")
    target = checked(os.environ["TARGET_REF"], TARGET)
    candidate = os.environ.get("CANDIDATE_COMMIT", "")
    pins = identity(target, os.environ["CANDIDATE_BASE"], os.environ["UPSTREAM_COMMIT"], candidate) if candidate else None
    state = "failed"
    if statuses["pr"] == "Succeeded":
        state = "validated-awaiting-policy"
    elif statuses["prepare"] == "Succeeded" and statuses["validate"] == "Skipped":
        state = "no-candidate"
    failure = os.environ.get("VALIDATION_FAILURE", "")
    if failure not in {"", "passed", "dependency-lockfile", "translation-catalog", "smoke-archive", "smoke-libatomic", "smoke-executable"}:
        raise ValueError("Unexpected validation failure category.")
    record = {"schema": 1, "run": run, "url": run_url(run), "target": target, "pins": pins,
              "replacement": os.environ.get("REPLACEMENT_COMMIT", ""), "state": state,
              "failure": failure, "jobs": statuses, "owner": "daily upstream maintainer",
              "action": next_action(state),
              "reports": [line.split()[1] for line in git("ls-remote", "origin", PREFIX + "reports/" + run + "/*").stdout.splitlines()],
              "recordedAt": datetime.now(timezone.utc).isoformat()}
    decisions = os.environ.get("QUESTION_DECISIONS", "").split()
    if decisions:
        record["decisions"] = [PREFIX + "decisions/" + checked(value, r"[0-9a-f]{64}") for value in decisions]
    if record["replacement"]:
        checked(record["replacement"], SHA)
    ref = PREFIX + "runs/" + run
    head, previous = read(ref)
    if head and "failureDetail" in previous:
        record["failureDetail"] = previous["failureDetail"]
    elif not head and state == "failed":
        record["failureDetail"] = failure_detail(run, statuses, failure)
    if head:
        # A retry of the finalizer must not rewrite an earlier run outcome.
        compare = lambda item: {k: v for k, v in item.items() if k != "recordedAt"}
        if compare(previous) != compare(record):
            raise RuntimeError("Run outcome already recorded with different contents; inspect the original record.")
    else:
        write(ref, record)
    print(f"Durable upstream result: {state}; {record['url']}; {ref}")
    if state == "failed":
        raise RuntimeError("Upstream sync stopped. Durable failure evidence is available at the run link.")


def _read_prefetched(ref, head):
    if git("--no-lazy-fetch", "cat-file", "-e", f"{head}:record.json", check=False).returncode == 0:
        return _read_record(ref, head)
    return read(ref)[1]


def notices(target=None, include_receipted=False):
    run_refs = {}
    receipt_refs = {}
    for line in git("ls-remote", "origin", PREFIX + "runs/*", PREFIX + "receipts/*").stdout.splitlines():
        head, ref = line.split("\t", 1)
        head = checked(head, SHA)
        if ref.startswith(PREFIX + "runs/"):
            run_refs[checked(ref, re.escape(PREFIX) + r"runs/[1-9][0-9]*")] = head
        elif ref.startswith(PREFIX + "receipts/"):
            receipt_refs[checked(ref, re.escape(PREFIX) + r"receipts/[0-9a-f]{64}")] = head
        else:
            raise ValueError("Invalid durable sync identity.")
    if not run_refs:
        return []
    fetch_refs = [*run_refs, *receipt_refs]
    git("fetch", "--no-tags", "--no-filter", "--stdin", "origin", data="\n".join(fetch_refs) + "\n")
    latest = {}
    for ref, head in run_refs.items():
        record = _read_prefetched(ref, head)
        if not record or record["state"] == "no-candidate" or (target and record["target"] != target):
            continue
        incident = key(record["pins"] or {"target": record["target"], "run": record["run"]})
        if incident not in latest or int(record["run"]) > int(latest[incident]["run"]):
            latest[incident] = record
    notices = []
    targets = {}
    for incident, record in latest.items():
        state = record["state"]
        pins = record["pins"]
        if pins:
            pin_target = pins["target"]
            if pin_target not in targets:
                targets[pin_target] = None
                if git("ls-remote", "origin", pin_target).stdout.strip():
                    history = ["--unshallow"] if git("rev-parse", "--is-shallow-repository").stdout.strip() == "true" else []
                    # Ancestry needs every commit, but no file trees or blobs from this large repository.
                    fetched = git("fetch", "--no-tags", "--filter=tree:0", *history, "origin", pin_target, check=False)
                    if fetched.returncode == 0:
                        # Keep this scan's target commit across any fallback receipt reads.
                        targets[pin_target] = checked(git("rev-parse", "FETCH_HEAD").stdout.strip(), SHA)
            if targets[pin_target] and git("merge-base", "--is-ancestor", pins["upstream"], targets[pin_target], check=False).returncode == 0:
                state = "recovered"
        receipt_ref = PREFIX + "receipts/" + incident
        receipt = _read_prefetched(receipt_ref, receipt_refs[receipt_ref]) if receipt_ref in receipt_refs else None
        if receipt and receipt["state"] == state and not include_receipted:
            continue
        # A routine successful candidate needs no alert unless a failure was reported.
        if state != "failed" and not receipt:
            continue
        notice = {"incident": incident, "state": state, "action": next_action(state), "record": record}
        if include_receipted:
            notice["receipt"] = receipt
        notices.append(notice)
    return notices


def inbox():
    print(json.dumps(notices(), ensure_ascii=True).replace("##", "# #"))


def save_report():
    directory = Path(os.environ["SYNC_DIR"])
    job = checked(os.environ["SYSTEM_JOBNAME"] + "-" + os.environ["SYSTEM_JOBATTEMPT"], r"[A-Za-z0-9_-]+")
    record = {"schema": 1, "run": run_id(), "job": job, "untrustedWorkerReport": None,
              "cleanup": {name: (directory / name).is_file() for name in
                          ("pilot-start-requested", "pilot-deallocated", "pilot-guest-workspace-requested", "pilot-guest-workspace-cleaned", "pilot-released")}}
    report = directory / "worker-report.json"
    if report.is_file():
        if report.stat().st_size > 24576:
            raise ValueError("Worker report is too large.")
        record["untrustedWorkerReport"] = json.loads(report.read_text())
    ref = PREFIX + "reports/" + run_id() + "/" + job
    head, previous = read(ref)
    parents = []
    inputs = directory / "inputs"
    if inputs.is_file():
        base, upstream, candidate = inputs.read_text().splitlines()
        trial = os.environ.get("TRIAL_TARGET", "none")
        target = "refs/heads/main" if trial in {"", "none"} else "refs/heads/sync/azure-upstream-trial/" + trial
        record["pins"] = identity(target, base, upstream, candidate)
        failure = directory / "candidate-failure"
        record["failure"] = failure.read_text().strip() if failure.is_file() else "merge-conflict"
        parents = [candidate]
    if head and previous != record:
        raise RuntimeError("A different repair report is already recorded.")
    if not head:
        write(ref, record, parents=parents)
    print(f"Persisted repair report and cleanup evidence at {ref}.")
    if parents:
        result = subprocess.run([sys.executable, str(Path(__file__).with_name("upstream-sync-decision.py")), "create", ref],
                                check=True, text=True, capture_output=True)
        decision = result.stdout.strip()
        if re.fullmatch(r"[0-9a-f]{64}", decision):
            print(f"##vso[task.setvariable variable=decision;isOutput=true]{decision}")


def verify_translations(baseline, replacement):
    checked(baseline, SHA)
    checked(replacement, SHA)
    paths = git("diff", "--name-only", "-z", baseline, replacement).stdout.strip("\0").split("\0")
    for path in paths:
        if not re.fullmatch(r"apps/(web|mobile|desktop)/src/i18n/translations/(?!en\.json)[a-zA-Z-]+\.json", path):
            raise RuntimeError("Translation repair changed a file outside non-English locale catalogs.")
        def catalog(commit, name):
            if int(git("cat-file", "-s", f"{commit}:{name}").stdout) > 2 * 1024 * 1024:
                raise ValueError("Translation catalog is too large.")
            mode = git("ls-tree", commit, "--", name).stdout.split()[0]
            if mode != "100644":
                raise ValueError("Translation catalog must remain a regular data file.")
            return json.loads(git("show", f"{commit}:{name}").stdout)
        before, after = catalog(baseline, path), catalog(replacement, path)
        english = catalog(baseline, path.rsplit("/", 1)[0] + "/en.json")
        if not isinstance(after, dict) or any(after.get(k) != v for k, v in before.items()):
            raise RuntimeError("Translation repair modified or removed existing entries.")
        if not set(before) < set(after) or not set(after) <= set(english):
            raise RuntimeError("Translation repair must only add missing English catalog keys.")
    print("Verified additive locale-only repair.")


def acknowledge(incident, state, message_id):
    checked(incident, r"[0-9a-f]{64}")
    checked(state, r"failed|validated-awaiting-policy|recovered")
    if not message_id or len(message_id) > 500 or any(ord(c) < 32 for c in message_id):
        raise ValueError("A visible T3 message receipt is required.")
    ref = PREFIX + "receipts/" + incident
    head, previous = read(ref)
    if previous and previous["state"] == state:
        return
    write(ref, {"state": state, "messageId": message_id}, head)
    print("Saved notification receipt.")


if __name__ == "__main__":
    try:
        command, *args = sys.argv[1:]
        {"claim": claim, "finalize": finalize, "inbox": inbox, "ack": acknowledge, "verify-translations": verify_translations, "report": save_report}[command](*args)
    except (RuntimeError, ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
        print(str(error).replace("##", "# #"), file=sys.stderr)
        sys.exit(1)
