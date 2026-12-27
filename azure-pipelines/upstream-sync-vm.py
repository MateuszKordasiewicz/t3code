#!/usr/bin/env python3
"""Run the upstream repair through the pilot's scoped ARM connection."""

import base64
import hashlib
import json
import os
import re
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

VM = ("https://management.azure.com/subscriptions/59e703b0-a79b-49da-9f12-c1604e2ffc11"
      "/resourceGroups/rg-t3-private-pilot-canadacentral/providers/Microsoft.Compute"
      "/virtualMachines/t3-private-pilot")
API = "api-version=2025-04-01"
CHUNK = 5600
MAX_PACK = 1024 * 1024
SHA = r"[0-9a-f]{40}"
BUILD_PIPELINE = 26
BUILD_ARTIFACT = "t3-linux-server"


class AzureResponseError(RuntimeError):
    """The request may have been accepted despite an unusable response."""


class AzureHttpError(RuntimeError):
    """Azure explicitly rejected the request."""


def request(url, token, method="GET", body=None, missing_ok=False, timeout=25):
    headers = {"Authorization": f"Bearer {token}"}
    if body is not None:
        body = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            data = response.read()
            return json.loads(data) if data else {}
    except urllib.error.HTTPError as error:
        if missing_ok and error.code == 404:
            return None
        if error.code == 408 or error.code >= 500:
            raise AzureResponseError(f"Azure returned HTTP {error.code} for {method}.") from None
        raise AzureHttpError(f"Azure returned HTTP {error.code} for {method}.") from None
    except (OSError, ValueError) as error:
        raise AzureResponseError(f"Azure {method} did not return a usable response ({type(error).__name__}).") from None


def wait_for(description, seconds, check):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(4)
    raise RuntimeError(f"Timed out waiting for {description}.")


class Pilot:
    def __init__(self, directory, name):
        self.directory = directory
        self.name = name
        self.commands = directory / "pilot-commands"
        self.start_requested = directory / "pilot-start-requested"
        self.deallocated = directory / "pilot-deallocated"
        self.guest_workspace_requested = directory / "pilot-guest-workspace-requested"
        self.guest_workspace_cleaned = directory / "pilot-guest-workspace-cleaned"
        self.arm_token = subprocess.check_output(
            ["az", "account", "get-access-token", "--resource", "https://management.azure.com/",
             "--query", "accessToken", "--output", "tsv", "--only-show-errors"],
            text=True, timeout=30,
        ).strip()

    def api(self, path, method="GET", body=None, *, expand=False, missing_ok=False, timeout=25):
        url = f"{VM}/{path}?{API}" + ("&%24expand=instanceView" if expand else "")
        return request(url, self.arm_token, method, body, missing_ok, timeout)

    def power(self):
        view = self.api("instanceView")
        return next((item["code"] for item in view["statuses"]
                     if item["code"].startswith("PowerState/")), "unknown")

    def boot(self):
        power = self.power()
        print(f"Initial pilot state {power}", flush=True)
        if power != "PowerState/deallocated":
            raise RuntimeError("The pilot is in use. Release it and verify deallocation before retrying.")
        self.start_requested.touch()
        print("Starting the pilot VM.", flush=True)
        self.api("start", "POST")
        wait_for("pilot startup", 180, lambda: self.power() == "PowerState/running")

        def guest_ready():
            statuses = self.api("instanceView").get("vmAgent", {}).get("statuses", [])
            return any(item.get("displayStatus") == "Ready" for item in statuses)

        wait_for("the Azure guest agent", 120, guest_ready)

    def run(self, suffix, script, seconds, parameters, protected=None, *, observation_seconds=None):
        name = f"{self.name}-{suffix}"
        path = f"runCommands/{name}"
        unconfirmed = self.directory / f"{name}.unconfirmed"
        with self.commands.open("a") as stream:
            print(name, file=stream)
        body = {
            "location": "canadacentral",
            "properties": {
                "source": {"script": script},
                "timeoutInSeconds": seconds,
                "asyncExecution": True,
                "parameters": [{"name": name, "value": value} for name, value in parameters.items()],
                "protectedParameters": [{"name": name, "value": value}
                                        for name, value in (protected or {}).items()],
            },
        }
        def finished():
            resource = self.api(path, expand=True, missing_ok=True)
            if resource is None:
                return None
            unconfirmed.unlink(missing_ok=True)
            view = resource.get("properties", {}).get("instanceView") or {}
            state = view.get("executionState")
            channels = f"{view.get('error') or ''}\n{view.get('output') or ''}"
            if state == "Succeeded" and view.get("exitCode") == 0:
                return view
            if state in {"Succeeded", "Failed", "TimedOut", "Canceled", "Cancelled"}:
                channels = f"{view.get('error') or ''}\n{view.get('output') or ''}"
                detail = re.search(r"^T3_(?:REPAIR|INSTALL)_ERROR [a-z0-9_=: -]+$", channels, re.M)
                message = detail[0] if detail else f"No guest diagnostic was returned (exit {view.get('exitCode')})"
                raise RuntimeError(f"Pilot command {suffix} ended with {state}: {message}.")
            return None

        try:
            # Persist before submission so interrupted clients also retain ambiguous ownership.
            unconfirmed.touch()
            try:
                self.api(path, "PUT", body)
            except AzureResponseError:
                # ARM can accept the original PUT after its response times out.
                print(f"Unconfirmed submission of pilot command {suffix}; observing the same command without resubmitting.", flush=True)
            except AzureHttpError:
                unconfirmed.unlink(missing_ok=True)
                raise
            else:
                unconfirmed.unlink(missing_ok=True)
            return wait_for(f"pilot command {suffix}", observation_seconds or seconds + 35, finished)
        finally:
            if not unconfirmed.exists():
                try:
                    self.api(path, "DELETE", missing_ok=True, timeout=5)
                except RuntimeError as error:
                    print(f"Will retry deletion of {name} during cleanup. {error}", flush=True)

    def drain_commands(self, seconds):
        if not self.commands.exists():
            return
        pending = self.commands.read_text().splitlines()
        requested = set()
        deadline = time.monotonic() + seconds
        while pending and time.monotonic() < deadline:
            for name in pending[:]:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                path = f"runCommands/{name}"
                unconfirmed = self.directory / f"{name}.unconfirmed"
                try:
                    resource = self.api(path, missing_ok=True, timeout=min(5, remaining))
                    if resource is None:
                        if not unconfirmed.exists():
                            pending.remove(name)
                        continue
                    unconfirmed.unlink(missing_ok=True)
                    if name not in requested and resource.get("properties", {}).get("provisioningState") != "Deleting":
                        remaining = deadline - time.monotonic()
                        if remaining > 0:
                            self.api(path, "DELETE", missing_ok=True, timeout=min(5, remaining))
                            requested.add(name)
                except RuntimeError:
                    continue
            if pending:
                time.sleep(max(0, min(4, deadline - time.monotonic())))
        remaining_file = self.commands.with_suffix(".pending")
        remaining_file.write_text("".join(f"{name}\n" for name in pending))
        remaining_file.replace(self.commands)
        if pending:
            raise RuntimeError("Could not verify Run Command deletion: " + ", ".join(pending))

    def cleanup(self, script):
        if not self.start_requested.exists():
            return
        errors = []
        try:
            self.drain_commands(60)
        except RuntimeError as error:
            errors.append(str(error))
        needs_guest_cleanup = (
            self.guest_workspace_requested.exists() and not self.guest_workspace_cleaned.exists()
        )
        if self.deallocated.exists():
            if needs_guest_cleanup:
                errors.append("Pilot guest workspace cleanup could not be verified.")
            if errors:
                raise RuntimeError("Pilot cleanup reported: " + " ".join(errors))
            return
        try:
            # A pending repair command could recreate the workspace after cleanup.
            if needs_guest_cleanup and not errors:
                if self.power() != "PowerState/running":
                    raise RuntimeError("Pilot guest workspace cleanup could not be verified.")
                self.run("cleanup", script, 30, {"T3_SYNC_NAME": self.name, "T3_SYNC_ACTION": "cleanup"})
                self.guest_workspace_cleaned.touch()
        except RuntimeError as error:
            errors.append(str(error))
        finally:
            try:
                self.drain_commands(40)
            except RuntimeError as error:
                errors.append(str(error))
            print("Deallocating the pilot VM.", flush=True)
            requested = False

            def deallocate():
                nonlocal requested
                power = self.power()
                if requested and power == "PowerState/deallocated":
                    return True
                if not requested and power != "PowerState/deallocating":
                    try:
                        self.api("deallocate", "POST")
                    except RuntimeError:
                        return False
                    requested = True
                elif power == "PowerState/deallocating":
                    requested = True
                return False

            wait_for("pilot deallocation", 150, deallocate)
            self.deallocated.touch()
            print("Verified VM state PowerState/deallocated.", flush=True)
        if errors:
            raise RuntimeError("Pilot cleanup reported: " + " ".join(errors))


def download_url():
    project = os.environ["SYSTEM_TEAMPROJECTID"]
    pipeline = os.environ["SYSTEM_DEFINITIONID"]
    run = os.environ["BUILD_BUILDID"]
    artifact = os.environ["REPAIR_ARTIFACT"]
    url = (f"{os.environ['SYSTEM_COLLECTIONURI']}{project}/_apis/pipelines/{pipeline}"
           f"/runs/{run}/artifacts?artifactName={artifact}&%24expand=signedContent"
           "&api-version=7.1-preview.1")
    return request(url, os.environ["SYSTEM_ACCESSTOKEN"])["signedContent"]["url"]


def artifact_signed_url(run):
    collection = os.environ["SYSTEM_COLLECTIONURI"]
    project = os.environ["SYSTEM_TEAMPROJECTID"]
    token = os.environ["SYSTEM_ACCESSTOKEN"]
    artifact_url = (f"{collection}{project}/_apis/pipelines/{BUILD_PIPELINE}/runs/{run}/artifacts"
                    f"?artifactName={BUILD_ARTIFACT}&%24expand=signedContent&api-version=7.1-preview.1")
    signed_url = request(artifact_url, token)["signedContent"]["url"]
    if not signed_url.startswith("https://"):
        raise RuntimeError("The pilot artifact download URL is invalid.")
    return signed_url


def current_worker_artifact():
    collection = os.environ["SYSTEM_COLLECTIONURI"]
    project = os.environ["SYSTEM_TEAMPROJECTID"]
    token = os.environ["SYSTEM_ACCESSTOKEN"]
    query = urllib.parse.urlencode({
        "definitions": BUILD_PIPELINE,
        "branchName": "refs/heads/main",
        "statusFilter": "completed",
        "resultFilter": "succeeded",
        "queryOrder": "finishTimeDescending",
        "$top": 1,
        "api-version": "7.1",
    })
    builds = request(f"{collection}{project}/_apis/build/builds?{query}", token)["value"]
    if len(builds) != 1:
        raise RuntimeError("No successful main build is available to refresh the pilot.")
    build = builds[0]
    run = build["id"]
    commit = build["sourceVersion"]
    if (build["definition"]["id"] != BUILD_PIPELINE or
            build["sourceBranch"] != "refs/heads/main" or
            build["status"] != "completed" or build["result"] != "succeeded" or
            not re.fullmatch(SHA, commit)):
        raise RuntimeError("The selected pilot build is not a successful main build.")
    signed_url = artifact_signed_url(run)

    with tempfile.TemporaryFile() as archive_file:
        with urllib.request.urlopen(signed_url, timeout=120) as response:
            shutil.copyfileobj(response, archive_file)
        archive_file.seek(0)
        with zipfile.ZipFile(archive_file) as artifact:
            def read(name):
                members = [item for item in artifact.namelist() if Path(item).name == name]
                if len(members) != 1:
                    raise RuntimeError(f"Pilot artifact has no unique {name}.")
                return artifact.read(members[0])

            info_bytes = read("build-info.json")
            info = json.loads(info_bytes)
            expected_url = f"{collection}{os.environ['SYSTEM_TEAMPROJECT']}/_build/results?buildId={run}"
            if (info["branch"] != "main" or info["commit"] != commit or
                    info["runUrl"] != expected_url or
                    not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-nightly\.[0-9]+\.[0-9]+",
                                     info["version"])):
                raise RuntimeError("Pilot artifact metadata disagrees with the selected build.")
            archive_name = f't3-{info["version"]}-linux-x64.tar.gz'
            sums = {}
            for line in read("SHA256SUMS").decode().splitlines():
                match = re.fullmatch(r"([0-9a-f]{64})  (.+)", line)
                if not match or match[2] in sums:
                    raise RuntimeError("Pilot artifact checksum manifest is malformed.")
                sums[match[2]] = match[1]
            if sums.keys() != {archive_name, "build-info.json"}:
                raise RuntimeError("Pilot artifact checksum manifest has unexpected files.")
            if hashlib.sha256(info_bytes).hexdigest() != sums["build-info.json"]:
                raise RuntimeError("Pilot artifact metadata checksum does not match.")
            with artifact.open(next(item for item in artifact.namelist()
                                    if Path(item).name == archive_name)) as source:
                digest = hashlib.file_digest(source, "sha256").hexdigest()
            if digest != sums[archive_name]:
                raise RuntimeError("Pilot artifact archive checksum does not match.")
    print(f"Verified pilot T3 build {run} at {commit} (SHA-256 {digest}).", flush=True)
    return run, commit, archive_name, sums[archive_name], sums["build-info.json"]


def collect_report(pilot, script):
    if not pilot.guest_workspace_requested.is_file():
        return
    print("Retrieving the bounded worker report before guest cleanup.", flush=True)
    # ARM may queue this read behind deletion of the preceding command (run 2668).
    # Keep guest execution short while allowing that handoff to finish.
    result = pilot.run("report", script, 20, {
        "T3_SYNC_NAME": pilot.name, "T3_SYNC_ACTION": "report",
    }, observation_seconds=120)
    header = (result.get("output") or "").strip()
    if header == "T3_REPORT_NONE":
        report = {"captureError": "No worker report was available before cleanup"}
    else:
        match = re.fullmatch(r"T3_REPORT_OK ([0-9a-f]{64}) ([0-9]{1,5})", header)
        if not match or not 0 < int(match[2]) <= 24576:
            raise RuntimeError("Invalid worker report metadata.")
        checksum, size_text = match.groups()
        size, payload = int(size_text), bytearray()
        for chunk, offset in enumerate(range(0, size, CHUNK)):
            result = pilot.run(f"report-{chunk}", script, 20, {
                "T3_SYNC_NAME": pilot.name, "T3_SYNC_ACTION": "report-read", "T3_SYNC_PART": str(chunk),
            }, observation_seconds=120)
            for channel in ("output", "error"):
                payload.extend(base64.b64decode((result.get(channel) or "").strip(), validate=True))
            if len(payload) != min(offset + CHUNK, size):
                raise RuntimeError("The pilot returned a truncated worker report.")
        if hashlib.sha256(payload).hexdigest() != checksum:
            raise RuntimeError("The worker report checksum does not match.")
        try:
            report = json.loads(payload)
        except ValueError:
            raise RuntimeError("The worker report is not valid JSON.") from None
        if not isinstance(report, dict):
            raise RuntimeError("The worker report is not an object.")
    # Never interpolate the worker's text into Azure logging commands.
    (pilot.directory / "worker-report.json").write_text(json.dumps(report, ensure_ascii=True))


def safe_failure(error):
    """Keep host diagnostics without promoting guest text into pipeline commands."""
    message = str(error)
    if message in {
        "Invalid worker report metadata.", "The pilot returned a truncated worker report.",
        "The worker report checksum does not match.", "The worker report is not valid JSON.",
        "The worker report is not an object.",
        "The pilot did not confirm a completed T3 turn.",
        "The pilot did not return candidate metadata.",
        f"The repair exceeds the {MAX_PACK}-byte Git pack limit.",
        "Timed out retrieving the pilot's candidate.",
        "The pilot returned a truncated Git pack.",
        "The pilot Git pack checksum does not match.",
    }:
        return message
    if re.fullmatch(r"Timed out waiting for pilot command (?:repair|part-[0-9]{1,3}|report(?:-[0-4])?)\.", message):
        return message
    if re.fullmatch(r"Azure returned HTTP [0-9]{3} for (?:GET|PUT|DELETE)\.", message):
        return message
    if re.fullmatch(r"Azure (?:GET|PUT|DELETE) did not return a usable response \([A-Za-z]{1,40}\)\.", message):
        return message
    terminal = re.match(r"Pilot command (?:repair|report(?:-[0-4])?) ended with (?:Succeeded|Failed|TimedOut|Canceled|Cancelled):", message)
    if terminal:
        return terminal[0].removesuffix(":") + ". Guest diagnostic omitted; inspect the worker report."
    return "Host operation failed without a recognized safe diagnostic."


def repair_and_collect(pilot, script, parameters, download, mode):
    repair_cause = None
    try:
        view = pilot.run("repair", script, 1570, parameters, {"T3_SYNC_DOWNLOAD": download})
        collect(pilot, script, view, mode)
    except Exception as error:
        repair_cause = safe_failure(error)
        raise
    finally:
        try:
            collect_report(pilot, script)
        except (RuntimeError, ValueError, OSError) as error:
            cause = safe_failure(error)
            failure = {"stage": "report-transfer", "cause": cause, "repairCause": repair_cause}
            (pilot.directory / "worker-report.json").write_text(json.dumps({
                "captureError": "Worker report transfer failed; inspect this run before acting",
                "hostFailure": failure,
            }))
            message = f"Worker report transfer failed: {cause}"
            if repair_cause:
                message += f" Earlier repair failure: {repair_cause}"
            raise RuntimeError(message + " Cleanup will still run.") from None


def collect(pilot, script, view, mode):
    lines = [line for line in (view.get("output") or "").strip().splitlines()
             if not line.startswith("T3_REPAIR_REPORT ")]
    if mode == "repair":
        if len(lines) != 2 or not re.fullmatch(r"T3_TURN [\w:%.-]+ [\w:%.-]+", lines[0], re.ASCII):
            raise RuntimeError("The pilot did not confirm a completed T3 turn.")
        print(f"Completed T3 turn {lines.pop(0).removeprefix('T3_TURN ')}.", flush=True)
    header = re.fullmatch(rf"T3_REPAIR_OK ({SHA}) ([0-9a-f]{{64}}) ([0-9]{{1,7}})", "\n".join(lines))
    if not header:
        raise RuntimeError("The pilot did not return candidate metadata.")
    commit, checksum, size_text = header.groups()
    size = int(size_text)
    if not 0 < size <= MAX_PACK:
        raise RuntimeError(f"The repair exceeds the {MAX_PACK}-byte Git pack limit.")

    print(f"Retrieving {size} bytes for candidate {commit}.", flush=True)
    deadline = time.monotonic() + 1200
    pack = bytearray()
    for chunk, offset in enumerate(range(0, size, CHUNK)):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError("Timed out retrieving the pilot's candidate.")
        result = pilot.run(f"part-{chunk}", script, 20, {
            "T3_SYNC_NAME": pilot.name,
            "T3_SYNC_ACTION": "read",
            "T3_SYNC_PART": str(chunk),
        }, observation_seconds=min(120, remaining))
        if time.monotonic() >= deadline:
            raise RuntimeError("Timed out retrieving the pilot's candidate.")
        for channel in ("output", "error"):
            pack.extend(base64.b64decode((result.get(channel) or "").strip(), validate=True))
        if len(pack) != min(offset + CHUNK, size):
            raise RuntimeError("The pilot returned a truncated Git pack.")
    if hashlib.sha256(pack).hexdigest() != checksum:
        raise RuntimeError("The pilot Git pack checksum does not match.")
    (pilot.directory / "repaired.pack").write_bytes(pack)
    (pilot.directory / "repaired.commit").write_text(f"{commit}\n")


def interrupted(_signum, _frame):
    raise InterruptedError("The sync was interrupted.")


def main():
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    action, = sys.argv[1:]
    directory = Path(os.environ["SYNC_DIR"])
    name = f"t3-upstream-{os.environ['BUILD_BUILDID']}-{os.environ['SYSTEM_JOBATTEMPT']}"
    if not re.fullmatch(r"t3-upstream-[0-9]+-[0-9]+", name):
        raise RuntimeError("Invalid build or job attempt ID.")
    script = Path(__file__).with_name("upstream-sync-guest.sh").read_text()
    pilot = Pilot(directory, name)
    if action == "repair":
        base, upstream, baseline = (directory / "inputs").read_text().splitlines()
        checksum = (directory / "input.sha256").read_text().strip()
        mode = os.environ["TRIAL_MODE"]
        parameters = {
            "T3_SYNC_NAME": name, "T3_SYNC_ACTION": "repair",
            "T3_SYNC_BASE": base, "T3_SYNC_UPSTREAM": upstream, "T3_SYNC_BASELINE": baseline,
            "T3_SYNC_CHECKSUM": checksum, "T3_SYNC_MODE": mode,
        }
        decision = directory / "decision.json"
        if decision.is_file():
            parameters["T3_SYNC_DECISION_SHA256"] = hashlib.sha256(decision.read_bytes()).hexdigest()
        failure = directory / "candidate-failure"
        if failure.is_file():
            parameters["T3_SYNC_FAILURE"] = failure.read_text().strip()
        try:
            run, source, archive, archive_sha, info_sha = current_worker_artifact()
            pilot.boot()
            print("Requesting a fresh artifact URL after pilot startup.", flush=True)
            artifact_url = artifact_signed_url(run)
            print(f"Refreshing the pilot from verified main build {run}.", flush=True)
            install_script = Path(__file__).resolve().parent.parent / "infra/azure-private-pilot/install.sh"
            refreshed = pilot.run("refresh", install_script.read_text(), 900, {
                "T3_ARCHIVE": archive, "T3_SHA256": archive_sha,
                "T3_BUILD_INFO_SHA256": info_sha, "T3_BUILD_RUN_ID": str(run),
                "T3_SOURCE_COMMIT": source,
                "T3_ARTIFACT_URL_SHA256": hashlib.sha256(artifact_url.encode()).hexdigest(),
            }, {"T3_ARTIFACT_URL": artifact_url})
            if "Installation complete" not in (refreshed.get("output") or ""):
                raise RuntimeError("The pilot did not confirm its T3 refresh.")
            print("Submitting the exact merge inputs to the pilot.", flush=True)
            download = download_url()
            pilot.guest_workspace_requested.touch()
            repair_and_collect(pilot, script, parameters, download, mode)
        except Exception:
            try:
                pilot.cleanup(script)
            except (RuntimeError, OSError) as error:
                print(f"##vso[task.logissue type=error]{error}", flush=True)
            raise
        else:
            pilot.cleanup(script)
    elif action == "cleanup":
        pilot.cleanup(script)
    else:
        raise RuntimeError("Unknown pilot operation.")
    print("##vso[task.setvariable variable=pilotClean]true", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
        print(f"##vso[task.logissue type=error]{error}", flush=True)
        sys.exit(1)
