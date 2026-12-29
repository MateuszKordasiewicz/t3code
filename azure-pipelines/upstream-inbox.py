#!/usr/bin/env python3
"""Read actionable production notices. Never acknowledge delivery or launch a model."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import signal
import tempfile

spec = importlib.util.spec_from_file_location("sync_decision", Path(__file__).with_name("upstream-sync-decision.py"))
decision = importlib.util.module_from_spec(spec)
spec.loader.exec_module(decision)
state = decision.state


def event(notice, identifier="", revision=""):
    value = {"incident": notice["incident"], "state": notice["state"],
             "decision": identifier, "revision": revision}
    return {**value, "key": state.key(value), "run": notice["record"]["run"]}


def scan():
    events = {}
    main_head = None
    for notice in state.notices("refs/heads/main", include_receipted=True):
        record = notice["record"]
        pending = []
        if notice["state"] == "failed":
            for ref in record.get("decisions", []):
                identifier = state.checked(ref.removeprefix(decision.PREFIX), r"[0-9a-f]{64}")
                _, saved = decision.load(identifier)
                if saved["pins"] != record["pins"]:
                    raise ValueError("Question does not belong to the recorded incident.")
                # An already presented question is handled by its native reply event.
                # Claims and stale pins may only produce a failure notice, never another question.
                if saved["claim"]:
                    continue
                if main_head is None:
                    main_head = state.git("ls-remote", "origin", "refs/heads/main").stdout.strip()
                if main_head != f"{saved['pins']['base']}\trefs/heads/main":
                    continue
                if saved["status"] == "awaiting-answer":
                    if not saved["deliveries"]:
                        pending.append(event(notice, identifier, decision.digest(saved["presentation"])))
                elif saved["status"] == "needs-clarification":
                    # clarify() changes the saved presentation before the owner can bind it.
                    if saved["presentation"] != saved["deliveries"][-1]["questions"]:
                        pending.append(event(notice, identifier, decision.digest(saved["presentation"])))
        for item in pending:
            events[item["key"]] = item
        receipt = notice["receipt"]
        if not pending and (not receipt or receipt["state"] != notice["state"]):
            item = event(notice)
            events[item["key"]] = item
    return sorted(events.values(), key=lambda item: item["key"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", type=Path)
    parser.add_argument("key", nargs="?")
    args = parser.parse_args()
    if args.key:
        state.checked(args.key, r"[0-9a-f]{64}")
    # A private Git client avoids races on the developer checkout's FETCH_HEAD.
    os.chdir(args.repository)
    origin = state.git("remote", "get-url", "origin").stdout.strip()
    def expired(*_):
        raise TimeoutError("Inbox scan exceeded its four-minute bound.")
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(240)
    try:
        with tempfile.TemporaryDirectory(prefix="t3-upstream-inbox-") as directory:
            os.chdir(directory)
            state.git("init", "-q")
            state.git("remote", "add", "origin", origin)
            values = scan()
            print(json.dumps(any(item["key"] == args.key for item in values) if args.key else values))
            os.chdir(args.repository)
    finally:
        signal.alarm(0)


if __name__ == "__main__":
    main()
