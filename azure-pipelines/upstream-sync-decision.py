#!/usr/bin/env python3
"""Persist pipeline questions and replies before a separately authorized continuation.

The owner presents questions through T3's native input tool. This module neither
sends notifications nor starts workers; the pipeline consumes a reviewed reply.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

spec = importlib.util.spec_from_file_location("sync_state", Path(__file__).with_name("upstream-sync-state.py"))
state = importlib.util.module_from_spec(spec)
spec.loader.exec_module(state)
PREFIX = state.PREFIX + "decisions/"
LIMIT = 65536


def now():
    return datetime.now(timezone.utc).isoformat()


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=True).encode()).hexdigest()


def text(value, limit, empty=False):
    if not isinstance(value, str) or (not empty and not value.strip()) or len(value.encode()) > limit or "\x00" in value:
        raise ValueError("Missing or oversized decision text.")
    return value


def file_json(path):
    raw = Path(path).read_bytes()
    if len(raw) > LIMIT:
        raise ValueError("Decision input exceeds its size limit.")
    return json.loads(raw)


def ref(identifier):
    return PREFIX + state.checked(identifier, r"[0-9a-f]{64}")


def load(identifier):
    head, record = state.read(ref(identifier))
    if not record or record.get("schema") != 1 or record.get("id") != identifier:
        raise ValueError("Decision does not exist or has an unsupported schema.")
    state.identity(**record["pins"])
    if digest(record["identity"]) != identifier or record["identity"] != {
        "pins": record["pins"], "reportCommit": record["reportCommit"], "questions": record["questions"]
    }:
        raise ValueError("Decision identity changed.")
    return head, record


def current(record):
    pins = record["pins"]
    if state.git("ls-remote", "origin", pins["target"]).stdout.strip() != f"{pins['base']}\t{pins['target']}":
        raise RuntimeError("The target changed. This answer cannot apply; prepare a new pinned candidate and question.")


def save(record, head=None):
    return state.write(ref(record["id"]), record, head)


def question_content(question):
    result = {"question": text(question["question"], 8192), "options": []}
    for key in ("multiSelect", "allowCustomAnswer", "required"):
        if key in question:
            if type(question[key]) is not bool:
                raise ValueError("Question selection flags must be booleans.")
            result[key] = question[key]
    for key in ("header", "initialAnswer"):
        if key in question:
            result[key] = text(question[key], 1024, empty=True)
    for option in question.get("options", []):
        item = {"label": text(option["label"], 4096)}
        for key in ("description", "value", "preview"):
            if key in option:
                item[key] = text(option[key], 4096, empty=True)
        result["options"].append(item)
    if len(result["options"]) > 12:
        raise ValueError("Too many question options.")
    return result


def surface(question):
    result = question_content(question)
    result.pop("header", None)
    result["multiSelect"] = result.get("multiSelect", False)
    result["allowCustomAnswer"] = result.get("allowCustomAnswer", True)
    for option in result["options"]:
        option["description"] = option.get("description", "")
        # Codex fills an absent native description with the option label.
        if option["description"] == option["label"]:
            option["description"] = ""
        option["preview"] = option.get("preview", "")
        option["value"] = option.get("value", option["label"])
    return result


def presentation(questions):
    # The async native tool takes string options. Inline every visible description
    # and preview rather than silently discarding them; original fields stay saved.
    result = []
    for question in questions:
        item = {"key": question["key"], **question_content(question)}
        item["options"] = [{"label": "\n".join(dict.fromkeys(option[key] for key in ("label", "description", "preview") if option.get(key)))}
                           for option in question["options"]]
        result.append({"key": item["key"], **question_content(item)})
    return result


def questions_from(report):
    if report.get("captureError") or report.get("status") != "waiting":
        return []
    result = []
    requests = report.get("questions", [])
    if not isinstance(requests, list) or len(requests) > 8:
        raise ValueError("Invalid captured question requests.")
    for request in requests:
        request_id = text(request["requestId"], 1024)
        for question in request["questions"]:
            result.append({"key": f"q{len(result)}", "requestId": request_id,
                           "id": text(question["id"], 256), **question_content(question)})
    if len(result) > 8 or len({(q['requestId'], q['id']) for q in result}) != len(result):
        raise ValueError("Too many or duplicate captured questions.")
    return result


def create(report_ref):
    head, report = state.read(report_ref)
    if not report or not report_ref.startswith(state.PREFIX + "reports/"):
        raise ValueError("A durable worker report is required.")
    questions = questions_from(report.get("untrustedWorkerReport") or {})
    if not questions:
        return None
    pins = state.identity(**report["pins"])
    identity = {"pins": pins, "reportCommit": head, "questions": questions}
    identifier = digest(identity)
    previous, existing = state.read(ref(identifier))
    if previous:
        load(identifier)
        return identifier
    record = {"schema": 1, "id": identifier, "identity": identity, "pins": pins,
              "reportRef": report_ref, "reportCommit": head, "run": report["run"],
              "evidenceUrl": state.run_url(report["run"]), "failure": report["failure"],
              "questions": questions, "context": (report["untrustedWorkerReport"].get("reply") or ""),
              "status": "awaiting-answer", "presentation": presentation(questions), "deliveries": [], "replies": [], "review": None,
              "claim": None, "createdAt": now(),
              "nextAction": "Present the failure context and original questions in T3; save the native reply before any worker starts."}
    # The report commit retains the candidate as a parent, including conflict baselines.
    state.write(ref(identifier), record, parents=[head])
    return identifier


def deliver_value(identifier, delivery):
    head, record = load(identifier)
    current(record)
    if record["claim"]:
        raise RuntimeError("This decision was already consumed; inspect its continuation run.")
    if set(delivery) != {"environmentId", "threadId", "requestId", "questionIds"}:
        raise ValueError("Native delivery requires exact environment, thread, request and question mapping.")
    for key in ("environmentId", "threadId", "requestId"):
        text(delivery[key], 1024)
    mapping = delivery["questionIds"]
    if not isinstance(mapping, dict) or set(mapping) != {q["key"] for q in record["questions"]}:
        raise ValueError("Every captured question needs a native question mapping.")
    if len(set(mapping.values())) != len(mapping):
        raise ValueError("Native question mappings must be unique.")
    for value in mapping.values():
        text(value, 256)
    delivery["questions"] = record["presentation"]
    delivery["provenance"] = "t3-native-pending-request"
    delivery["id"] = digest(delivery)
    if any(item["id"] == delivery["id"] for item in record["deliveries"]):
        return delivery["id"]
    if (record["deliveries"] and record["status"] != "needs-clarification") or record["status"] not in {"awaiting-answer", "needs-clarification"} or len(record["deliveries"]) >= 5:
        raise RuntimeError("A pending/reviewed reply cannot be replaced; or the five-question-round limit was reached.")
    record["deliveries"].append(delivery)
    record["status"] = "awaiting-answer"
    record["review"] = None
    save(record, head)
    return delivery["id"]


def record_reply(identifier, delivery_id, raw):
    head, record = load(identifier)
    current(record)
    if not record["deliveries"] or record["deliveries"][-1]["id"] != delivery_id:
        raise RuntimeError("Reply belongs to an old or unknown native question; no worker may consume it.")
    delivery = record["deliveries"][-1]
    if not isinstance(raw, dict) or set(raw) != set(delivery["questionIds"].values()):
        raise ValueError("Reply must include exactly the native questions that were presented.")
    for value in raw.values():
        if isinstance(value, list):
            if len(value) > 12:
                raise ValueError("Too many selected answers.")
            for entry in value:
                text(entry, 8192, empty=True)
        else:
            text(value, 8192, empty=True)
    value = {"deliveryId": delivery_id, "provenance": "t3-native-resolved-request", "answers": {key: raw[native] for key, native in delivery["questionIds"].items()}}
    value["hash"] = digest(value)
    existing = next((item for item in record["replies"] if item["deliveryId"] == delivery_id), None)
    if existing:
        if existing["hash"] != value["hash"]:
            raise RuntimeError("Conflicting duplicate reply; original reply is preserved.")
        return value["hash"]
    if record["claim"] or record["status"] != "awaiting-answer":
        raise RuntimeError("Decision is not accepting an answer.")
    value["recordedAt"] = now()
    record["replies"].append(value)
    record["status"] = "needs-review"
    record["nextAction"] = "Owner must check whether this exact reply answers the original question. Clarify ambiguity in T3; do not infer a product choice."
    save(record, head)
    return value["hash"]


def native_rows(database, thread_id, request_id=None):
    # The running T3 database is only read; T3 owns native request resolution.
    with sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True, timeout=1) as connection:
        steps = 0
        def bounded():
            nonlocal steps
            steps += 1
            return int(steps > 10000)
        connection.set_progress_handler(bounded, 1000)
        rows = connection.execute("""SELECT substr(request.payload_json,1,65537), substr(item.payload_json,1,65537)
            FROM orchestration_v2_projection_runtime_requests request
            JOIN orchestration_v2_projection_turn_items item
              ON request.runtime_request_id=json_extract(item.payload_json,'$.requestId')
              AND request.thread_id=item.thread_id AND request.node_id=item.node_id
            WHERE item.thread_id=? AND item.type='user_input_request' AND request.kind='user_input'
              AND ((? IS NULL AND request.status='pending') OR request.runtime_request_id=?)
            LIMIT 17""", (thread_id, request_id, request_id)).fetchall()
    if len(rows) > 16 or any(len(value.encode()) > LIMIT for row in rows for value in row):
        raise ValueError("Native question projection exceeds the bounded capture limit.")
    return [(json.loads(request), json.loads(item)) for request, item in rows]


def native_mapping(expected, item):
    actual = item.get("questions", [])
    if len(actual) != len(expected):
        return None
    mapping = {}
    for original, native in zip(expected, actual):
        if surface(native) != surface(original):
            return None
        mapping[original["key"]] = native["id"]
    return mapping


def bind_native(identifier, environment_id, thread_id, database):
    _, record = load(identifier)
    matches = [(item, native_mapping(record["presentation"], item)) for request, item in native_rows(database, thread_id)
               if request.get("status") == "pending" and native_mapping(record["presentation"], item) is not None]
    if len(matches) != 1:
        raise RuntimeError("Expected one pending native request with the original question text and options. Do not guess a binding.")
    item, mapping = matches[0]
    binding_ref = state.PREFIX + "question-bindings/" + digest([environment_id, thread_id, item["requestId"]])
    head, binding = state.read(binding_ref)
    if binding and binding != {"decisionId": identifier}:
        raise RuntimeError("This native question already belongs to another pinned decision.")
    if not head:
        current(record)
        state.write(binding_ref, {"decisionId": identifier})
    return deliver_value(identifier, {"environmentId": environment_id, "threadId": thread_id,
                                     "requestId": item["requestId"], "questionIds": mapping})


def capture_native(identifier, database):
    _, record = load(identifier)
    if not record["deliveries"]:
        raise RuntimeError("No native question is bound to this decision.")
    delivery = record["deliveries"][-1]
    rows = native_rows(database, delivery["threadId"], delivery["requestId"])
    if len(rows) != 1:
        raise RuntimeError("The exact bound native request is missing or duplicated.")
    request, item = rows[0]
    if request.get("status") != "resolved" or native_mapping(delivery["questions"], item) != delivery["questionIds"]:
        raise RuntimeError("The bound question is unresolved or its original content changed; do not dispatch.")
    return record_reply(identifier, delivery["id"], request.get("answers"))


def clarify(identifier, answer_hash, path):
    head, record = load(identifier)
    current(record)
    if record["claim"] or record["status"] != "needs-clarification" or record["review"]["answerHash"] != answer_hash:
        raise RuntimeError("Clarification must follow the exact saved reply's review.")
    questions = file_json(path)
    if not isinstance(questions, list) or [q.get("key") for q in questions] != [q["key"] for q in record["questions"]]:
        raise ValueError("Clarification must identify each original question key in order.")
    record["presentation"] = presentation(questions)
    record["nextAction"] = "Present this saved clarification through native input, then bind its exact request; do not reuse the old answer."
    save(record, head)


def review(identifier, answer_hash, disposition, path):
    head, record = load(identifier)
    current(record)
    if record["claim"] or not record["replies"] or record["replies"][-1]["hash"] != answer_hash:
        raise RuntimeError("Review is stale or this answer was consumed.")
    if record["replies"][-1].get("provenance") != "t3-native-resolved-request":
        raise RuntimeError("Only a reply captured from a resolved native request may be reviewed.")
    if disposition not in {"ready", "needs-clarification"}:
        raise ValueError("Invalid review disposition.")
    explanation = text(Path(path).read_text(), 4096)
    value = {"answerHash": answer_hash, "disposition": disposition, "explanation": explanation}
    if record["review"]:
        if record["review"] != value:
            raise RuntimeError("This reply already has a different review; ask a new question rather than replacing it.")
        return
    if record["status"] != "needs-review":
        raise RuntimeError("No saved reply awaits review.")
    record["review"] = value
    record["status"] = disposition
    record["nextAction"] = ("Queue one authorized manual continuation with this decision ID; existing hosted validation and PR policies still apply."
                            if disposition == "ready" else explanation)
    save(record, head)


def prepare(identifier, directory):
    head, record = load(identifier)
    current(record)
    if record["status"] != "ready" or record["claim"]:
        raise RuntimeError("Only an unconsumed, reviewed reply can prepare a continuation.")
    if record["pins"]["target"] == "refs/heads/main" and os.environ.get("UPSTREAM_SYNC_DECISIONS_ENABLED") != "true":
        raise RuntimeError("Production question continuation is not activated; ask Mat for the delivery-channel decision.")
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    pins = record["pins"]
    state.git("fetch", "--no-tags", "origin", record["reportRef"])
    if state.git("show", "-s", "--format=%P", pins["candidate"]).stdout.strip() != f"{pins['base']} {pins['upstream']}":
        raise RuntimeError("Saved candidate no longer has the exact two pinned parents.")
    (directory / "decision.json").write_text(json.dumps({"head": head, "record": record}, ensure_ascii=True))
    (directory / "inputs").write_text("\n".join(pins[key] for key in ("base", "upstream", "candidate")) + "\n")
    if record["failure"] != "merge-conflict":
        if record["failure"] not in {"dependency-lockfile", "translation-catalog", "smoke-archive", "smoke-libatomic", "smoke-executable"}:
            raise ValueError("Unsupported original validation failure.")
        (directory / "candidate-failure").write_text(record["failure"])
    return record


def consume(path):
    prepared = file_json(path)
    expected = prepared["record"]
    head, record = load(expected["id"])
    current(record)
    if head != prepared["head"] or record != expected or record["status"] != "ready" or record["claim"]:
        raise RuntimeError("Prepared decision changed or was already consumed. Do not start another worker.")
    if record["pins"]["target"] == "refs/heads/main" and os.environ.get("UPSTREAM_SYNC_DECISIONS_ENABLED") != "true":
        raise RuntimeError("Production question continuation is not activated.")
    record["claim"] = {"run": state.run_id(), "answerHash": record["replies"][-1]["hash"], "claimedAt": now()}
    record["status"] = "claimed"
    record["nextAction"] = "Inspect the exact continuation run before any further action; this answer cannot start another worker."
    save(record, head)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["create", "show", "review", "clarify", "prepare", "consume", "bind-native", "capture-native"])
    parser.add_argument("args", nargs="*")
    args = parser.parse_args()
    if args.command == "show":
        _, record = load(*args.args)
        print(json.dumps(record, ensure_ascii=True).replace("#", "\\u0023"))
    else:
        result = globals()[args.command.replace("-", "_")](*args.args)
        if isinstance(result, str):
            print(result)
        else:
            print("Decision operation recorded; no worker or notification started.")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, KeyError, TypeError, OSError, sqlite3.Error) as error:
        print(str(error).replace("##", "# #"), file=sys.stderr)
        sys.exit(1)
