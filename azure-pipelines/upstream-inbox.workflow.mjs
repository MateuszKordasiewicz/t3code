import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

const { workflow, step, agent, start, skip, every, Tick } = T3;
const readConfig = () =>
  JSON.parse(NodeFS.readFileSync(new URL("./upstream-inbox.config.json", import.meta.url), "utf8"));
const owner = "mcp:launch:08043aa9b0e083fc0d98cb004b21ea7b6038cd66d19c5eab466de7b346fdfe5e";
const environment = "4cbfaa33-a322-4371-876c-fa8401da0bc1";
const Event = Schema.Struct({
  key: Schema.String,
  incident: Schema.String,
  state: Schema.Literals(["failed", "validated-awaiting-policy", "recovered"]),
  decision: Schema.String,
  revision: Schema.String,
  run: Schema.String,
});
const scan = (key) =>
  Effect.tryPromise({
    try: () =>
      new Promise((resolve, reject) => {
        const config = readConfig();
        if (NodeFS.readFileSync(config.environmentFile, "utf8").trim() !== environment) {
          reject(new Error("The inbox workflow belongs to a different T3 environment."));
          return;
        }
        NodeChildProcess.execFile(
          config.python,
          [
            NodePath.join(config.repository, "azure-pipelines/upstream-inbox.py"),
            config.repository,
            ...(key ? [key] : []),
          ],
          {
            timeout: 250_000,
            maxBuffer: 1024 * 1024,
            env: { ...process.env, GIT_TERMINAL_PROMPT: "0", PYTHONDONTWRITEBYTECODE: "1" },
          },
          (error, stdout) => {
            if (error)
              reject(
                new Error(
                  "Azure inbox scan failed; no delivery was acknowledged. Inspect the detector separately.",
                ),
              );
            else {
              try {
                resolve(JSON.parse(stdout));
              } catch {
                reject(new Error("The inbox detector returned invalid JSON."));
              }
            }
          },
        );
      }),
    catch: (error) => error,
  });

const deliver = workflow(
  "azure-upstream-notice",
  {
    version: 1,
    payload: Event,
    resumeAfter: [],
  },
  Effect.fn(function* (event) {
    const pending = yield* step("still-actionable", { returns: Schema.Boolean }, scan(event.key));
    if (!pending)
      return yield* skip("The incident was already delivered or is no longer actionable.");
    const config = readConfig();
    yield* agent("notify-owner", {
      thread: { threadId: owner },
      brief:
        `Handle durable upstream inbox event ${JSON.stringify(event)} in this existing thread. ` +
        `Read the current Azure record with the reviewed helpers in ${config.repository}/azure-pipelines. ` +
        "Reconcile any existing visible message/native request before presenting anything again. " +
        "Show the real cause, exact run/candidate, owner and next action. For a saved decision, preserve its context/options, " +
        "present native input and bind its exact request. Save an ack only after a verified visible message reference; " +
        "it proves delivery, never a read or phone push. Native replies must be captured durably before review or dispatch. " +
        "Ask a clearer question for an ambiguous reply. Preserve single-use claims and all policy gates. " +
        "Do not activate production continuation, poll PRs, start duplicate workers or infer permission from this wake. " +
        "Report recovered incidents as recovered. If delivery cannot finish, report the exact blocker; never acknowledge it.",
    });
    yield* step(
      "verify-delivery",
      { returns: Schema.Void, retry: { times: 0 } },
      Effect.gen(function* () {
        if (yield* scan(event.key)) {
          return yield* Effect.fail(
            "Notice remains undelivered. Continue the owning thread to finish delivery, then resume this verification; do not delete its run or acknowledge it blindly.",
          );
        }
      }),
    );
  }),
);

workflow(
  "azure-upstream-inbox",
  {
    version: 1,
    payload: Tick,
    triggers: [every("30 minutes")],
    concurrency: 1,
  },
  Effect.fn(function* () {
    const events = yield* step("read-inbox", { returns: Schema.Array(Event) }, scan());
    if (events.length === 0)
      return yield* skip("No actionable production incidents; no model invoked.");
    for (const event of events) {
      yield* step(
        `queue/${event.key}`,
        { returns: Schema.Struct({ runId: Schema.String }) },
        start(deliver, event, { key: `azure-upstream/${event.key}` }),
      );
    }
  }),
);
