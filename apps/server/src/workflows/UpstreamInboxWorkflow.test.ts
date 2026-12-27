import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeURL from "node:url";
import WorkflowsMigration from "../persistence/Migrations/110_Workflows.ts";
import SkippedMigration from "../persistence/Migrations/113_WorkflowSkippedRuns.ts";
import TagsMigration from "../persistence/Migrations/115_WorkflowRunTags.ts";
import MailMigration from "../persistence/Migrations/117_WorkflowMailSender.ts";
import PoolsMigration from "../persistence/Migrations/118_WorkflowPools.ts";
import SubjectMigration from "../persistence/Migrations/119_WorkflowRunSubject.ts";
import OpenedRunReceiptsMigration from "../persistence/Migrations/122_WorkflowOpenedRunReceipts.ts";
import TagIndexMigration from "../persistence/Migrations/123_WorkflowRunTagIndex.ts";
import ResultPreviewsMigration from "../persistence/Migrations/131_WorkflowRunResultPreviews.ts";
import StepMessageMigration from "../persistence/Migrations/182_WorkflowStepMessage.ts";
import { WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import * as WorkflowEngine from "./WorkflowEngine.ts";
import { WorkflowForge } from "./WorkflowForge.ts";
import * as WorkflowRuntime from "./WorkflowRuntime.ts";
import * as Workflows from "./Workflows.ts";

const owner = "mcp:launch:08043aa9b0e083fc0d98cb004b21ea7b6038cd66d19c5eab466de7b346fdfe5e";
const event = {
  key: "a".repeat(64),
  incident: "b".repeat(64),
  state: "failed",
  decision: "",
  revision: "",
  run: "42",
};

it.live(
  "the prepared inbox workflow uses no idle model and recovers an ambiguous dispatch across restart",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "upstream-inbox-workflow-" });
      yield* fs.makeDirectory(path.join(root, "azure-pipelines"));
      const inbox = path.join(root, "inbox.json");
      yield* fs.writeFileString(inbox, "[]");
      yield* fs.writeFileString(
        path.join(root, "environment-id"),
        "4cbfaa33-a322-4371-876c-fa8401da0bc1",
      );
      yield* fs.writeFileString(
        path.join(root, "upstream-inbox.config.json"),
        JSON.stringify({
          repository: root,
          python: "/usr/bin/python3",
          environmentFile: path.join(root, "environment-id"),
        }),
      );
      // The real detector has separate Git/process tests. This boundary supplies its durable results.
      yield* fs.writeFileString(
        path.join(root, "azure-pipelines/upstream-inbox.py"),
        "import json,sys\nfrom pathlib import Path\nv=json.loads((Path(sys.argv[1])/'inbox.json').read_text())\nprint(json.dumps(any(x['key']==sys.argv[2] for x in v) if len(sys.argv)>2 else v))\n",
      );
      const definition = path.join(root, "upstream-inbox.workflow.mjs");
      yield* fs.copyFile(
        NodeURL.fileURLToPath(
          new URL("../../../../azure-pipelines/upstream-inbox.workflow.mjs", import.meta.url),
        ),
        definition,
      );
      const definitions = yield* WorkflowRuntime.loadDefinitions(definition);
      const database = NodeSqliteClient.layer({ filename: path.join(root, "state.sqlite") });
      yield* Effect.provide(
        Effect.andThen(WorkflowsMigration, SkippedMigration).pipe(
          Effect.andThen(TagsMigration),
          Effect.andThen(MailMigration),
          Effect.andThen(PoolsMigration),
          Effect.andThen(SubjectMigration),
          Effect.andThen(OpenedRunReceiptsMigration),
          Effect.andThen(TagIndexMigration),
          Effect.andThen(ResultPreviewsMigration),
          Effect.andThen(StepMessageMigration),
        ),
        database,
      );
      const accepted = new Set<string>();
      let loseResponse = true;
      let saveReceipt = true;
      let calls = 0;
      const agents = WorkflowAgents.of({
        start: (input) =>
          Effect.gen(function* () {
            assert.equal(input.thread, owner);
            assert.equal(input.environment, undefined);
            calls++;
            accepted.add(input.key);
            if (loseResponse) {
              return yield* new WorkflowAgentError({ reason: "Accepted turn response was lost" });
            }
            return { threadId: owner, turnId: input.key };
          }),
        result: () =>
          (saveReceipt ? fs.writeFileString(inbox, "[]") : Effect.void).pipe(
            Effect.orDie,
            Effect.as({
              ending: "completed" as const,
              reply: "Visible delivery saved",
              detail: "",
            }),
          ),
        interrupt: () =>
          Effect.die("The notification workflow must not interrupt its owning thread."),
      });
      const noForge = () => Effect.die("The inbox workflow must not poll or mutate PRs/issues.");
      const engine = () =>
        WorkflowEngine.layer(definitions).pipe(
          Layer.provide(Layer.succeed(WorkflowAgents, agents)),
          Layer.provide(
            Layer.succeed(
              WorkflowForge,
              WorkflowForge.of({
                issues: {
                  list: noForge,
                  listPage: noForge,
                  read: noForge,
                  comment: noForge,
                  setState: noForge,
                  create: noForge,
                },
                pullRequests: {
                  list: noForge,
                  listPage: noForge,
                  read: noForge,
                  comment: noForge,
                  act: noForge,
                },
              }),
            ),
          ),
          Layer.provide(database),
          Layer.provide(NodeCrypto.layer),
        );
      const boot = <A, E>(use: Effect.Effect<A, E, Workflows.Workflows>) =>
        Effect.scoped(Effect.provide(use, engine()));
      let handler = "";
      const beforeRestart = new Set<string>();
      yield* boot(
        Effect.gen(function* () {
          const workflows = yield* Workflows.Workflows;
          yield* workflows.sweep;
          const empty = yield* workflows.start(
            "azure-upstream-inbox",
            { scheduledAt: "empty" },
            { idempotencyKey: "empty" },
          );
          yield* workflows.waitFor(empty.runId, (run) => run.status === "skipped");
          assert.equal(calls, 0);
          yield* fs.writeFileString(inbox, JSON.stringify([event]));
          const tick = yield* workflows.start(
            "azure-upstream-inbox",
            { scheduledAt: "incident" },
            { idempotencyKey: "incident" },
          );
          yield* workflows.waitFor(tick.runId, (run) => run.status === "completed");
          handler = (yield* workflows.list()).find(
            (run) => run.workflow === "azure-upstream-notice",
          )!.runId;
          yield* workflows.waitFor(handler, (run) => run.status === "paused");
          assert.equal(accepted.size, 1);
          assert.deepStrictEqual(JSON.parse(yield* fs.readFileString(inbox)), [event]);
          for (const run of yield* workflows.list()) beforeRestart.add(run.runId);
        }),
      );
      // Model a server returning after its persisted interval was missed, using only the test DB.
      yield* Effect.provide(
        Effect.flatMap(
          SqlClient.SqlClient,
          (sql) => sql`UPDATE workflow_triggers SET next_at = '2000-01-01T00:00:00.000Z'`,
        ),
        database,
      );
      // The inbox was not acknowledged by a lost send response. Restart the engine over the same DB.
      loseResponse = false;
      yield* boot(
        Effect.gen(function* () {
          const workflows = yield* Workflows.Workflows;
          yield* workflows.sweep;
          yield* workflows.sweep;
          const caughtUp = (yield* workflows.list()).filter(
            (run) => run.workflow === "azure-upstream-inbox" && !beforeRestart.has(run.runId),
          );
          assert.equal(caughtUp.length, 1);
          yield* workflows.waitFor(caughtUp[0]!.runId, (run) => run.status === "completed");
          assert.equal(
            (yield* workflows.list()).filter((run) => run.workflow === "azure-upstream-notice")
              .length,
            1,
          );
          yield* workflows.resume(handler);
          yield* workflows.waitFor(handler, (run) => run.status === "completed");
          assert.equal(accepted.size, 1);
          assert.isAtLeast(calls, 2);
          assert.deepStrictEqual(JSON.parse(yield* fs.readFileString(inbox)), []);
          const after = yield* workflows.start(
            "azure-upstream-inbox",
            { scheduledAt: "after" },
            { idempotencyKey: "after" },
          );
          yield* workflows.waitFor(after.runId, (run) => run.status === "skipped");
          assert.equal(accepted.size, 1);
          // A completed agent turn alone is not delivery. Keep the handler visibly paused.
          saveReceipt = false;
          const recovery = { ...event, key: "c".repeat(64), state: "recovered" };
          yield* fs.writeFileString(inbox, JSON.stringify([recovery]));
          const followup = yield* workflows.start(
            "azure-upstream-inbox",
            { scheduledAt: "recovery" },
            { idempotencyKey: "recovery" },
          );
          yield* workflows.waitFor(followup.runId, (run) => run.status === "completed");
          const unresolved = (yield* workflows.list()).find(
            (run) => run.workflow === "azure-upstream-notice" && run.runId !== handler,
          )!;
          yield* workflows.waitFor(unresolved.runId, (run) => run.status === "paused");
          assert.deepStrictEqual(JSON.parse(yield* fs.readFileString(inbox)), [recovery]);
          const beforeReconcile = calls;
          // Owner finishes the original delivery; verification resumes without another model turn.
          yield* fs.writeFileString(inbox, "[]");
          yield* workflows.resume(unresolved.runId);
          yield* workflows.waitFor(unresolved.runId, (run) => run.status === "completed");
          assert.equal(calls, beforeReconcile);
        }),
      );
    }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);
