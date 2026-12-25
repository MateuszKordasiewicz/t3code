// oxlint-disable effecttsgo/node-builtin-import -- Resolves workspace tsconfig paths synchronously in Node.
import * as NodePath from "node:path";
import * as Schema from "effect/Schema";
import ts from "typescript-legacy";
import { expect, it } from "vite-plus/test";

const decodeConfig = Schema.decodeUnknownSync(
  Schema.Struct({
    extends: Schema.optional(Schema.Union([Schema.String, Schema.Array(Schema.String)])),
    compilerOptions: Schema.Struct({
      paths: Schema.optional(Schema.Record(Schema.String, Schema.Array(Schema.String))),
    }),
  }),
);

function readConfig(file: string) {
  const result = ts.readConfigFile(file, ts.sys.readFile);
  expect(result.error, file).toBeUndefined();
  const config: unknown = result.config;
  return decodeConfig(config);
}

it.each(["web", "mobile"])("preserves %s base aliases in its typecheck override", (app) => {
  const directory = NodePath.resolve(import.meta.dirname, "../apps", app);
  const base = readConfig(NodePath.join(directory, "tsconfig.json"));
  const override = readConfig(NodePath.join(directory, "tsconfig.typecheck.json"));
  expect(override.extends).toBe("./tsconfig.json");
  // Both configs live in the same directory; extending a config replaces its paths map.
  for (const [alias, targets] of Object.entries(base.compilerOptions.paths ?? {})) {
    expect(override.compilerOptions.paths?.[alias], `${app}: ${alias}`).toEqual(targets);
  }
});
