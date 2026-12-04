import { describe, expect, it } from "vite-plus/test";

import { resolveThreadTriageDisplay, type ThreadTriageShell } from "./threadTriage.ts";

const stopped: ThreadTriageShell = {};
const label = { kind: "my-move", note: "try PR #49" } as const;

describe("resolveThreadTriageDisplay", () => {
  it.each([
    ["a stopped thread with no label shows nothing", stopped, true, false, null],
    ["my move shows its note", { ...stopped, triageLabel: label }, true, false, label],
    ["a live state wins over the label", { ...stopped, triageLabel: label }, false, false, null],
    [
      "a settled thread is sorted",
      { triageLabel: label, settledOverride: "settled" },
      true,
      false,
      null,
    ],
    ["a snoozed thread is sorted", { triageLabel: label }, true, true, null],
  ] as const)("%s", (_name, shell, isStopped, snoozed, expected) => {
    expect(resolveThreadTriageDisplay(shell, { stopped: isStopped, snoozed })).toEqual(expected);
  });
});
