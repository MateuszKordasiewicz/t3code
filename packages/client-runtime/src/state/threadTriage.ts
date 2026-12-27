import type { ThreadTriageLabel } from "@t3tools/contracts/threadTriage";

export interface ThreadTriageShell {
  readonly triageLabel?: ThreadTriageLabel | null;
  readonly settledOverride?: "settled" | "active" | null;
}

/** What a thread row shows about who acts next. `null` shows nothing. */
export type ThreadTriageDisplay = { readonly kind: "my-move"; readonly note: string | null };

/**
 * Live states always win, so only a stopped thread shows a label. Snoozed and settled threads
 * are already sorted; callers pass `snoozed` as their list already resolved it.
 */
export function resolveThreadTriageDisplay(
  shell: ThreadTriageShell,
  options: { readonly stopped: boolean; readonly snoozed: boolean },
): ThreadTriageDisplay | null {
  if (!options.stopped || options.snoozed) return null;
  if (shell.settledOverride === "settled") return null;
  if (shell.triageLabel != null) return { kind: "my-move", note: shell.triageLabel.note };
  return null;
}
