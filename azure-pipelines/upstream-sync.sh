#!/usr/bin/env bash
set -euo pipefail

trusted_dir=$(dirname "$(realpath "${BASH_SOURCE[0]}")")
main_ref=refs/heads/main
upstream_url=https://github.com/pingdotgg/t3code.git
target_ref="$main_ref"
pilot_ref=refs/heads/sync/azure-upstream-control/pilot

fail() {
  printf '##vso[task.logissue type=error]%s\n' "$*"
  exit 1
}

azure_git() {
  git -c "http.extraheader=AUTHORIZATION: bearer $SYSTEM_ACCESSTOKEN" "$@"
}

azure_api() {
  local path=$1
  shift
  local endpoint
  endpoint="${SYSTEM_COLLECTIONURI}${SYSTEM_TEAMPROJECTID}/_apis"
  curl --silent --show-error --fail-with-body --max-time 30 \
    -H "Authorization: Bearer $SYSTEM_ACCESSTOKEN" "$@" "$endpoint/$path?api-version=7.1"
}

azure_git_api() {
  local path=$1
  shift
  azure_api "git/repositories/$BUILD_REPOSITORY_ID/$path" "$@"
}

select_target() {
  [[ "${TRIAL_TARGET:-}" != none ]] || TRIAL_TARGET=''
  [[ "${TRIAL_BASE:-}" != none ]] || TRIAL_BASE=''
  [[ "${TRIAL_UPSTREAM:-}" != none ]] || TRIAL_UPSTREAM=''
  if [[ -z "${TRIAL_TARGET:-}" ]]; then
    [[ -z "${TRIAL_UPSTREAM:-}" && -z "${TRIAL_BASE:-}" && "${TRIAL_MODE:-repair}" == repair ]] ||
      fail "Pinned trial commits and test modes require a disposable target."
    return
  fi
  if [[ "$BUILD_REASON" != Manual ||
        ! "$TRIAL_TARGET" =~ ^[a-z0-9][a-z0-9-]{0,59}$ ||
        ! "${TRIAL_BASE:-}" =~ ^[0-9a-f]{40}$ ||
        ! "${TRIAL_UPSTREAM:-}" =~ ^[0-9a-f]{40}$ ]]; then
    fail "A trial requires a manual run, a disposable target name, and full target and upstream SHAs."
  fi
  target_ref="refs/heads/sync/azure-upstream-trial/$TRIAL_TARGET"
}

sync_commit() {
  local tree=$1 base=$2 upstream=$3 date
  date=$(git show -s --format=%cI "$upstream")
  GIT_AUTHOR_DATE="$date" GIT_COMMITTER_DATE="$date" git \
    -c user.name='T3 Code upstream sync' -c user.email='t3code-upstream-sync@users.noreply.github.com' \
    commit-tree "$tree" -p "$base" -p "$upstream" -m "chore: sync T3 Code upstream"
}

batches_today() {
  local base=$1 day commit candidate count=0
  day="$(date -u +%Y-%m-%d)T00:00:00Z"
  while IFS= read -r commit; do
    candidate=$(git rev-parse --verify -q "$commit^2" 2>/dev/null || true)
    if [[ -n "$candidate" ]]; then
      case "$(git show -s --format=%s "$candidate")" in
        'chore: sync T3 Code upstream'|'chore: repair T3 Code upstream merge')
          ((count += 1)) ;;
      esac
    fi
  done < <(git rev-list --first-parent --since="$day" "$base")
  printf '%s\n' "$count"
}

select_batch() {
  local base=$1 tip=$2 anchor
  anchor=$(git merge-base "$base" "$tip") || fail "The upstream merge base is missing."
  git rev-list --first-parent "$tip" | grep -Fx "$anchor" >/dev/null ||
    fail "The upstream merge base is outside upstream's first-parent history."
  local -a pending
  mapfile -t pending < <(git rev-list --first-parent --reverse "$anchor..$tip")
  ((${#pending[@]} > 0)) || fail "No first-parent upstream commits remain to sync."
  local count=${#pending[@]}
  if ((count > 50)); then
    count=50
  fi
  printf 'Selected upstream batch: %s of %s remaining first-parent commits, through %s.\n' \
    "$count" "${#pending[@]}" "${pending[count - 1]}" >&2
  printf '%s\n' "${pending[count - 1]}"
}

pilot_repair_allowed() {
  [[ "$target_ref" != "$main_ref" ||
    ( "$BUILD_SOURCEBRANCH" == "$main_ref" &&
      "${VM_REPAIR_ENABLED:-}" == true ) ]]
}

write_repair_bundle() {
  local commit=$1
  mkdir -p "$SYNC_DIR/artifact"
  git update-ref refs/t3-upstream/input "$commit"
  git bundle create "$SYNC_DIR/artifact/input.bundle" refs/t3-upstream/input
  git update-ref -d refs/t3-upstream/input "$commit"
  sha256sum "$SYNC_DIR/artifact/input.bundle" | cut -d ' ' -f 1 > "$SYNC_DIR/input.sha256"
  touch "$SYNC_DIR/repair-needed"
  echo '##vso[task.setvariable variable=repairNeeded]true'
}

main_batch_blocked() {
  local base=$1 dry_run=$2
  if [[ "$target_ref" == "$main_ref" ]]; then
    if [[ "$dry_run" == false && "$(batches_today "$base")" -ge 4 ]]; then
      echo "Result: daily cap of four merged upstream batches reached (UTC)."
      return 0
    fi
    if [[ "$dry_run" == false ]]; then
      local active_prs pending
      active_prs=$(azure_git_api pullrequests --get \
        --data-urlencode 'searchCriteria.status=active' \
        --data-urlencode "searchCriteria.targetRefName=$main_ref" \
        --data-urlencode '$top=1000')
      pending=$(jq -er --arg target "$main_ref" '
        [.value[] | select(.status == "active" and .isDraft != true and .targetRefName == $target
          and (.sourceRefName | startswith("refs/heads/sync/azure-upstream/")))] | length
      ' <<< "$active_prs") || fail "Could not inspect active upstream sync PRs."
      if ((pending > 0)); then
        echo "Result: an upstream sync PR is already pending."
        return 0
      fi
    fi
  fi
  return 1
}

prepare() {
  if [[ "$BUILD_REASON" == Schedule ]]; then
    case "$CRON_SCHEDULE:$(TZ=America/New_York date +%z)" in
      'Eastern daylight time:-0400'|'Eastern standard time:-0500') ;;
      *)
        echo "Result: skipped UTC trigger outside the current Eastern offset."
        return
        ;;
    esac
  fi
  local dry_run=false
  if [[ "$BUILD_REASON" == Manual && "${DRY_RUN,,}" == true ]]; then
    dry_run=true
  fi
  if [[ "$dry_run" == false && "$target_ref" == "$main_ref" && "$BUILD_SOURCEBRANCH" != "$main_ref" ]]; then
    fail "Publishing an upstream sync requires running the pipeline on main."
  fi

  if [[ "${DECISION_ID:-none}" != none ]]; then
    [[ "$BUILD_REASON" == Manual && "$dry_run" == false && "${TRIAL_MODE:-repair}" == repair ]] ||
      fail "A saved reply requires an authorized manual continuation, not a dry run."
    pilot_repair_allowed || fail "Pilot repair is not enabled for this target."
    if [[ "$target_ref" == "$main_ref" ]]; then
      azure_git fetch --no-tags origin "$target_ref"
      local current_base
      current_base=$(git rev-parse FETCH_HEAD)
      if main_batch_blocked "$current_base" false; then return; fi
    fi
    python3 "$trusted_dir/upstream-sync-decision.py" prepare "$DECISION_ID" "$SYNC_DIR"
    local decision_target
    decision_target=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["record"]["pins"]["target"])' "$SYNC_DIR/decision.json")
    [[ "$decision_target" == "$target_ref" ]] || fail "Saved question belongs to another target."
    local -a decision_inputs
    readarray -t decision_inputs < "$SYNC_DIR/inputs"
    [[ -z "${TRIAL_BASE:-}" || "${decision_inputs[0]}" == "$TRIAL_BASE" ]] || fail "Saved question does not match the trial base."
    [[ -z "${TRIAL_UPSTREAM:-}" || "${decision_inputs[1]}" == "$TRIAL_UPSTREAM" ]] || fail "Saved question does not match the trial upstream."
    printf '##vso[task.setvariable variable=%s;isOutput=true]%s\n' \
      baseline "${decision_inputs[2]}" base "${decision_inputs[0]}" upstream "${decision_inputs[1]}"
    write_repair_bundle "${decision_inputs[2]}"
    cp "$SYNC_DIR/decision.json" "$SYNC_DIR/artifact/decision.json"
    return
  fi

  echo "Fetching Azure target $target_ref and GitHub upstream."
  azure_git fetch --no-tags origin "$target_ref"
  local base upstream tip result exit_code=0 tree commit
  base=$(git rev-parse FETCH_HEAD)
  [[ -z "${TRIAL_BASE:-}" || "$base" == "$TRIAL_BASE" ]] ||
    fail "The fetched Azure target does not match the trial pin."
  git fetch --no-tags "$upstream_url" "${TRIAL_UPSTREAM:-$main_ref}"
  upstream=$(git rev-parse FETCH_HEAD)
  tip=$upstream
  [[ -z "${TRIAL_UPSTREAM:-}" || "$upstream" == "$TRIAL_UPSTREAM" ]] ||
    fail "The fetched upstream commit does not match the trial pin."
  echo "Azure target: $base"
  echo "GitHub upstream: $upstream"

  if git merge-base --is-ancestor "$upstream" "$base"; then
    [[ "${TRIAL_MODE:-repair}" == repair ]] || fail "This test mode requires an upstream conflict."
    echo "Result: Already current"
    return
  fi

  if main_batch_blocked "$base" "$dry_run"; then return; fi
  upstream=$(select_batch "$base" "$tip")
  echo "Pinned upstream batch tip: $upstream"

  result=$(git merge-tree --write-tree --name-only --no-messages "$base" "$upstream") || exit_code=$?
  tree=${result%%$'\n'*}
  case "$exit_code" in
    0) [[ "${TRIAL_MODE:-repair}" == repair ]] || fail "This test mode requires an upstream conflict." ;;
    1)
      printf 'Conflicting files:\n%s\n' "${result#*$'\n'}"
      if [[ "$dry_run" == true ]] || ! pilot_repair_allowed; then
        fail "Result: Conflict. Resolve the files listed in this step before syncing."
      fi
      ;;
    *) fail "Git could not compute the merge (exit $exit_code)." ;;
  esac

  commit=$(sync_commit "$tree" "$base" "$upstream")
  printf '##vso[task.setvariable variable=%s;isOutput=true]%s\n' \
    baseline "$commit" base "$base" upstream "$upstream"
  if ((exit_code == 0)); then
    echo "Result: Clean candidate $commit"
    if [[ "$dry_run" == true ]]; then
      echo "Dry run complete."
      return
    fi
  else
    echo "Result: Conflict. Preparing the exact inputs for one pilot repair."
  fi
  mkdir -p "$SYNC_DIR"
  printf '%s\n' "$base" "$upstream" "$commit" > "$SYNC_DIR/inputs"
  if ((exit_code == 1)); then
    write_repair_bundle "$commit"
  fi
}

candidate_ref() {
  if [[ "$target_ref" == "$main_ref" ]]; then
    printf 'refs/heads/sync/azure-upstream/%s\n' "$1"
  else
    printf 'refs/heads/sync/azure-upstream/trial/%s/%s\n' "$BUILD_BUILDID" "$1"
  fi
}

fetch_candidate() {
  [[ "$CANDIDATE_COMMIT" =~ ^[0-9a-f]{40}$ && "$CANDIDATE_REF" == "$(candidate_ref "$CANDIDATE_COMMIT")" ]] ||
    fail "The validation job did not receive a valid candidate pin."
  local remote
  remote=$(git remote get-url origin)
  mkdir "$T3_CANDIDATE_GIT_DIR"
  git -C "$T3_CANDIDATE_GIT_DIR" init -q --bare --template=''
  azure_git -C "$T3_CANDIDATE_GIT_DIR" fetch --no-tags "$remote" "$CANDIDATE_REF"
  [[ "$(git -C "$T3_CANDIDATE_GIT_DIR" rev-parse FETCH_HEAD)" == "$CANDIDATE_COMMIT" ]] ||
    fail "The candidate moved before validation. Run the sync again."
  git -C "$T3_CANDIDATE_GIT_DIR" update-ref --no-deref HEAD "$CANDIDATE_COMMIT"
  rm "$T3_CANDIDATE_GIT_DIR/FETCH_HEAD"
  echo "Fetched exact candidate $CANDIDATE_COMMIT."
}

prepare_candidate_repair() {
  case "$VALIDATION_FAILURE" in
    dependency-lockfile|translation-catalog|smoke-archive|smoke-libatomic|smoke-executable) ;;
    *) fail "The validation job did not report a recognized candidate failure." ;;
  esac
  if [[ ( "$BUILD_REASON" != Schedule && "${DRY_RUN,,}" == true ) ||
        "${TRIAL_MODE:-repair}" != repair ]] || ! pilot_repair_allowed; then
    fail "Candidate $CANDIDATE_COMMIT failed Linux validation ($VALIDATION_FAILURE). Pilot repair is disabled for this run."
  fi
  [[ "$CANDIDATE_COMMIT" =~ ^[0-9a-f]{40}$ && "$CANDIDATE_BASE" =~ ^[0-9a-f]{40}$ &&
    "$UPSTREAM_COMMIT" =~ ^[0-9a-f]{40}$ && "$CANDIDATE_TREE" =~ ^[0-9a-f]{40}$ &&
    "$CANDIDATE_REF" == "$(candidate_ref "$CANDIDATE_COMMIT")" &&
    ( -z "${TRIAL_BASE:-}" || "$CANDIDATE_BASE" == "$TRIAL_BASE" ) &&
    ( -z "${TRIAL_UPSTREAM:-}" || "$UPSTREAM_COMMIT" == "$TRIAL_UPSTREAM" ) ]] ||
    fail "The repair job did not receive the exact candidate pins."
  check_candidate_refs
  azure_git fetch --no-tags origin "$CANDIDATE_REF"
  [[ "$(git rev-parse FETCH_HEAD)" == "$CANDIDATE_COMMIT" &&
    "$(git show -s --format=%P "$CANDIDATE_COMMIT")" == "$CANDIDATE_BASE $UPSTREAM_COMMIT" &&
    "$(git rev-parse "$CANDIDATE_COMMIT^{tree}")" == "$CANDIDATE_TREE" ]] ||
    fail "The failed candidate does not match the verified tree and parents."

  echo "Preparing one pilot repair of candidate $CANDIDATE_COMMIT ($VALIDATION_FAILURE)."
  mkdir -p "$SYNC_DIR"
  printf '%s\n' "$CANDIDATE_BASE" "$UPSTREAM_COMMIT" "$CANDIDATE_COMMIT" > "$SYNC_DIR/inputs"
  printf '%s\n' "$VALIDATION_FAILURE" > "$SYNC_DIR/candidate-failure"
  write_repair_bundle "$CANDIDATE_COMMIT"
}

check_failed_candidate_refs() {
  local CANDIDATE_BASE CANDIDATE_COMMIT CANDIDATE_REF inputs
  readarray -t inputs < "$SYNC_DIR/inputs"
  CANDIDATE_BASE=${inputs[0]} CANDIDATE_COMMIT=${inputs[2]}
  CANDIDATE_REF=$(candidate_ref "$CANDIDATE_COMMIT")
  check_candidate_refs
}

publish() {
  [[ -f "$SYNC_DIR/inputs" ]] || return 0
  local base upstream baseline commit tree ref existing inputs
  readarray -t inputs < "$SYNC_DIR/inputs"
  base=${inputs[0]} upstream=${inputs[1]} baseline=${inputs[2]}
  commit=$baseline
  if [[ -f "$SYNC_DIR/repair-needed" ]]; then
    [[ -f "$SYNC_DIR/repaired.commit" && -f "$SYNC_DIR/repaired.pack" ]] ||
      fail "The pilot did not return a candidate."
    commit=$(cat "$SYNC_DIR/repaired.commit")
    [[ "$commit" =~ ^[0-9a-f]{40}$ && "$commit" != "$baseline" ]] ||
      fail "The pilot returned an invalid candidate commit ID."
    if [[ "$(head -c 4 "$SYNC_DIR/repaired.pack" | tr -d '\0')" == PACK ]]; then
      git index-pack --strict --fix-thin --stdin < "$SYNC_DIR/repaired.pack" >/dev/null ||
        fail "The pilot returned an invalid Git pack."
    else
      python3 - "$baseline" "$commit" "$SYNC_DIR/repaired.pack" <<'PYUNPACK' ||
import base64
import gzip
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

baseline, expected_commit, pack_path = sys.argv[1:4]
MAX_UNCOMPRESSED = 64 * 1024 * 1024
with gzip.open(pack_path, "rb") as source:
    payload = source.read(MAX_UNCOMPRESSED + 1)
if len(payload) > MAX_UNCOMPRESSED:
    raise SystemExit("repaired patch exceeds uncompressed size limit")
header_line, sep, patch = payload.partition(b"\n")
if not sep:
    raise SystemExit("missing patch header")
header = json.loads(header_line.decode("utf-8"))
if header.get("format") != "t3-patch-v1":
    raise SystemExit("unsupported patch format")
if header.get("commit") != expected_commit:
    raise SystemExit("patch commit mismatch")
expected_tree = header.get("tree", "")
if not re.fullmatch(r"[0-9a-f]{40}", expected_tree):
    raise SystemExit("invalid patch tree")
raw_commit = base64.b64decode(header.get("rawCommit", ""), validate=True)
if not raw_commit.startswith(f"tree {expected_tree}\n".encode("ascii")):
    raise SystemExit("commit tree mismatch")
with tempfile.TemporaryDirectory() as tmp:
    env = {**os.environ, "GIT_INDEX_FILE": str(Path(tmp) / "index")}
    subprocess.run(["git", "read-tree", baseline], env=env, check=True)
    if patch:
        subprocess.run(
            ["git", "-c", "core.autocrlf=false", "apply", "--cached", "--binary", "--whitespace=nowarn"],
            input=patch, env=env, check=True,
        )
    actual_tree = subprocess.check_output(["git", "write-tree"], env=env, text=True).strip()
if actual_tree != expected_tree:
    raise SystemExit(f"reconstructed tree {actual_tree} != expected {expected_tree}")
actual_commit = subprocess.check_output(
    ["git", "hash-object", "-t", "commit", "-w", "--stdin"], input=raw_commit,
).decode("ascii").strip()
if actual_commit != expected_commit:
    raise SystemExit(f"reconstructed commit {actual_commit} != expected {expected_commit}")
PYUNPACK
        fail "The pilot returned an invalid Git pack."
    fi
    [[ "$(git show -s --format=%P "$commit")" == "$base $upstream" ]] ||
      fail "The repaired candidate does not have the exact target and upstream parents."
    if ! git diff --quiet "$baseline" "$commit" -- azure-pipelines/ infra/azure-private-pilot/; then
      fail "The repair changed the Azure pipeline or pilot configuration. Review the candidate manually."
    fi
    if ! git -c core.whitespace=-blank-at-eol,-blank-at-eof,-space-before-tab diff --check "$base" "$commit"; then
      fail "The repaired candidate failed Git's conflict marker check."
    fi
    if [[ -f "$SYNC_DIR/candidate-failure" ]]; then
      git diff --quiet "$baseline" "$commit" -- scripts/smoke-cli-archive.ts scripts/check-changed.ts scripts/i18n-check.ts ||
        fail "The pilot changed the CLI archive smoke checks."
      [[ "$(git rev-parse "$baseline^{tree}")" != "$(git rev-parse "$commit^{tree}")" ]] ||
        fail "The pilot returned the same tree as the failed candidate."
      if [[ "$(cat "$SYNC_DIR/candidate-failure")" == translation-catalog ]]; then
        python3 "$trusted_dir/upstream-sync-state.py" verify-translations "$baseline" "$commit"
      fi
      if [[ ! -f "$SYNC_DIR/decision.json" ]]; then check_failed_candidate_refs; fi
    fi
    echo "Verified repaired candidate $commit for parents $base and $upstream."
  fi
  tree=$(git rev-parse "$commit^{tree}")
  ref=$(candidate_ref "$commit")
  if [[ "$(azure_git ls-remote origin "$target_ref")" != "$base"$'\t'"$target_ref" ]]; then
    fail "The Azure target changed during preparation. Run the sync again."
  fi
  existing=$(azure_git ls-remote origin "$ref")
  if [[ "$existing" == "$commit"$'\t'"$ref" ]]; then
    echo "Candidate branch already exists: $ref"
  else
    echo "Creating candidate branch: $ref"
    azure_git push --force-with-lease="$ref:" origin "$commit:$ref"
  fi
  printf '##vso[task.setvariable variable=%s;isOutput=true]%s\n' \
    commit "$commit" ref "$ref" base "$base" upstream "$upstream" tree "$tree"
}

pilot_head() {
  local remote
  remote=$(azure_git ls-remote origin "$pilot_ref") || return
  if [[ -n "$remote" ]]; then
    azure_git fetch --no-tags origin "$pilot_ref" >&2 || return
    git rev-parse FETCH_HEAD
  fi
}

pilot_commit() {
  local message=$1 parent=$2 tree
  local args=()
  if [[ -n "$parent" ]]; then
    args=(-p "$parent")
  fi
  tree=$(git mktree </dev/null)
  git -c user.name='T3 Code upstream sync' -c user.email='t3code-upstream-sync@users.noreply.github.com' \
    commit-tree "$tree" "${args[@]}" -m "$message"
}

acquire_pilot() {
  local head lease previous description="run $BUILD_BUILDID attempt $SYSTEM_JOBATTEMPT"
  head=$(pilot_head)
  if [[ -f "$SYNC_DIR/candidate-failure" && ! -f "$SYNC_DIR/decision.json" ]]; then
    check_failed_candidate_refs
    [[ "$BUILD_BUILDID" =~ ^[0-9]+$ && "$SYSTEM_JOBATTEMPT" =~ ^[0-9]+$ ]] ||
      fail "Invalid build or job attempt ID."
    if [[ -n "$head" ]]; then
      previous=$(git log -1 --format=%H --grep="^run $BUILD_BUILDID candidate repair attempt [0-9][0-9]*$" "$head")
      [[ -z "$previous" ]] || fail "Run $BUILD_BUILDID already reserved its candidate repair. Start a new sync run to retry."
    fi
    description="run $BUILD_BUILDID candidate repair attempt $SYSTEM_JOBATTEMPT"
  fi
  if [[ -n "$head" && "$(git show -s --format=%s "$head")" != released ]]; then
    fail "The pilot is reserved by $(git show -s --format=%s "$head"). Check that run before retrying."
  fi
  local inputs failure=merge-conflict
  readarray -t inputs < "$SYNC_DIR/inputs"
  if [[ -f "$SYNC_DIR/candidate-failure" ]]; then
    failure=$(cat "$SYNC_DIR/candidate-failure")
  fi
  if [[ -f "$SYNC_DIR/decision.json" ]]; then
    python3 "$trusted_dir/upstream-sync-decision.py" consume "$SYNC_DIR/decision.json"
  else
    python3 "$trusted_dir/upstream-sync-state.py" claim "$target_ref" "${inputs[0]}" "${inputs[1]}" "${inputs[2]}" "$failure"
  fi
  lease=$(pilot_commit "$description" "$head")
  azure_git push --force-with-lease="$pilot_ref:$head" origin "$lease:$pilot_ref" ||
    fail "Another sync reserved the pilot."
  printf '%s\n' "$lease" > "$SYNC_DIR/pilot-lease"
  echo '##vso[task.setvariable variable=pilotReserved]true'
}

release_pilot() {
  [[ -f "$SYNC_DIR/pilot-lease" ]] || return 0
  local lease head released
  lease=$(cat "$SYNC_DIR/pilot-lease")
  head=$(pilot_head)
  [[ "$head" == "$lease" ]] || return 0
  if [[ -f "$SYNC_DIR/pilot-start-requested" && ! -f "$SYNC_DIR/pilot-deallocated" ]]; then
    fail "Pilot deallocation could not be verified. The reservation is held for run $BUILD_BUILDID."
  fi
  if [[ -s "$SYNC_DIR/pilot-commands" ]]; then
    fail "Pilot Run Command deletion could not be verified. The reservation is held for run $BUILD_BUILDID."
  fi
  if [[ -f "$SYNC_DIR/pilot-guest-workspace-requested" && ! -f "$SYNC_DIR/pilot-guest-workspace-cleaned" ]]; then
    fail "Pilot guest workspace cleanup could not be verified. The reservation is held for run $BUILD_BUILDID."
  fi
  released=$(pilot_commit released "$lease")
  azure_git push --force-with-lease="$pilot_ref:$lease" origin "$released:$pilot_ref"
  touch "$SYNC_DIR/pilot-released"
  echo "Released the pilot reservation."
}

check_candidate_refs() {
  local refs
  refs=$(azure_git ls-remote origin "$target_ref" "$CANDIDATE_REF")
  if ! grep -Fxq "$CANDIDATE_BASE"$'\t'"$target_ref" <<< "$refs" ||
    ! grep -Fxq "$CANDIDATE_COMMIT"$'\t'"$CANDIDATE_REF" <<< "$refs"; then
    fail "The Azure target or the candidate moved during validation. Run the sync again."
  fi
}

verify_pr_preview() {
  local pr_id=$1 pr status preview attempt
  for ((attempt = 1; attempt <= 12; attempt++)); do
    pr=$(azure_git_api "pullrequests/$pr_id")
    status=$(jq -er '.mergeStatus' <<< "$pr")
    case "$status" in
      succeeded) break ;;
      queued|notSet) if ((attempt < 12)); then sleep 2; fi ;;
      *) fail "Azure could not prepare the merge preview for PR $pr_id ($status)." ;;
    esac
  done
  if [[ "$status" != succeeded ]]; then
    fail "Azure did not finish preparing the merge preview for PR $pr_id."
  fi

  if ! jq -e --arg source "$CANDIDATE_REF" --arg target "$target_ref" \
    --arg commit "$CANDIDATE_COMMIT" --arg base "$CANDIDATE_BASE" \
    '.status == "active" and .sourceRefName == $source and .targetRefName == $target
     and .lastMergeSourceCommit.commitId == $commit and .lastMergeTargetCommit.commitId == $base' \
    <<< "$pr" >/dev/null; then
    fail "PR $pr_id no longer points to the validated source and target. Run the sync again."
  fi
  local preview_commit
  preview_commit=$(jq -er '.lastMergeCommit.commitId' <<< "$pr")
  preview=$(azure_git_api "commits/$preview_commit")
  if ! jq -e --arg tree "$CANDIDATE_TREE" --arg commit "$CANDIDATE_COMMIT" --arg base "$CANDIDATE_BASE" \
    '.treeId == $tree and .parents == [$base, $commit]' <<< "$preview" >/dev/null; then
    fail "The Azure merge preview for PR $pr_id does not match the validated tree and parents."
  fi
  check_candidate_refs
  echo "Verified Azure merge preview $preview_commit for source $CANDIDATE_COMMIT, target $CANDIDATE_BASE, and tree $CANDIDATE_TREE."
}

require_build_policy() {
  local policies
  policies=$(azure_api policy/configurations --get --data-urlencode '$top=1000')
  if ! jq -e --arg repo "$BUILD_REPOSITORY_ID" --arg target "$target_ref" '
    any(.value[];
      .isEnabled and .isBlocking
      and .settings.buildDefinitionId == 26
      and .settings.manualQueueOnly == false
      and .settings.queueOnSourceUpdateOnly == false
      and .settings.validDuration == 0
      and ((.settings.filenamePatterns // []) | length) == 0
      and any(.settings.scope[]?; .repositoryId == $repo and .refName == $target and .matchKind == "Exact"))
  ' <<< "$policies" >/dev/null; then
    fail "The target requires the blocking Linux server build policy with immediate expiration on target updates."
  fi
}

enable_auto_complete() {
  local pr_id=$1 pr author body armed
  require_build_policy
  pr=$(azure_git_api "pullrequests/$pr_id")
  author=$(jq -er '.createdBy.id' <<< "$pr")
  if ! jq -e '.status == "active" and .isDraft != true' <<< "$pr" >/dev/null; then
    fail "PR $pr_id must be active and ready for review to use automatic completion."
  fi
  verify_pr_preview "$pr_id"
  body=$(jq -n --arg id "$author" \
    '{autoCompleteSetBy:{id:$id},completionOptions:{mergeStrategy:"noFastForward",bypassPolicy:false}}')
  armed=$(azure_git_api "pullrequests/$pr_id" -X PATCH -H 'Content-Type: application/json' --data "$body")
  if ! jq -e '.status == "completed"' <<< "$armed" >/dev/null; then
    jq -e --arg id "$author" '.autoCompleteSetBy.id == $id' <<< "$armed" >/dev/null
    body=$(jq -n --arg id "$author" '{vote:10,id:$id}')
    azure_git_api "pullrequests/$pr_id/reviewers/$author" \
      -X PUT -H 'Content-Type: application/json' --data "$body" | jq -e '.vote == 10' >/dev/null
  fi
  echo "Azure will complete PR $pr_id when its required policies pass."
}

open_pr() {
  local existing run_url description body response pr_id
  echo "Checking that the Azure target and candidate still match the successful build."
  check_candidate_refs
  if [[ "$target_ref" != "$main_ref" ]]; then
    require_build_policy
  fi
  existing=$(azure_git_api pullrequests --get --data-urlencode "searchCriteria.status=active" \
    --data-urlencode "searchCriteria.targetRefName=$target_ref" \
    --data-urlencode "searchCriteria.sourceRefName=$CANDIDATE_REF")
  pr_id=$(jq -r '.value[0].pullRequestId // empty' <<< "$existing")
  if [[ -z "$pr_id" ]]; then
    run_url="${SYSTEM_COLLECTIONURI}${SYSTEM_TEAMPROJECT}/_build/results?buildId=${BUILD_BUILDID}"
    description=$(printf 'Sync upstream `%s` into `%s` at `%s`.\n\nCandidate `%s` passed the [Linux server build and archive smoke test](%s).\n\nThe required Linux build policy verifies that the merge preview still matches this candidate. If either branch advanced, rerun the sync. Use a merge commit to retain upstream history.' \
      "$UPSTREAM_COMMIT" "${target_ref#refs/heads/}" "$CANDIDATE_BASE" "$CANDIDATE_COMMIT" "$run_url")
    body=$(jq -n --arg source "$CANDIDATE_REF" --arg target "$target_ref" --arg description "$description" \
      '{sourceRefName:$source,targetRefName:$target,title:"chore: sync T3 Code upstream",description:$description}')
    response=$(azure_git_api pullrequests -H 'Content-Type: application/json' --data "$body")
    pr_id=$(jq -er '.pullRequestId' <<< "$response")
    echo "Created by $(jq -er '.createdBy.displayName' <<< "$response")."
  fi
  if [[ "$target_ref" == "$main_ref" ]]; then
    enable_auto_complete "$pr_id"
  else
    verify_pr_preview "$pr_id"
  fi
  echo "Result: protected PR at ${SYSTEM_COLLECTIONURI}${SYSTEM_TEAMPROJECT}/_git/${BUILD_REPOSITORY_NAME}/pullrequest/$pr_id"
}

select_target
case "$1" in
  prepare) prepare ;;
  fetch-candidate) fetch_candidate ;;
  prepare-candidate-repair) prepare_candidate_repair ;;
  publish) publish ;;
  acquire-pilot) acquire_pilot ;;
  release-pilot) release_pilot ;;
  open-pr) open_pr ;;
  *) fail "Unknown upstream sync step: $1" ;;
esac
