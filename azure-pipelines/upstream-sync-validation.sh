#!/usr/bin/env bash
set -euo pipefail

trusted_dir=$(dirname "$(realpath "${BASH_SOURCE[0]}")")
source "$trusted_dir/linux-server-build.sh"

docker_host() {
  # Exclude the agent's Docker client configuration, including proxy credentials.
  env -u DOCKER_CONTEXT docker --host unix:///var/run/docker.sock --config "$scratch/docker" "$@"
}

install_firewall() {
  # Filter after DNAT and before Docker's forwarding rules. The build needs public
  # package registries and tool downloads. The smoke container runs offline.
  sudo nft -f - <<EOF
table inet $isolation {
  chain input {
    type filter hook input priority -10; policy accept;
    iifname "$isolation" drop
  }
  chain forward {
    type filter hook forward priority -10; policy accept;
    iifname "$isolation" meta nfproto ipv6 drop
    iifname "$isolation" ip daddr { 0.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10, 127.0.0.0/8, 168.63.129.16, 169.254.0.0/16, 172.16.0.0/12, 192.0.0.0/24, 192.168.0.0/16, 198.18.0.0/15, 224.0.0.0/3 } drop
    iifname "$isolation" ip daddr 1.1.1.1 udp dport 53 accept
    iifname "$isolation" ip daddr 1.1.1.1 tcp dport 53 accept
    iifname "$isolation" tcp dport { 80, 443 } accept
    iifname "$isolation" drop
  }
}
EOF
}

start_sandbox() {
  local name=$1 network=$2
  docker_host create --name "$name" --network "$network" --dns 1.1.1.1 \
    --user 21001:21001 --cap-drop ALL --security-opt no-new-privileges \
    --ipc private --cgroupns private --pids-limit 640 --memory 12g --log-driver none \
    "$image" /usr/bin/sleep infinity >/dev/null
  docker_host inspect "$name" | jq -e --arg network "$network" '.[0] |
    .Mounts == [] and .Config.User == "21001:21001" and
    all(.Config.Env[]; startswith("PATH=")) and
    .HostConfig.NetworkMode == $network and .HostConfig.PidMode == "" and
    .HostConfig.IpcMode == "private" and .HostConfig.CgroupnsMode == "private" and
    .HostConfig.Privileged == false and
    .HostConfig.CapDrop == ["ALL"] and (.HostConfig.CapAdd | length) == 0 and
    .HostConfig.SecurityOpt == ["no-new-privileges"] and (.HostConfig.Devices | length) == 0 and
    (.HostConfig.PortBindings | length) == 0' >/dev/null
  docker_host start "$name" >/dev/null
}

candidate_stage() {
  docker_host exec -e T3_SOURCE_COMMIT="$T3_SOURCE_COMMIT" -e T3_SOURCE_DIR=/work/source \
    -e T3_SOURCE_BASE="$T3_SOURCE_BASE" -e T3_BUILD_TEMP_DIR=/work/tmp -e T3CODE_TELEMETRY_CHANNEL=dev -e NO_COLOR=1 \
    "$build_container" /bin/bash /usr/local/lib/t3-linux-server-build.sh "$@"
}

has_infrastructure_error() {
  grep -Eiq \
    -e 'EAI_AGAIN|ENOTFOUND|ECONNRESET|ECONNREFUSED|EHOSTUNREACH|ENETUNREACH|ETIMEDOUT|ERR_PNPM_(FETCH|META_FETCH)' \
    -e 'ENOSPC|ENOMEM|EACCES|ENFILE|EMFILE|out of memory|no space left|permission denied' \
    -e 'network.*(unavailable|unreachable)|certificate (has expired|verify failed)' \
    -e 'EADDR(INUSE|NOTAVAIL)|address already in use|timed? ?out|no (HTTP )?200|killed by signal|SIG(TERM|KILL)' "$1"
}

candidate_lockfile_error() {
  [[ "$1" == 1 ]] && ! has_infrastructure_error "$2" &&
    grep -Eq '^[[:space:]]*(Error: )?ERR_PNPM_(OUTDATED_LOCKFILE|FROZEN_LOCKFILE_WITH_OUTDATED_LOCKFILE|LOCKFILE_CONFIG_MISMATCH|INCONSISTENT_PATCH_HASH|LOCKFILE_MISSING_DEPENDENCY|NO_LOCKFILE)([[:space:]]|$)' "$2"
}

candidate_translation_error() {
  [[ "$1" == 1 ]] && ! has_infrastructure_error "$2" &&
    grep -Eq '^apps/(web|mobile|desktop): [a-zA-Z-]+\.json is missing [0-9a-f]+ ' "$2" &&
    ! grep -E '^apps/' "$2" | grep -Ev '^apps/(web|mobile|desktop): [a-zA-Z-]+\.json is missing [0-9a-f]+ '
}

report_candidate_failure() {
  local reason=$1
  echo "Candidate $T3_SOURCE_COMMIT failed Linux validation ($reason)."
  if [[ "${T3_REPORT_CANDIDATE_FAILURE,,}" == true ]]; then
    printf '##vso[task.setvariable variable=validationResult;isOutput=true]%s\n' "$reason"
    exit 0
  fi
  exit 1
}

smoke_exec() {
  # Bound commands inside the container so a hung archive cannot leave them running.
  docker_host exec "$smoke_container" /usr/bin/timeout --kill-after=2 10 "$@"
}

smoke_program() {
  local executable=$1
  shift
  # Distinguish the program's exit 0/1 from Docker exec failures and probe timeouts.
  docker_host exec -w "${executable%/*}" "$smoke_container" /usr/bin/timeout --kill-after=2 10 /bin/sh -c '
    status=0
    /usr/bin/env -i HOME=/work/tmp TMPDIR=/work/tmp PATH= "$@" || status=$?
    case "$status" in
      0) exit 20 ;;
      1) exit 21 ;;
      *) exit 22 ;;
    esac
  ' sh "$executable" "$@"
}

smoke_archive() {
  local archive=$1 version=$2
  local root="/work/extracted/t3-$version-linux-x64" status ldd loaded bundled resolved file result port=47700 server_pid
  local executable="$root/t3"
  local log="$scratch/smoke.log"
  local output="$scratch/smoke.stdout"
  echo "Smoke-testing the archive in an offline sandbox"
  run_logged docker_host exec -i "$smoke_container" /usr/bin/timeout --kill-after=2 30 \
    /usr/bin/tar --no-same-owner --no-same-permissions -xzf - -C /work/extracted < "$archive"
  for file in t3 client/index.html lib/libatomic.so.1 lib/libatomic.so.1.LICENSE; do
    result=$(smoke_exec /bin/sh -c 'if [ -f "$1" ]; then echo present; else echo missing; fi' sh "$root/$file")
    if [[ "$result" == missing ]]; then
      echo "Missing archive file $file"
      report_candidate_failure smoke-archive
    fi
    [[ "$result" == present ]] || return 1
  done

  smoke_exec /usr/bin/ldd "$executable" > "$log" 2>&1 || { sanitize_log < "$log"; return 1; }
  ldd=$(cat "$log")
  sanitize_log < "$log"
  loaded=$(sed -nE 's/^[[:space:]]*libatomic\.so\.1 => (\/.*) \(0x[0-9a-f]+\)$/\1/p' <<<"$ldd")
  bundled=$(smoke_exec /usr/bin/realpath -e "$root/lib/libatomic.so.1")
  if [[ -z "$loaded" ]]; then
    has_infrastructure_error "$log" && return 1
    report_candidate_failure smoke-libatomic
  fi
  resolved=$(smoke_exec /usr/bin/realpath -e -- "$loaded")
  if [[ "$resolved" != "$bundled" ]]; then
    report_candidate_failure smoke-libatomic
  fi

  status=0
  smoke_program "$executable" --version > "$output" 2> "$log" || status=$?
  run_logged cat "$output" "$log"
  [[ "$status" == 20 || "$status" == 21 ]] && ! has_infrastructure_error "$log" &&
    ! has_infrastructure_error "$output" || return 1
  if [[ "$status" != 20 ]] || ! grep -Fq -- "$version" "$output"; then
    report_candidate_failure smoke-executable
  fi

  status=0
  smoke_program "$executable" __service-launcher > "$output" 2> "$log" || status=$?
  run_logged cat "$output" "$log"
  [[ "$status" == 20 || "$status" == 21 ]] && ! has_infrastructure_error "$log" &&
    ! has_infrastructure_error "$output" || return 1
  if [[ "$status" != 21 ]] || ! grep -Fq 'T3CODE_HOME is required' "$log"; then
    report_candidate_failure smoke-executable
  fi

  status=0
  smoke_http "$port" >/dev/null 2>&1 || status=$?
  [[ "$status" == 7 ]] || { echo "The smoke port was unavailable before launch." >&2; return 1; }
  docker_host exec -w "$root" "$smoke_container" /usr/bin/env -i HOME=/work/tmp PATH= TMPDIR=/work/tmp \
    T3CODE_HOME=/work/tmp/home T3CODE_TELEMETRY_ENABLED=false \
    "$executable" serve --host 127.0.0.1 --port "$port" --no-browser > "$log" 2>&1 &
  server_pid=$!
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)) && kill -0 "$server_pid" 2>/dev/null; do
    if result=$(smoke_http "$port" 2>/dev/null) && [[ "$result" == 200 ]] &&
        kill -0 "$server_pid" 2>/dev/null; then
      echo "The archive served HTTP 200."
      return 0
    fi
    sleep 0.25
  done
  sanitize_log < "$log"
  echo "The smoke server did not become ready. The readiness check does not identify a repairable error." >&2
  return 1
}

smoke_http() {
  smoke_exec /usr/bin/curl --noproxy '*' --max-time 2 --silent --output /dev/null \
    --write-out '%{http_code}' "http://127.0.0.1:$1/"
}

candidate_version() {
  local base date
  # Match resolve-nightly-release.ts using only the pinned commit's data.
  base=$(git --git-dir="$T3_CANDIDATE_GIT_DIR" show "$T3_SOURCE_COMMIT:apps/desktop/package.json" |
    jq -er '.version | sub("[-+].*$"; "") | match("^[0-9]+\\.[0-9]+\\.[0-9]+$").string |
      split(".") | .[2] |= (tonumber + 1 | tostring) | join(".")')
  date=$(TZ=UTC git --git-dir="$T3_CANDIDATE_GIT_DIR" show -s --format=%cd --date=format-local:%Y%m%d "$T3_SOURCE_COMMIT")
  printf '%s-nightly.%s.%s\n' "$base" "$date" "$T3_RUN_NUMBER"
}

cleanup_validation() {
  docker_host rm -f "$build_container" "$smoke_container" >/dev/null 2>&1 || true
  docker_host network rm "$isolation" >/dev/null 2>&1 || true
  sudo nft delete table inet "$isolation" 2>/dev/null || true
  docker_host image rm "$image" >/dev/null 2>&1 || true
  rm -rf -- "$scratch"
}

validate_candidate() {
  local version archive status suffix
  [[ "$T3_SOURCE_COMMIT" =~ ^[0-9a-f]{40}$ && "$T3_RUN_NUMBER" =~ ^[1-9][0-9]*$ &&
    "$(git --git-dir="$T3_CANDIDATE_GIT_DIR" rev-parse HEAD)" == "$T3_SOURCE_COMMIT" ]]
  version=$(candidate_version)
  [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+-nightly\.[0-9]{8}\.[0-9]+$ ]]
  scratch=$(mktemp -d)
  suffix=${scratch: -10}
  isolation="t3v${suffix,,}"
  image="$isolation:local"
  build_container="$isolation-build"
  smoke_container="$isolation-smoke"
  trap cleanup_validation EXIT
  mkdir "$scratch/docker"

  echo "Preparing the candidate sandbox for $T3_SOURCE_COMMIT"
  tar -C "$trusted_dir" -cf - upstream-sync-validation.Dockerfile linux-server-build.sh |
    run_logged docker_host build -f upstream-sync-validation.Dockerfile -t "$image" -
  if ! command -v nft >/dev/null; then
    sudo apt-get update
    sudo apt-get install -y nftables
  fi
  install_firewall
  docker_host network create -o "com.docker.network.bridge.name=$isolation" "$isolation" >/dev/null
  start_sandbox "$build_container" "$isolation"

  tar -C "$T3_CANDIDATE_GIT_DIR" -cf - . |
    run_logged docker_host exec -i "$build_container" /usr/bin/tar -xf - -C /work/source/.git
  local cleanup_candidate_git=${T3_CLEANUP_CANDIDATE_GIT_DIR:-false}
  if [[ "${cleanup_candidate_git,,}" == true ]]; then
    local candidate_git_dir
    candidate_git_dir=$(realpath -e -- "$T3_CANDIDATE_GIT_DIR")
    [[ "$candidate_git_dir" != / && -f "$candidate_git_dir/HEAD" && -d "$candidate_git_dir/objects" ]]
    rm -rf -- "$candidate_git_dir"
  fi
  run_logged docker_host exec -w /work/source "$build_container" /usr/bin/git config core.bare false
  run_logged docker_host exec -w /work/source "$build_container" /usr/bin/git reset --hard "$T3_SOURCE_COMMIT"
  run_logged candidate_stage bootstrap
  if candidate_stage install > "$scratch/install.log" 2>&1; then
    sanitize_log < "$scratch/install.log"
  else
    status=$?
    sanitize_log < "$scratch/install.log"
    if candidate_lockfile_error "$status" "$scratch/install.log"; then
      report_candidate_failure dependency-lockfile
    fi
    echo "Dependency installation did not report a repairable lockfile error." >&2
    return 1
  fi
  run_logged candidate_stage changes
  if candidate_stage translations > "$scratch/translations.log" 2>&1; then
    sanitize_log < "$scratch/translations.log"
  else
    status=$?
    sanitize_log < "$scratch/translations.log"
    if candidate_translation_error "$status" "$scratch/translations.log"; then
      report_candidate_failure translation-catalog
    fi
    echo "Translation validation did not report repairable missing locale entries." >&2
    return 1
  fi
  run_logged candidate_stage package "$version"

  archive="$scratch/t3-$version-linux-x64.tar.gz"
  # Copy opaque bytes through stdout. The host never extracts a candidate archive.
  docker_host exec "$build_container" /usr/bin/timeout --kill-after=2 30 /usr/bin/cat \
    "/work/source/release-cli/${archive##*/}" 2> >(sanitize_log >&2) |
    head -c 536870913 > "$archive"
  [[ -s "$archive" && "$(stat -c %s "$archive")" -le 536870912 ]]
  docker_host rm -f "$build_container" >/dev/null
  start_sandbox "$smoke_container" none
  smoke_archive "$archive" "$version"
  echo "##vso[build.updatebuildnumber]$version"
  publish_archive "$archive" "$version"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  validate_candidate
fi
