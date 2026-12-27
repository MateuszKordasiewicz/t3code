#!/usr/bin/env bash
set -euo pipefail

sanitize_log() {
  # Azure interprets logging commands anywhere in subprocess output.
  sed -u -e 's/##vso\[/# #vso[/gI' -e 's/##\[/# #[/g'
}

run_logged() {
  "$@" 2>&1 | sanitize_log
}

bootstrap() {
  local vp_version node_version
  if ! command -v cargo >/dev/null; then
    curl -fsSL https://sh.rustup.rs | run_logged sh -s -- -y --profile minimal --default-toolchain stable
  fi

  vp_version="$(sed -nE 's/^  vite-plus: ([0-9][^ ]*)$/\1/p' pnpm-workspace.yaml)"
  node_version="$(jq -er '.engines.node' package.json)"
  test -n "$vp_version"
  echo "Installing Vite+ and Node.js"
  curl -fsSL https://vite.plus | VP_VERSION="$vp_version" VP_NODE_MANAGER=yes run_logged bash
  run_logged "$VP_HOME/bin/vp" env use "$node_version"
}

install_dependencies() {
  echo "Installing dependencies"
  if [[ -n "${T3_SOURCE_BASE:-}" ]]; then
    run_logged vp install --frozen-lockfile
  else
    run_logged vp install --filter=t3... --filter=@t3tools/web... --filter=@t3tools/scripts... --frozen-lockfile
  fi
}

check_candidate_changes() (
  test -n "$T3_SOURCE_BASE"
  local browsers
  browsers=$(mktemp -d "${T3_BUILD_TEMP_DIR:-${AGENT_TEMPDIRECTORY:-${TMPDIR:-/tmp}}}/t3-validation-browsers.XXXXXXXXXX")
  trap 'rm -rf -- "$browsers"' EXIT
  export PLAYWRIGHT_BROWSERS_PATH="$browsers"
  run_logged node apps/server/node_modules/playwright-core/cli.js install --only-shell chromium
  run_logged vp run check:changed "$T3_SOURCE_BASE" --timeout 2400
)

check_translations() {
  run_logged vp run i18n:check
}

package_archive() {
  local version=$1 key value resource_monitor
  for key in CLERK_PUBLISHABLE_KEY CLERK_JWT_TEMPLATE CLERK_CLI_OAUTH_CLIENT_ID RELAY_URL; do
    value="$(sed -n "s|^T3CODE_${key}=||p" .env.example)"
    if [[ -z "$value" ]]; then
      echo "Missing T3CODE_${key} in .env.example" >&2
      exit 1
    fi
    export "T3CODE_${key}=$value"
  done

  echo "Building the server and web client"
  run_logged node scripts/update-release-package-versions.ts "$version"
  run_logged vp run --filter t3 build
  run_logged node scripts/apply-web-brand-assets.ts nightly apps/server/dist/client

  echo "Building the resource monitor and CLI archive"
  run_logged cargo build --locked --release --manifest-path native/resource-monitor/Cargo.toml
  resource_monitor="${T3_BUILD_TEMP_DIR:-$AGENT_TEMPDIRECTORY}/cli-resource-monitor"
  mkdir -p "$resource_monitor/linux-x64"
  cp native/resource-monitor/target/release/t3-resource-monitor "$resource_monitor/linux-x64/"
  run_logged node apps/server/scripts/cli.ts build-exe --verbose
  run_logged node scripts/build-cli-archive.ts \
    --platform linux --arch x64 --version "$version" \
    --resource-monitor-dir "$resource_monitor" --output-dir release-cli
}

publish_archive() {
  local archive=$1 version=$2 out
  out="$BUILD_ARTIFACTSTAGINGDIRECTORY/t3-linux-server"
  mkdir -p "$out"
  cp -- "$archive" "$out/"
  jq -n \
    --arg version "$version" --arg commit "$T3_SOURCE_COMMIT" --arg branch "${T3_SOURCE_REF#refs/heads/}" \
    --arg runUrl "$SYSTEM_COLLECTIONURI$SYSTEM_TEAMPROJECT/_build/results?buildId=$BUILD_BUILDID" \
    --arg builtAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg agent "$AGENT_NAME" \
    '{version: $version, commit: $commit, branch: $branch, runUrl: $runUrl, builtAt: $builtAt, agent: $agent}' \
    > "$out/build-info.json"
  (cd "$out" && sha256sum * > SHA256SUMS && run_logged cat SHA256SUMS build-info.json)
  echo '##vso[task.setvariable variable=validationResult;isOutput=true]passed'
}

main() {
  export VP_HOME="$HOME/.vite-plus"
  export PATH="$VP_HOME/bin:$HOME/.cargo/bin:$PATH"
  cd "$T3_SOURCE_DIR"
  local sha="$T3_SOURCE_COMMIT" date version
  test "$(git rev-parse HEAD)" = "$sha"

  case "${1:-}" in
    bootstrap) bootstrap; return ;;
    install) install_dependencies; return ;;
    changes) check_candidate_changes; return ;;
    translations) check_translations; return ;;
    package) package_archive "$2"; return ;;
    '') ;;
    *) return 2 ;;
  esac

  echo "Installing system packages"
  run_logged sudo apt-get update
  run_logged sudo apt-get install -y patchelf libatomic1
  bootstrap
  install_dependencies
  test "$(git rev-parse HEAD)" = "$sha"

  # The commit's date keeps a rerun from ranking an old commit above newer builds.
  date="$(TZ=UTC git show -s --format=%cd --date=format-local:%Y%m%d "$sha")"
  version="$(run_logged node azure-pipelines/resolve-nightly-release.cjs --date "$date" --run-number "$T3_RUN_NUMBER" --sha "$sha" | sed -n 's/^version=//p')"
  if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+-nightly\.[0-9]{8}\.[0-9]+$ ]]; then
    echo "Could not resolve the nightly version" >&2
    return 1
  fi
  echo "##vso[build.updatebuildnumber]$version"
  package_archive "$version"
  local archive="release-cli/t3-$version-linux-x64.tar.gz"
  echo "Smoke-testing the CLI archive"
  run_logged node scripts/smoke-cli-archive.ts --archive "$archive" --expect-version "$version"
  publish_archive "$archive" "$version"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
