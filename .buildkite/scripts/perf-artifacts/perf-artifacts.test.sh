#!/bin/bash

# Regression tests for perf-artifacts/generate-steps.sh and build.sh. Runs the real scripts in a
# throwaway git repository against stub `curl`, `buildkite-agent`, `vault`, Gradle runner and ml-cpp
# resolver; no network access required.
# Also run by perf-artifacts.test.ts as part of the `.buildkite` Vitest task.
#
#   .buildkite/scripts/perf-artifacts/perf-artifacts.test.sh

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP="$(mktemp -d -t perf-artifacts-test.XXXXXX)"
trap 'rm -rf "$TMP"' EXIT

failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }

BASE="https://es-perf-es-build-eu-west-1.s3.eu-west-1.amazonaws.com/elasticsearch"

# Stub curl answers from files under $STUB_DIR/http/<url with / replaced by _>; missing files are 404s.
make_stubs() {
  mkdir -p "$CASE/bin" "$CASE/http"
  cat > "$CASE/bin/curl" <<'STUB'
#!/bin/bash
url="" upload=""
prev=""
for arg in "$@"; do
  [[ "$arg" == http* ]] && url="$arg"
  [[ "$prev" == "-T" ]] && upload="$arg"
  prev="$arg"
done
file="$STUB_DIR/http/$(echo "$url" | tr '/:?&=' '_____')"
if [[ -n "$upload" ]]; then
  echo "PUT $url" >> "$STUB_DIR/calls.log"
  [[ -n "${STUB_UPLOAD_FAILS:-}" ]] && exit 22
  cp "$upload" "$file"
  exit 0
fi
echo "curl $url" >> "$STUB_DIR/calls.log"
[[ -f "$file" ]] || exit 22
for arg in "$@"; do [[ "$arg" == "-sfI" ]] && exit 0; done
cat "$file"
STUB
  cat > "$CASE/bin/buildkite-agent" <<'STUB'
#!/bin/bash
echo "buildkite-agent $*" >> "$STUB_DIR/calls.log"
if [[ "$1 $2" == "pipeline upload" ]]; then cat > "$STUB_DIR/uploaded.yml"; fi
exit 0
STUB
  cat > "$CASE/bin/vault" <<'STUB'
#!/bin/bash
echo "vault $*" >> "$STUB_DIR/calls.log"
case "$*" in
  *pubkey*) echo cHVia2V5 ;;
  *) echo '{"data":{"access_key":"AK","secret_key":"SK","security_token":"TOK"}}' ;;
esac
STUB
  if ! command -v sha512sum > /dev/null; then
    printf '#!/bin/bash\nshasum -a 512 "$@"\n' > "$CASE/bin/sha512sum"
  fi
  chmod +x "$CASE/bin/"*
}

respond() {
  echo "$2" > "$STUB_DIR/http/$(echo "$1" | tr '/:?&=' '_____')"
}

# Creates an upstream repo with `main` and a working clone checked out at main's HEAD.
setup_case() {
  CASE="$TMP/$1"
  export STUB_DIR="$CASE"
  mkdir -p "$CASE"
  make_stubs
  git init -q --bare "$CASE/upstream.git"
  git clone -q "$CASE/upstream.git" "$CASE/work" 2> /dev/null
  cd "$CASE/work" || exit 1
  git config user.email t@example.com
  git config user.name test
  git checkout -q -b main
  mkdir -p build-tools-internal .ci/scripts .buildkite/scripts
  echo "elasticsearch     = 9.7.0" > build-tools-internal/version.properties
  # ml-cpp resolver stub: STUB_ML_CPP_<WORKFLOW> holds the build id; unset means not found.
  cat > .ci/scripts/resolve-dra-manifest.sh <<'STUB'
#!/bin/bash
var="STUB_ML_CPP_$(echo "$4" | tr a-z A-Z)"
[[ -n "${!var:-}" ]] || exit 22
echo "${!var}"
STUB
  # Gradle runner stub: records its arguments and produces the expected tarball.
  cat > .ci/scripts/run-gradle.sh <<'STUB'
#!/bin/bash
echo "gradle $*" >> "$STUB_DIR/calls.log"
[[ -n "${STUB_GRADLE_FAILS:-}" ]] && exit 1
project="$(echo "$*" | sed -E 's#.*:distribution:archives:([^:]+):assemble.*#\1#')"
version=9.7.0-SNAPSHOT
[[ "$*" == *-Dbuild.snapshot=false* ]] && version=9.7.0
arch=x86_64
[[ "$project" == linux-aarch64-tar ]] && arch=aarch64
mkdir -p "distribution/archives/$project/build/distributions" "$STUB_DIR/src"
echo es > "$STUB_DIR/src/README"
tar -czf "distribution/archives/$project/build/distributions/elasticsearch-$version-linux-$arch.tar.gz" -C "$STUB_DIR/src" README
STUB
  chmod +x .ci/scripts/resolve-dra-manifest.sh .ci/scripts/run-gradle.sh
  cp -R "$SCRIPT_DIR" .buildkite/scripts/perf-artifacts
  git add -A && git commit -q -m init && git push -q origin main 2> /dev/null
  SHA="$(git rev-parse HEAD)"
  respond "https://api.buildkite.com/v2/organizations/elastic/pipelines/elasticsearch-intake/builds?commit=${SHA}&state=passed&per_page=1" '[{"id":1}]'
}

run() {
  (
    cd "$CASE/work"
    PATH="$CASE/bin:$PATH" BUILDKITE_BRANCH="${BRANCH:-main}" BUILDKITE_API_TOKEN=x GH_TOKEN=x \
      bash .buildkite/scripts/perf-artifacts/generate-steps.sh
  ) > "$CASE/out.log" 2>&1
}

publish() {
  local type="$1" arch="$2" version="$3"
  local prefix="${BASE}/${SHA}/${type}/${arch}" tarball="elasticsearch-${version}-linux-${arch}.tar.gz"
  respond "${prefix}/${tarball}" x
  respond "${prefix}/${tarball}.sha512" x
  respond "${prefix}/build-info.json" "{\"filename\":\"${tarball}\"}"
}

# --- invalid build type is a request error
setup_case invalid-type
BUILD_TYPE=nightly run; status=$?
[[ $status -eq 2 ]] || fail "invalid-type: expected exit 2, got $status"

# --- unreachable commit is a request error
setup_case unreachable
git -C "$CASE/work" commit -q --allow-empty -m local-only
run; status=$?
[[ $status -eq 2 ]] || fail "unreachable: expected exit 2, got $status"
grep -q "not reachable" "$CASE/out.log" || fail "unreachable: missing message"

# --- complete sets are skipped without uploading steps
setup_case all-published
publish snapshot x86_64 9.7.0-SNAPSHOT
publish snapshot aarch64 9.7.0-SNAPSHOT
run; status=$?
[[ $status -eq 0 ]] || fail "all-published: expected exit 0, got $status"
[[ ! -f "$CASE/uploaded.yml" ]] || fail "all-published: steps were uploaded"

# --- incomplete set (marker names another tarball) is rebuilt; exact ml-cpp id from the ES DRA manifest
setup_case snapshot-partial
publish snapshot aarch64 9.7.0-SNAPSHOT
respond "${BASE}/${SHA}/snapshot/x86_64/build-info.json" '{"filename":"other.tar.gz"}'
respond "https://artifacts-snapshot.elastic.co/elasticsearch/latest/9.7.0-SNAPSHOT.json" '{"manifest_url":"https://artifacts-snapshot.elastic.co/es-manifest.json"}'
respond "https://artifacts-snapshot.elastic.co/es-manifest.json" "{\"projects\":{\"elasticsearch\":{\"commit_hash\":\"${SHA}\",\"dependencies\":[{\"prefix\":\"ml-cpp\",\"build_uri\":\"https://artifacts-snapshot.elastic.co/ml-cpp/9.7.0-exact/manifest-9.7.0-SNAPSHOT.json\"}]}}}"
STUB_ML_CPP_SNAPSHOT=9.7.0-latest run; status=$?
[[ $status -eq 0 ]] || fail "snapshot-partial: expected exit 0, got $status"
yml="$(cat "$CASE/uploaded.yml" 2> /dev/null)"
[[ "$(grep -c 'key: "perf-build-' <<< "$yml")" -eq 1 ]] || fail "snapshot-partial: expected exactly one build step"
grep -q 'PERF_ARCH: "x86_64"' <<< "$yml" || fail "snapshot-partial: x86_64 not scheduled"
grep -q 'ML_CPP_BUILD_ID: "9.7.0-exact"' <<< "$yml" || fail "snapshot-partial: exact ml-cpp id not used"
grep -q "concurrency_group: \"perf-artifacts/${SHA}/snapshot/x86_64\"" <<< "$yml" || fail "snapshot-partial: concurrency group"
grep -q "es-core-infra-alerts" <<< "$yml" || fail "snapshot-partial: intake-green commit should notify"

# --- snapshot without DRA ml-cpp falls back to prelert
setup_case snapshot-prelert
BUILD_TYPE=snapshot ARCHS=aarch64 run; status=$?
[[ $status -eq 0 ]] || fail "snapshot-prelert: expected exit 0, got $status"
grep -q 'ML_CPP_SOURCE: "prelert"' "$CASE/uploaded.yml" 2> /dev/null || fail "snapshot-prelert: prelert fallback not used"

# --- release uses the staging ml-cpp
setup_case release
BUILD_TYPE=release ARCHS=x86_64 STUB_ML_CPP_STAGING=9.7.0-staging STUB_ML_CPP_SNAPSHOT=9.7.0-snap run; status=$?
[[ $status -eq 0 ]] || fail "release: expected exit 0, got $status"
grep -q 'ML_CPP_BUILD_ID: "9.7.0-staging"' "$CASE/uploaded.yml" 2> /dev/null || fail "release: staging ml-cpp not used"
grep -q 'ML_CPP_WORKFLOW: "staging"' "$CASE/uploaded.yml" 2> /dev/null || fail "release: staging workflow not set"

# --- release without staging ml-cpp is an infra failure, never a snapshot fallback
setup_case release-no-staging
BUILD_TYPE=release STUB_ML_CPP_SNAPSHOT=9.7.0-snap run; status=$?
[[ $status -eq 10 ]] || fail "release-no-staging: expected exit 10, got $status"
[[ ! -f "$CASE/uploaded.yml" ]] || fail "release-no-staging: steps were uploaded"

run_build() {
  (
    cd "$CASE/work"
    PATH="$CASE/bin:$PATH" BUILDKITE_BRANCH=main PERF_ES_COMMIT="$SHA" PERF_ARTIFACTS_VAULT_AWS_PATH=aws/creds/test \
      bash .buildkite/scripts/perf-artifacts/build.sh
  ) > "$CASE/out.log" 2>&1
}

# --- build.sh: snapshot build with DRA ml-cpp uploads marker last and only reads the build cache
setup_case build-snapshot
PERF_ARCH=x86_64 BUILD_TYPE=snapshot ML_CPP_SOURCE=dra-latest ML_CPP_WORKFLOW=snapshot ML_CPP_BUILD_ID=9.7.0-abc run_build; status=$?
[[ $status -eq 0 ]] || fail "build-snapshot: expected exit 0, got $status"
gradle="$(grep '^gradle ' "$CASE/calls.log")"
grep -q -- '-Ddra.artifacts.dependency.ml-cpp=9.7.0-abc' <<< "$gradle" || fail "build-snapshot: ml-cpp id not passed"
grep -q -- '-Ddra.workflow=snapshot' <<< "$gradle" || fail "build-snapshot: dra workflow not passed"
grep -q -- ':distribution:archives:linux-tar:assemble' <<< "$gradle" || fail "build-snapshot: wrong task"
grep -q -- 'build.cache.push' <<< "$gradle" && fail "build-snapshot: must not push to the build cache"
grep -q -- '-Dbuild.snapshot=false' <<< "$gradle" && fail "build-snapshot: must not be a release build"
puts="$(grep '^PUT ' "$CASE/calls.log" | sed 's#.*/##')"
[[ "$puts" == "$(printf 'elasticsearch-9.7.0-SNAPSHOT-linux-x86_64.tar.gz\nelasticsearch-9.7.0-SNAPSHOT-linux-x86_64.tar.gz.sha512\nbuild-info.json')" ]] \
  || fail "build-snapshot: unexpected upload order: $puts"
grep -q "/${SHA}/snapshot/x86_64/" <<< "$(grep '^PUT ' "$CASE/calls.log")" || fail "build-snapshot: wrong object prefix"
info="$(cat "$CASE/http/$(echo "${BASE}/${SHA}/snapshot/x86_64/build-info.json" | tr '/:?&=' '_____')" 2> /dev/null)"
[[ "$(jq -r '.ml_cpp.build_id + " " + .commit' <<< "$info")" == "9.7.0-abc ${SHA}" ]] || fail "build-snapshot: build-info.json content: $info"
grep -q 'vault read -format=json aws/creds/test' "$CASE/calls.log" || fail "build-snapshot: credentials not read"
[[ "$(grep -n 'vault read -format=json' "$CASE/calls.log" | cut -d: -f1)" -gt "$(grep -n '^gradle ' "$CASE/calls.log" | cut -d: -f1)" ]] \
  || fail "build-snapshot: credentials must be read after Gradle"

# --- build.sh: release build with prelert ml-cpp
setup_case build-release
PERF_ARCH=aarch64 BUILD_TYPE=release ML_CPP_SOURCE=prelert ML_CPP_WORKFLOW=snapshot run_build; status=$?
[[ $status -eq 0 ]] || fail "build-release: expected exit 0, got $status"
gradle="$(grep '^gradle ' "$CASE/calls.log")"
grep -q -- '-Dbuild.snapshot=false' <<< "$gradle" || fail "build-release: not a release build"
grep -q -- '-Dlicense.key=' <<< "$gradle" || fail "build-release: license key not passed"
grep -q -- '-Ddra.artifacts' <<< "$gradle" && fail "build-release: prelert ml-cpp must not enable DRA resolution"
grep -q -- ':distribution:archives:linux-aarch64-tar:assemble' <<< "$gradle" || fail "build-release: wrong task"
grep -q "/${SHA}/release/aarch64/elasticsearch-9.7.0-linux-aarch64.tar.gz" "$CASE/calls.log" || fail "build-release: tarball not uploaded"

# --- build.sh: already published inside the concurrency group is a no-op
setup_case build-published
publish snapshot x86_64 9.7.0-SNAPSHOT
PERF_ARCH=x86_64 BUILD_TYPE=snapshot ML_CPP_SOURCE=prelert ML_CPP_WORKFLOW=snapshot run_build; status=$?
[[ $status -eq 0 ]] || fail "build-published: expected exit 0, got $status"
grep -q '^gradle ' "$CASE/calls.log" && fail "build-published: should not build"

# --- build.sh: Gradle failure is a code failure, upload failure is an infra failure
setup_case build-gradle-fails
STUB_GRADLE_FAILS=1 PERF_ARCH=x86_64 BUILD_TYPE=snapshot ML_CPP_SOURCE=prelert ML_CPP_WORKFLOW=snapshot run_build; status=$?
[[ $status -eq 1 ]] || fail "build-gradle-fails: expected exit 1, got $status"
grep -q '^PUT ' "$CASE/calls.log" && fail "build-gradle-fails: nothing should be uploaded"

setup_case build-upload-fails
STUB_UPLOAD_FAILS=1 PERF_ARCH=x86_64 BUILD_TYPE=snapshot ML_CPP_SOURCE=prelert ML_CPP_WORKFLOW=snapshot run_build; status=$?
[[ $status -eq 10 ]] || fail "build-upload-fails: expected exit 10, got $status"
grep -q 'build-info.json' <<< "$(grep '^PUT ' "$CASE/calls.log")" && fail "build-upload-fails: marker must not be uploaded"

if [[ $failures -gt 0 ]]; then
  echo "$failures perf-artifacts test(s) failed" >&2
  exit 1
fi
echo "All perf-artifacts tests passed"
