#!/bin/bash

# exit when any command fails
set -euo pipefail

ROOT=$(pwd)
TESTS="${ROOT}/openfeature/provider_tests"
# the attempts of every download: Maven, NuGet, PyPI, npm and the Go module proxy fail on a dropped connection
ATTEMPTS=3

retry_cmd() {
  if command -v toolkit >/dev/null 2>&1; then
    toolkit retry --attempts "${ATTEMPTS}" --pause "${RETRY_PAUSE:-5s}" --backoff linear -- "$@"
  else
    go run github.com/blackbirdworks/toolkit/cmd/toolkit@v0.1.1 retry --attempts "${ATTEMPTS}" --pause "${RETRY_PAUSE:-5s}" --backoff linear -- "$@"
  fi
}

# CI runs every language: a toolchain that is missing there is a failure. Locally a language whose toolchain is missing
# is skipped with a message.
require() {
  local label=$1
  shift
  local tool
  for tool in "$@"; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
      if [[ "${CI:-}" == "true" ]]; then
        echo "ERROR: ${label}: ${tool} is not installed, and CI runs every provider suite" >&2
        exit 1
      fi
      echo "SKIPPED: ${label}: ${tool} is not installed (CI runs this suite)"
      return 1
    fi
  done
}

banner() {
  echo "------------------------------------------------------------------------------------------------"
  echo "------------- $1"
  echo "------------------------------------------------------------------------------------------------"
}

# section runs a suite and prints the seconds it took
section() {
  local label=$1
  shift
  banner "${label}"
  local started=${SECONDS}
  "$@"
  echo "== ${label}: $((SECONDS - started)) s"
}

# wait_relay_proxy is a function waiting for the relay proxy to be started: the probes are on its ops port
wait_relay_proxy () {
  PORT="$1"
  NB_ITERATION=10
  while [[ "$(curl -s -o /dev/null -w ''%{http_code}'' "localhost:${PORT}/readyz")" != "200" ]]; do
    sleep 1
    NB_ITERATION=$((NB_ITERATION - 1))
    if [ ${NB_ITERATION} == "0" ]; then echo "ERROR: relay-proxy ${PORT} is not ready" && exit 123; fi
  done
}

# build and launch relay proxies
# the first two relay proxies serve the same store: the first one enriches the evaluation context, the second one
# is the target of the API key tests. The third one (extras) has the exporters the tests read and a store they change.
task build-relayproxy
WORK=$(mktemp -d)
RELAY_PIDS=()
cleanup() {
  local pid
  for pid in "${RELAY_PIDS[@]}"; do
    kill "${pid}" 2>/dev/null || true
  done
  rm -rf "${WORK}"
}
trap cleanup EXIT

./out/bin/semaphore --config "${TESTS}/bootstrap.yaml" &
RELAY_PIDS+=($!)
./out/bin/semaphore --config "${TESTS}/bootstrap-authenticated.yaml" &
RELAY_PIDS+=($!)

# the extras relay: one flag set per provider suite, each with its own flags, published by extras/publish.sh
export PROVIDER_EXTRAS_DIR="${WORK}/extras"
export PROVIDER_EXTRAS_URL="http://127.0.0.1:1033"
export PROVIDER_EXTRAS_OPS_URL="http://127.0.0.1:2033"
mkdir -p "${PROVIDER_EXTRAS_DIR}"
for suite in go js js-web java dotnet; do
  "${TESTS}/extras/publish.sh" "${PROVIDER_EXTRAS_DIR}/store" "${suite}" "${TESTS}/extras/flags-v1.yaml"
done
sed "s#@DIR@#${PROVIDER_EXTRAS_DIR}#g" "${TESTS}/bootstrap-extras.yaml" >"${WORK}/bootstrap-extras.yaml"
./out/bin/semaphore --config "${WORK}/bootstrap-extras.yaml" &
RELAY_PIDS+=($!)

# Waiting for the relay proxies to be ready
wait_relay_proxy 2031
wait_relay_proxy 2032
wait_relay_proxy 2033

# The suites below that start their own relay (the OFREP provider suites) use the binary built above, one relay per
# suite or sequence, on free ports.

java_suites() {
  # the retry settings of .mvn/maven.config are those of the native transport of Maven 3.9
  local version
  version=$("${ROOT}/.github/ci-scripts/maven-version.sh")
  if [[ -z "${version}" || "$(printf '%s\n3.9\n' "${version}" | sort -V | head -n1)" != "3.9" ]]; then
    echo "ERROR: Maven 3.9 or later is required, found '${version}'" >&2
    return 1
  fi
  # the downloads first, with retries: the dependencies and the plugins (a test run that selects no test), and the test
  # provider of surefire (version of the plugin in the pom.xml files); then the tests offline, which download nothing.
  # The settings put Google's mirror of Maven Central in front of Central, which answers 429 to the shared runner
  # addresses for minutes at a time; the retries (not the first attempt) pass -U, which drops a failed lookup that an
  # earlier attempt cached (*.lastUpdated), and the longer pause outlasts a throttling window.
  local settings="${TESTS}/maven-settings.xml"
  # shellcheck disable=SC2317 # called through bash -c by toolkit retry
  mvn_retry() {
    local update=()
    if ((${RETRY_ATTEMPT:-1} > 1)); then
      update=(-U)
    fi
    mvn -s "${settings}" ${update[@]+"${update[@]}"} "$@"
  }
  export -f mvn_retry
  export settings
  local dir surefire_version
  for dir in java-integration-tests ofrep-java-tests; do
    surefire_version=$(awk '
      /<artifactId>maven-surefire-plugin<\/artifactId>/ { found = 1; next }
      found && /<version>/ { gsub(/.*<version>|<\/version>.*/, ""); gsub(/^[[:space:]]+|[[:space:]]+$/, ""); print; exit }
      found && /<\/plugin>/ { exit }
    ' "${TESTS}/${dir}/pom.xml")
    if [[ -z "${surefire_version}" ]]; then
      echo "ERROR: could not read maven-surefire-plugin version from ${TESTS}/${dir}/pom.xml" >&2
      return 1
    fi
    (cd "${TESTS}/${dir}" && RETRY_PAUSE=30s retry_cmd bash -c 'mvn_retry "$@"' _ test -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false)
    (cd "${TESTS}/${dir}" && RETRY_PAUSE=30s retry_cmd bash -c 'mvn_retry "$@"' _ -q dependency:get -Dartifact="org.apache.maven.surefire:surefire-junit-platform:${surefire_version}")
    (cd "${TESTS}/${dir}" && mvn -s "${settings}" -o test)
  done
}

dotnet_suites() {
  retry_cmd dotnet restore --locked-mode "${TESTS}/dotnet-integration-tests"
  dotnet test --no-restore "${TESTS}/dotnet-integration-tests"
  retry_cmd dotnet restore --locked-mode "${TESTS}/ofrep-dotnet-tests"
  dotnet test --no-restore "${TESTS}/ofrep-dotnet-tests"
}

js_suites() {
  local suite
  for suite in js-integration-tests js-web-integration-tests ofrep-js-server ofrep-js-web; do
    retry_cmd npm ci --no-audit --no-fund --prefix "${TESTS}/${suite}"
    npm test --prefix "${TESTS}/${suite}"
  done
}

go_suites() {
  (
    cd "${TESTS}/go-integration-tests"
    retry_cmd env GOWORK=off go mod download
    # the GO Feature Flag provider suites, then the official OFREP provider
    GOWORK=off go test -count=1 -tags=integration -skip '^TestOFREP' .
    GOWORK=off go test -count=1 -run '^TestOFREP' .
  )
}

python_suites() {
  local venv="${WORK}/python-venv"
  python3 -m venv "${venv}"
  retry_cmd "${venv}/bin/pip" install --require-hashes --no-deps -r "${TESTS}/ofrep-python/requirements.txt"
  (cd "${TESTS}/ofrep-python" && "${venv}/bin/python" -m pytest)
}

if require "Java" java mvn; then section "JAVA: GO Feature Flag provider and OFREP provider" java_suites; fi
if require "JavaScript" node npm; then section "JAVASCRIPT: GO Feature Flag provider and OFREP providers" js_suites; fi
if require "Go" go; then section "GO: GO Feature Flag provider and OFREP provider" go_suites; fi
if require ".NET" dotnet; then section ".NET: GO Feature Flag providers and OFREP provider" dotnet_suites; fi
if require "Python" python3; then section "PYTHON: OFREP provider" python_suites; fi
