#!/usr/bin/env bash
# Run the provider images of compose.yaml (https://github.com/BlackbirdWorks/ofrep-providers holds their tests and their
# contract) against one relay proxy of bootstrap-images.yaml. Run from the repository root, after `task build-relayproxy`
# (`task provider-images` does both). PROVIDER_IMAGE_REGISTRY names a mirror of ghcr.io. Linux only: the images reach the
# relay over the host network.
set -euo pipefail

TESTS="$(pwd)/openfeature/provider_tests"
REGISTRY=${PROVIDER_IMAGE_REGISTRY:-ghcr.io}
# the flag sets of the relay: the scenario flags and the flags of the GO Feature Flag provider suites
OFREP_SET=ofrep
GOFF_SET=goff

# CI runs every image: without Docker there it is a failure. Locally the images are skipped with a message.
if ! command -v docker >/dev/null 2>&1; then
  if [[ "${CI:-}" == "true" ]]; then
    echo "ERROR: docker is not installed, and CI runs every provider image" >&2
    exit 1
  fi
  echo "SKIPPED: provider images: docker is not installed (CI runs them)"
  exit 0
fi

WORK=$(mktemp -d)
RELAY_PID=
cleanup() {
  if [[ -n "${RELAY_PID}" ]]; then
    kill "${RELAY_PID}" 2>/dev/null || true
  fi
  # the files in the result directories belong to the user of the images
  rm -rf "${WORK}" 2>/dev/null || true
}
trap cleanup EXIT

"${TESTS}/extras/publish.sh" "${WORK}/store" "${OFREP_SET}" "${TESTS}/ofrep-scenarios/flags.yaml"
"${TESTS}/extras/publish.sh" "${WORK}/store" "${GOFF_SET}" "${TESTS}/flags.yaml"
sed "s#@DIR@#${WORK}#g" "${TESTS}/bootstrap-images.yaml" >"${WORK}/bootstrap.yaml"
./out/bin/semaphore --config "${WORK}/bootstrap.yaml" &
RELAY_PID=$!
if ! curl -fsS -o /dev/null --retry 50 --retry-delay 1 --retry-max-time 30 --retry-all-errors localhost:2031/readyz ||
  ! kill -0 "${RELAY_PID}" 2>/dev/null; then
  echo "ERROR: the relay proxy of bootstrap-images.yaml is not ready" >&2
  exit 1
fi

# the keys extras/publish.sh gives the two flag sets: "extras-" and the name of the set
export RELAY_API_KEY="extras-${OFREP_SET}"
export RELAY_FLAGS_API_KEY="extras-${GOFF_SET}"

images=$(docker compose -f "${TESTS}/compose.yaml" config --images | sort)
failed=()
for image in ${images}; do
  name=${image##*/}
  name=${name%%:*}
  echo "------------- provider image: ${name}"
  started=${SECONDS}
  # the images run as user 10001, which writes the results
  mkdir -m 0777 "${WORK}/${name}"
  chmod 0777 "${WORK}/${name}"
  docker run --rm --network host \
    -e RELAY_URL=http://127.0.0.1:1031 \
    -e RELAY_API_KEY -e RELAY_FLAGS_API_KEY \
    -v "${TESTS}/ofrep-scenarios:/scenarios:ro" \
    -v "${WORK}/${name}:/results" \
    "${REGISTRY}/${image#ghcr.io/}" || failed+=("${name}")
  echo "== ${name}: $((SECONDS - started)) s"
done

if ((${#failed[@]} > 0)); then
  echo "FAILED provider images: ${failed[*]}" >&2
  exit 1
fi
