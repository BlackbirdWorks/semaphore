#!/bin/bash

# exit when any command fails
set -e

# wait_relay_proxy is a function waiting for the relay proxy to be started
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
# the two relay proxies serve the same store: the first one enriches the evaluation context, the second one
# is the target of the API key tests.
task build-relayproxy
./out/bin/semaphore --config $(pwd)/openfeature/provider_tests/bootstrap.yaml &
RELAY_PROXY_PID=$!
./out/bin/semaphore --config $(pwd)/openfeature/provider_tests/bootstrap-authenticated.yaml &
RELAY_PROXY_PID_AUTHENTICATED=$!

# Waiting for the relay proxies to be ready
wait_relay_proxy 1031
wait_relay_proxy 1032

# Launch java integration tests
echo "------------------------------------------------------------------------------------------------"
echo "----------- JAVA PROVIDER TESTS ----------------------------------------------------------------"
echo "------------------------------------------------------------------------------------------------"
mvn -f $(pwd)/openfeature/provider_tests/java-integration-tests/pom.xml test

# Launch js integration tests
echo "------------------------------------------------------------------------------------------------"
echo "--------- JAVASCRIPT PROVIDER TESTS ------------------------------------------------------------"
echo "------------------------------------------------------------------------------------------------"
./.github/ci-scripts/retry.sh 3 npm install --prefix $(pwd)/openfeature/provider_tests/js-integration-tests/
npm run test --prefix $(pwd)/openfeature/provider_tests/js-integration-tests/

# Launch GO integration test
echo "------------------------------------------------------------------------------------------------"
echo "------------- GO PROVIDER TESTS ----------------------------------------------------------------"
echo "------------------------------------------------------------------------------------------------"
CURRENT_FOLDER=$(pwd)
cd openfeature/provider_tests/go-integration-tests
"${CURRENT_FOLDER}/.github/ci-scripts/retry.sh" 3 env GOWORK=off go mod download
GOWORK=off go test . -tags=integration -skip '^TestOFREP'
cd "${CURRENT_FOLDER}"

# Launch .NET integration test
echo "------------------------------------------------------------------------------------------------"
echo "------------- .NET PROVIDER TESTS --------------------------------------------------------------"
echo "------------------------------------------------------------------------------------------------"
dotnet test openfeature/provider_tests/dotnet-integration-tests

# The official OFREP providers, driven by the shared scenarios of ofrep-scenarios. Each suite starts the relays it needs
# itself (the binary built above, one per suite or sequence, on free ports), so they do not use the two relays above.
echo "------------------------------------------------------------------------------------------------"
echo "------------- OFREP PROVIDERS: GO --------------------------------------------------------------"
echo "------------------------------------------------------------------------------------------------"
(cd openfeature/provider_tests/go-integration-tests && GOWORK=off go test -count=1 -run '^TestOFREP' .)

for suite in ofrep-js-server ofrep-js-web; do
  echo "------------------------------------------------------------------------------------------------"
  echo "------------- OFREP PROVIDERS: ${suite} -------------------------------------------------------"
  echo "------------------------------------------------------------------------------------------------"
  ./.github/ci-scripts/retry.sh 3 npm ci --no-audit --no-fund --prefix "$(pwd)/openfeature/provider_tests/${suite}"
  npm test --prefix "$(pwd)/openfeature/provider_tests/${suite}"
done

# Stop the relay proxy PID
kill ${RELAY_PROXY_PID}
kill ${RELAY_PROXY_PID_AUTHENTICATED}
