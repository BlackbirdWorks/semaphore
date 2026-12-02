#!/bin/bash
# Regenerates the ANTLR parser from JsonQuery.g4 with ANTLR in Docker (no Java needed on the machine).
# To bump ANTLR: change ANTLR_VERSION, then ANTLR_SHA256 (sha256sum of the new
# antlr-<version>-complete.jar; check it against the .sha1 that Maven Central publishes for the jar),
# and optionally ANTLR_IMAGE (docker buildx imagetools inspect eclipse-temurin:21-jre, use the index digest).
set -euo pipefail

ANTLR_VERSION='4.13.2'
ANTLR_SHA256='eae2dfa119a64327444672aff63e9ec35a20180dc5b8090b7a6ab85125df4d76'
ANTLR_IMAGE='eclipse-temurin:21-jre@sha256:efbdac94c75eb3fb454923e1e312e3b4756a737bc2fc195b5d4d49f288c498b3'

cd "$(dirname "$0")"
parser_dir="$PWD"
jar_dir="$(cd ../.. && pwd)/out/antlr"
jar="$jar_dir/antlr4-${ANTLR_VERSION}-complete.jar"

mkdir -p "$jar_dir"
if [ ! -f "$jar" ]; then
    curl -sSfL -o "$jar" "https://repo1.maven.org/maven2/org/antlr/antlr4/${ANTLR_VERSION}/antlr4-${ANTLR_VERSION}-complete.jar"
fi
# Never run an unverified jar: the check is here, so it holds however the script is started.
if ! echo "${ANTLR_SHA256}  ${jar}" | sha256sum -c - >/dev/null 2>&1; then
    echo "Error: ${jar} does not match the expected SHA-256 ${ANTLR_SHA256}; delete it and check ANTLR_SHA256 in gen.sh" >&2
    exit 1
fi

DOCKER="${DOCKERCMD:-docker}"
"$DOCKER" run --rm -u "$(id -u):$(id -g)" -v "$parser_dir:/work" -v "$jar_dir:/antlr:ro" -w /work "$ANTLR_IMAGE" \
    java -jar "/antlr/antlr4-${ANTLR_VERSION}-complete.jar" -Dlanguage=Go -visitor -no-listener JsonQuery.g4 -o ./

# ANTLR's Go target emits an unreachable `goto errorExit` after each
# `return localctx` so the errorExit label is always referenced. go vet
# flags that as unreachable code. Every generated function already jumps
# to errorExit on real error paths, so the dummy jump is safe to drop.
#
# sed -i.bak is portable across GNU and BSD/macOS; plain sed -i is GNU-only.
DUMMY_GOTO='goto errorExit // Trick to prevent compiler error if the label is not used'
sed -i.bak "\#${DUMMY_GOTO}#d" jsonquery_parser.go
rm -f jsonquery_parser.go.bak
if grep -F -- "$DUMMY_GOTO" jsonquery_parser.go >/dev/null; then
    echo "Error: ANTLR dummy unreachable goto still present in jsonquery_parser.go; update the strip pattern in gen.sh" >&2
    exit 1
fi

# ANTLR does not format its output. gofmt it, so that a regeneration with an unchanged grammar changes nothing.
GOFMT="$(go env GOROOT)/bin/gofmt"
"$GOFMT" -w jsonquery_lexer.go jsonquery_parser.go jsonquery_visitor.go
