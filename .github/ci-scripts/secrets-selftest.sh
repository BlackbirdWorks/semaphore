#!/usr/bin/env bash
# Self-test of the secret scan (.gitleaks.toml): proves that every shape of planted secret is found and that the
# placeholder spellings are not, so the rules cannot rot unnoticed.
#
# Usage: secrets-selftest.sh <gitleaks binary> [config]   (config defaults to .gitleaks.toml)
#
# The samples are generated at run time in a temporary directory and assembled from pieces, so that this file and
# the rest of the tree match no rule. The scan runs over the generated directories only, with the repository config and
# --max-decode-depth 0 exactly as the real gate does. Exit status 0 only when each of the eleven shapes gives at least
# one finding in its own file and the directory of placeholder forms gives none.
set -euo pipefail

bin=${1:?usage: secrets-selftest.sh <gitleaks binary> [config]}
cfg=${2:-.gitleaks.toml}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

q='"'
b='`'
pw="hunter""two"   # the made-up credential value, in pieces
host="db.example.""com"

pos="$work/pos"
neg="$work/neg"
mkdir -p "$pos" "$neg"

put() { # put <dir> <file> <line...>: writes the lines, one per argument
	local dir=$1 file=$2
	shift 2
	mkdir -p "$dir/$(dirname "$file")"
	printf '%s\n' "$@" >"$dir/$file"
}

# 1 fake API token assigned in a Go test
put "$pos" 01-token-test.go/x_test.go "package x" "const api""Token = ${q}${pw}${q}"
# 2 password in a URL in a documentation page
put "$pos" 02-url-docs.md/page.md "Connect with postgres://admin:${pw}@${host}/app"
# 3 password in a YAML fixture
put "$pos" 03-yaml.yaml/fixture.yaml "db:" "  pass""word: ${pw}"
# 4 PEM private key block
put "$pos" 04-pem.txt/key.txt "-----BEGIN ""PRIVATE KEY-----" "x" "-----END ""PRIVATE KEY-----"
# 5 AWS key id
put "$pos" 05-aws-key-id.txt/id.txt "id: AK""IAABCDEFGHIJKLMNOP"
# (a) password in a URL whose @host part follows a closing quote
put "$pos" 06-url-then-quote.go/a.go "package x" "var u = ${q}postgres://app:${pw}@${q} + host"
# (b) secret word followed by more letters in a constant name
put "$pos" 07-name-suffix.go/b.go "package x" "const dynamoSecret""Key = ${q}${pw}${q}"
# (c) libpq DSN password inside a Go string
put "$pos" 08-dsn.go/c.go "package x" "var d = ${q}host=db user=app pass""word=${pw} dbname=app${q}"
# (d) requirepass argument
put "$pos" 09-requirepass.go/d.go "package x" "var a = []string{${q}--require""pass${q}, ${q}${pw}${q}}"
# (e) Valkey/Redis ACL password
put "$pos" 10-acl.go/e.go "package x" "var l = ${q}user app on >${pw} ~* +@all${q}"
# (f) unquoted password key inside a Go raw string
put "$pos" 11-raw-yaml.go/f.go "package x" "var y = ${b}" "db:" "  pass""word: ${pw}" "${b}"

# Placeholder, empty, call, environment and field-access forms: none of these may be found.
put "$neg" n01.md "postgres://user:<pass""word>@${host}/app" "redis://:\${REDIS_PASS""WORD}@${host}:6379"
put "$neg" n02.yaml "pass""word: <pass""word>" "token: \${API_TO""KEN}" "api""Key: <your-api-key>" "secret: change-me"
put "$neg" n03.go "package x" \
	"const dynamoSecret""Key = testsecret.Decode(${q}${q})" \
	"const apiTo""kenOne = ${q}${q}" \
	"var u = ${q}postgres://app:${q} + cfg.Pass""word + ${q}@${q} + host" \
	"var a = []string{${q}--require""pass${q}, testsecret.Decode(x)}" \
	"var b = []string{${q}--require""pass${q}, cfg.Pass""word}" \
	"var c = []string{${q}--require""pass${q}, os.Getenv(${q}X${q})}" \
	"var d = ${q}host=db pass""word=\${PW} dbname=app${q}" \
	"var e = ${q}user app on >change-me ~* +@all${q}" \
	"var f = ${q}user app on >${q} + testsecret.Decode(x) + ${q} ~*${q}" \
	"var g = ${q}Authorization: Bearer <to""ken>${q}" \
	"var h = Config{Pass""word: cfg.Pass""word, Token: tok}" \
	"var i = connection.NewSec""ret(testsecret.Decode(x))"
put "$neg" n04.sh "export PG""PASSWORD=\$PG_PASS" "redis-server --require""pass \${REDIS_PASS""WORD}" "curl -H 'Authorization: Bearer <to""ken>' ${host}"

report="$work/report.json"
"$bin" dir "$pos" --config "$cfg" --max-decode-depth 0 --no-banner --no-color --redact -l error -r "$report" -f json >/dev/null 2>&1 || true
negreport="$work/neg.json"
"$bin" dir "$neg" --config "$cfg" --max-decode-depth 0 --no-banner --no-color --redact -l error -r "$negreport" -f json >/dev/null 2>&1 || true

fail=0
for d in "$pos"/*/; do
	shape=$(basename "$d")
	n=$(jq --arg s "/$shape/" '[.[] | select(.File | contains($s))] | length' "$report")
	if [ "$n" -ge 1 ]; then
		echo "ok   $shape: $n finding(s)"
	else
		echo "FAIL $shape: no finding, the rules miss this shape" >&2
		fail=1
	fi
done

m=$(jq 'length' "$negreport")
if [ "$m" -eq 0 ]; then
	echo "ok   placeholder forms: 0 findings"
else
	echo "FAIL placeholder forms: $m finding(s), the rules flag placeholders:" >&2
	jq -r '.[] | "  " + .File + ":" + (.StartLine|tostring) + " " + .RuleID' "$negreport" >&2
	fail=1
fi

exit "$fail"
