package corehttp_test

import (
	"embed"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// the texts of the expectations that several cases share.
const (
	keyBoolFlag       = `"key":"bool-flag"`
	keyMessage        = `"message"`
	msgUnauthorized   = `"message":"Unauthorized"`
	msgMissingKey     = `missing value in request header`
	msgNoFlagSet      = `error while getting flagset: flagset not found for API key`
	msgOFREPNoFlagSet = `the API key does not give access to a flag set`
)

// The names of the routes of the benchmarks and of their rows.
const (
	routeBulk   = "ofrep-bulk"
	routeEval   = "eval"
	routeChange = "flag-change"
)

const (
	pathOFREPBulk = "/ofrep/v1/evaluate/flags"
	pathOFREPOne  = "/ofrep/v1/evaluate/flags/"
	pathEval      = "/v1/feature/%s/eval"
	pathAllFlags  = "/v1/allflags"
	pathConfig    = "/v1/flag/configuration"
	pathChange    = "/v1/flag/change"
	pathManifest  = "/openfeature/v0/manifest"
	pathCollector = "/v1/data/collector"
	pathRefresh   = "/admin/v1/retriever/refresh"
	xAPIKey       = "X-Api-Key"
	contentType   = "Content-Type"
	authorization = "Authorization"
)

type equivCase struct {
	headers http.Header
	name    string
	method  string
	path    string
	body    string
}

func keyHeader(key string) http.Header {
	return http.Header{xAPIKey: {key}, contentType: {applicationJSON}}
}

func withJSON(h http.Header) http.Header {
	h.Set(contentType, "application/json")

	return h
}

func bearer(key string) http.Header {
	return http.Header{authorization: {"Bearer " + key}, contentType: {applicationJSON}}
}

func post(name, target, body string) equivCase {
	return equivCase{name: name, method: http.MethodPost, path: target, body: body, headers: keyHeader(tenantKey)}
}

func ofrep(name, flag, body string) equivCase {
	return post(name, pathOFREPOne+flag, body)
}

func evalCases() []equivCase {
	vip := `{"context":{"targetingKey":"user-1","tier":"vip"}}`
	plain := `{"context":{"targetingKey":"user-1"}}`
	legacy := func(name, flag, body string) equivCase {
		return post(name, strings.Replace(pathEval, "%s", flag, 1), body)
	}

	cases := []equivCase{
		ofrep("ofrep-bool-vip.txt", "bool-flag", vip),
		ofrep("ofrep-bool-default.txt", "bool-flag", plain),
		ofrep("ofrep-string.txt", "string-flag", plain),
		ofrep("ofrep-number-rule.txt", "number-flag", `{"context":{"targetingKey":"u","size":11}}`),
		ofrep("ofrep-number-default.txt", "number-flag", `{"context":{"targetingKey":"u","size":1}}`),
		ofrep("ofrep-json-object.txt", "json-flag", plain),
		ofrep("ofrep-disabled-flag.txt", "disabled-flag", plain),
		ofrep("ofrep-unknown-flag.txt", "no-such-flag", plain),
		ofrep("ofrep-rule-without-targeting-key.txt", "bool-flag", `{"context":{"tier":"vip"}}`),
		ofrep("ofrep-bucket-without-targeting-key.txt", "bucket-flag", `{"context":{"tier":"vip"}}`),
		ofrep("ofrep-no-context.txt", "bool-flag", `{}`),
		ofrep("ofrep-invalid-json.txt", "bool-flag", `{`),
		ofrep("ofrep-bucket-user-1.txt", "bucket-flag", `{"context":{"targetingKey":"user-1"}}`),
		ofrep("ofrep-bucket-user-2.txt", "bucket-flag", `{"context":{"targetingKey":"user-2"}}`),
		ofrep("ofrep-bucket-user-3.txt", "bucket-flag", `{"context":{"targetingKey":"user-3"}}`),
		ofrep("ofrep-scheduled-over.txt", "scheduled-over-flag", plain),
		ofrep("ofrep-scheduled-future.txt", "scheduled-future-flag", plain),
		ofrep("ofrep-reserved-context-keys.txt", "bool-flag",
			`{"context":{"targetingKey":"u","tier":"vip","semaphore":{"exporterMetadata":{"k":"v"}}}}`),
		post("ofrep-bulk.txt", pathOFREPBulk, vip),
		post("ofrep-bulk-no-targeting-key.txt", pathOFREPBulk, `{"context":{"tier":"vip"}}`),
		post("ofrep-bulk-flag-list.txt", pathOFREPBulk,
			`{"context":{"targetingKey":"u","semaphore":{"flagList":["bool-flag","no-such-flag","string-flag"]}}}`),
		post("ofrep-bulk-legacy-flag-list.txt", pathOFREPBulk,
			`{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["bool-flag"]}}}`),
		legacy("legacy-bool-vip.txt", "bool-flag",
			`{"evaluationContext":{"key":"u","custom":{"tier":"vip"}},"defaultValue":false}`),
		legacy("legacy-bool-default.txt", "bool-flag", `{"evaluationContext":{"key":"u"},"defaultValue":false}`),
		legacy("legacy-default-of-another-type.txt", "bool-flag",
			`{"evaluationContext":{"key":"u"},"defaultValue":"text"}`),
		legacy("legacy-number.txt", "number-flag",
			`{"evaluationContext":{"key":"u","custom":{"size":50}},"defaultValue":0}`),
		legacy("legacy-json.txt", "json-flag", `{"evaluationContext":{"key":"u"},"defaultValue":{}}`),
		legacy("legacy-disabled.txt", "disabled-flag", `{"evaluationContext":{"key":"u"},"defaultValue":7}`),
		legacy(
			"legacy-unknown-flag.txt",
			"no-such-flag",
			`{"evaluationContext":{"key":"u"},"defaultValue":"fallback"}`,
		),
		legacy("legacy-rule-without-key.txt", "bool-flag",
			`{"evaluationContext":{"custom":{"tier":"vip"}},"defaultValue":false}`),
		legacy("legacy-bucket-without-key.txt", "bucket-flag",
			`{"evaluationContext":{"custom":{"tier":"vip"}},"defaultValue":"x"}`),
		legacy("legacy-invalid-body.txt", "bool-flag", `{`),
		legacy(
			"legacy-scheduled-over.txt",
			"scheduled-over-flag",
			`{"evaluationContext":{"key":"u"},"defaultValue":""}`,
		),
		post("allflags.txt", pathAllFlags, `{"evaluationContext":{"key":"u","custom":{"tier":"vip"}}}`),
		post("allflags-key-missing.txt", pathAllFlags, `{"evaluationContext":{"custom":{"tier":"vip"}}}`),
		post("allflags-flag-list.txt", pathAllFlags,
			`{"evaluationContext":{"key":"u","semaphore":{"flagList":["string-flag","bool-flag"]}}}`),
		post("flag-configuration.txt", pathConfig, `{}`),
		post("flag-configuration-subset.txt", pathConfig, `{"flags":["bool-flag","no-such-flag"]}`),
		post("flag-configuration-invalid.txt", pathConfig, `{`),
		{name: "flag-change.txt", method: http.MethodGet, path: pathChange, headers: keyHeader(tenantKey)},
		{name: "manifest.txt", method: http.MethodGet, path: pathManifest, headers: keyHeader(tenantKey)},
		post("collector-empty.txt", pathCollector, `{"events":[]}`),
		post("collector-events.txt", pathCollector,
			`{"events":[{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,`+
				`"key":"bool-flag","variation":"enabled","value":true,"default":false,"version":"1","source":"SERVER"}]}`),
	}

	return cases
}

func authCases() []equivCase {
	body := `{"context":{"targetingKey":"u"}}`
	endpoint := pathOFREPOne + "bool-flag"
	request := func(name string, headers http.Header) equivCase {
		return equivCase{name: name, method: http.MethodPost, path: endpoint, body: body, headers: headers}
	}

	return []equivCase{
		request("auth-X-API-Key.txt", keyHeader(tenantKey)),
		request("auth-bearer.txt", bearer(tenantKey)),
		request("auth-bearer-lower-case.txt", withJSON(http.Header{authorization: {"bearer " + tenantKey}})),
		request("auth-bearer-with-spaces.txt", withJSON(http.Header{authorization: {"Bearer   " + tenantKey + "  "}})),
		request("auth-raw-authorization.txt", withJSON(http.Header{authorization: {tenantKey}})),
		request("auth-X-API-Key-wins-over-authorization.txt",
			withJSON(http.Header{xAPIKey: {tenantKey}, authorization: {"Bearer unknown-key"}})),
		request("auth-bad-X-API-Key-wins-over-authorization.txt",
			withJSON(http.Header{xAPIKey: {"unknown-key"}, authorization: {"Bearer " + tenantKey}})),
		request("auth-no-key.txt", withJSON(http.Header{})),
		request("auth-empty-key.txt", keyHeader("")),
		request("auth-unknown-key.txt", keyHeader("unknown-key")),
		request("auth-unknown-bearer.txt", bearer("unknown-key")),
		request("auth-admin-key.txt", keyHeader(adminKey)),
		{name: "auth-unknown-key-on-bulk.txt", method: http.MethodPost, path: pathOFREPBulk, body: body,
			headers: keyHeader("unknown-key")},
		{name: "auth-unknown-key-on-legacy-eval.txt", method: http.MethodPost, path: "/v1/feature/bool-flag/eval",
			body: `{"evaluationContext":{"key":"u"},"defaultValue":false}`, headers: keyHeader("unknown-key")},
		{name: "auth-unknown-key-on-allflags.txt", method: http.MethodPost, path: pathAllFlags,
			body: `{"evaluationContext":{"key":"u"}}`, headers: keyHeader("unknown-key")},
		{
			name:    "auth-unknown-key-on-flag-change.txt",
			method:  http.MethodGet,
			path:    pathChange,
			headers: keyHeader("x"),
		},
		{
			name:    "auth-admin-key-on-flag-change.txt",
			method:  http.MethodGet,
			path:    pathChange,
			headers: keyHeader(adminKey),
		},
		{name: "auth-no-key-on-manifest.txt", method: http.MethodGet, path: pathManifest, headers: http.Header{}},
		{name: "refresh-user-key.txt", method: http.MethodPost, path: pathRefresh, headers: keyHeader(tenantKey)},
		{name: "refresh-unknown-key.txt", method: http.MethodPost, path: pathRefresh, headers: keyHeader("x")},
	}
}

// allCases are the requests of the fixture tests.
func allCases() []equivCase { return append(evalCases(), authCases()...) }

// contractHeaders are the response headers that are part of the contract.
func contractHeaders() []string {
	return []string{contentType, "Etag", "Last-Modified", "Cache-Control", "Www-Authenticate", "Allow", "Vary"}
}

//go:embed testdata/fixtures
var fixturesFS embed.FS

// render is the fixture form of an answer: the status, the contract headers and the body.
func render(status int, header http.Header, body []byte) string {
	var out strings.Builder

	fmt.Fprintf(&out, "status: %d\n", status)

	for _, name := range contractHeaders() {
		for _, value := range header.Values(name) {
			fmt.Fprintf(&out, "%s: %s\n", name, value)
		}
	}

	out.WriteString("\n")
	out.Write(body)

	return out.String()
}

// TestServer_Fixtures serves the flags from a v2 core and asks it every question of the table. The status, the contract
// headers and the body of each answer are pinned in testdata/fixtures/answers: they are the answers that the relay gave
// before the first version of the configuration went away, so a change of the wire contract shows in the review.
// UPDATE_FIXTURES=1 rewrites the files.
func TestServer_Fixtures(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	for _, tt := range allCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, header, body := do(t, tt.method, rig.serverFor(tt.path)+tt.path, tt.body, tt.headers)

			expected, found := expectations()[tt.name]
			require.True(t, found, "a case needs its expectation")
			assert.Equal(t, expected.status, status, "status")
			assert.Contains(t, string(body), expected.body, "body")

			got := render(status, header, body)

			fixture.Assert(t, fixturesFS, path.Join("answers", tt.name), got)
		})
	}
}

// expectation is what a case must answer, by the server: a row that is named for a property (disabled, scheduled,
// bucket, ...) must show it, so a missing fixture or a changed default fails the row instead of passing as an error.
type expectation struct {
	// body is a text that the body contains.
	body   string
	status int
}

func expectations() map[string]expectation {
	const (
		notFound = http.StatusNotFound
		ok       = http.StatusOK
		bad      = http.StatusBadRequest
		denied   = http.StatusUnauthorized
		forbid   = http.StatusForbidden
	)

	return map[string]expectation{
		"ofrep-bool-vip.txt":                     {`"value":true,"reason":"TARGETING_MATCH","variant":"enabled"`, ok},
		"ofrep-bool-default.txt":                 {`"value":false,"reason":"STATIC","variant":"disabled"`, ok},
		"ofrep-string.txt":                       {`"value":"alpha","reason":"STATIC"`, ok},
		"ofrep-number-rule.txt":                  {`"value":42,"reason":"TARGETING_MATCH","variant":"high"`, ok},
		"ofrep-number-default.txt":               {`"value":1,"reason":"STATIC","variant":"low"`, ok},
		"ofrep-json-object.txt":                  {`"value":{"items":[1,2],"name":"on","nested":{"deep":true}}`, ok},
		"ofrep-disabled-flag.txt":                {`"key":"disabled-flag","reason":"DISABLED"`, ok},
		"ofrep-unknown-flag.txt":                 {`"errorCode":"FLAG_NOT_FOUND"`, notFound},
		"ofrep-rule-without-targeting-key.txt":   {`"reason":"TARGETING_MATCH"`, ok},
		"ofrep-bucket-without-targeting-key.txt": {`TARGETING_KEY_MISSING`, bad},
		"ofrep-no-context.txt":                   {`"errorCode":"INVALID_CONTEXT"`, bad},
		"ofrep-invalid-json.txt":                 {`"errorCode":"INVALID_CONTEXT"`, bad},
		"ofrep-bucket-user-1.txt":                {`"value":"a","reason":"SPLIT","variant":"a"`, ok},
		"ofrep-bucket-user-2.txt":                {`"value":"b","reason":"SPLIT","variant":"b"`, ok},
		"ofrep-bucket-user-3.txt":                {`"value":"b","reason":"SPLIT","variant":"b"`, ok},
		"ofrep-scheduled-over.txt":               {`"value":"new"`, ok},
		"ofrep-scheduled-future.txt":             {`"value":"old"`, ok},
		"ofrep-reserved-context-keys.txt":        {`"value":true,"reason":"TARGETING_MATCH"`, ok},
		"ofrep-bulk.txt":                         {`"key":"scheduled-over-flag","value":"new"`, ok},
		"ofrep-bulk-no-targeting-key.txt":        {`"errorCode":"TARGETING_KEY_MISSING"`, ok},
		"ofrep-bulk-flag-list.txt":               {`{"flags":[{"key":"bool-flag","value":false`, ok},
		"ofrep-bulk-legacy-flag-list.txt":        {`{"flags":[{"key":"bool-flag","value":false,"reason":"STATIC"`, ok},
		"legacy-bool-vip.txt": {`"variationType":"enabled","failed":false,"version":"","reason":"TARGETING_MATCH"`,
			ok},
		"legacy-bool-default.txt": {`"variationType":"disabled","failed":false,"version":"","reason":"DEFAULT"`,
			ok},
		"legacy-default-of-another-type.txt": {`"reason":"DEFAULT","errorCode":"","value":false`, ok},
		"legacy-number.txt":                  {`"variationType":"high"`, ok},
		"legacy-json.txt":                    {`"value":{"items":[1,2],"name":"on","nested":{"deep":true}}`, ok},
		"legacy-disabled.txt":                {`"reason":"DISABLED","errorCode":"","value":7`, ok},
		"legacy-unknown-flag.txt": {
			`"failed":true,"version":"","reason":"ERROR","errorCode":"FLAG_NOT_FOUND","value":"fallback"`,
			ok,
		},
		"legacy-rule-without-key.txt":    {`"reason":"TARGETING_MATCH"`, ok},
		"legacy-bucket-without-key.txt":  {`TARGETING_KEY_MISSING`, ok},
		"legacy-invalid-body.txt":        {`Bad Request`, bad},
		"legacy-scheduled-over.txt":      {`"variationType":"new"`, ok},
		"allflags.txt":                   {`"scheduled-over-flag":{"value":"new"`, ok},
		"allflags-key-missing.txt":       {`"errorCode":"TARGETING_KEY_MISSING"`, ok},
		"allflags-flag-list.txt":         {`"string-flag":{"value":"alpha"`, ok},
		"flag-configuration.txt":         {`"scheduledRollout"`, ok},
		"flag-configuration-subset.txt":  {`{"flags":{"bool-flag":{"variations"`, ok},
		"flag-configuration-invalid.txt": {`"errorCode":"INVALID_REQUEST"`, bad},
		"flag-change.txt":                {`"bool-flag":`, ok},
		"manifest.txt": {
			`"key":"bool-flag","type":"boolean","defaultValue":false`,
			ok,
		},
		"collector-empty.txt":                            {`"ingestedContentCount":0`, ok},
		"collector-events.txt":                           {`"ingestedContentCount":1`, ok},
		"auth-X-API-Key.txt":                             {keyBoolFlag, ok},
		"auth-bearer.txt":                                {keyBoolFlag, ok},
		"auth-bearer-lower-case.txt":                     {keyBoolFlag, ok},
		"auth-bearer-with-spaces.txt":                    {`invalid key`, denied},
		"auth-raw-authorization.txt":                     {`invalid value in request header`, denied},
		"auth-X-API-Key-wins-over-authorization.txt":     {keyBoolFlag, ok},
		"auth-bad-X-API-Key-wins-over-authorization.txt": {keyMessage, denied},
		"auth-no-key.txt":                                {msgMissingKey, denied},
		"auth-empty-key.txt":                             {msgMissingKey, denied},
		"auth-unknown-key.txt":                           {msgUnauthorized, denied},
		"auth-unknown-bearer.txt":                        {`invalid key`, denied},
		"auth-admin-key.txt":                             {msgOFREPNoFlagSet, forbid},
		"auth-unknown-key-on-bulk.txt":                   {keyMessage, denied},
		"auth-unknown-key-on-legacy-eval.txt":            {keyMessage, denied},
		"auth-unknown-key-on-allflags.txt":               {keyMessage, denied},
		"auth-unknown-key-on-flag-change.txt":            {msgUnauthorized, denied},
		"auth-admin-key-on-flag-change.txt":              {msgNoFlagSet, bad},
		"auth-no-key-on-manifest.txt":                    {msgMissingKey, denied},
		"refresh-user-key.txt":                           {msgUnauthorized, denied},
		"refresh-unknown-key.txt":                        {msgUnauthorized, denied},
	}
}

// TestServer_FixturesExpectations keeps the table of expectations and the table of cases the same list.
func TestServer_FixturesExpectations(t *testing.T) {
	t.Parallel()

	wants := expectations()
	names := make([]string, 0, len(wants))

	for _, tt := range allCases() {
		names = append(names, tt.name)
	}

	wantNames := make([]string, 0, len(wants))
	for name := range wants {
		wantNames = append(wantNames, name)
	}

	assert.ElementsMatch(t, names, wantNames)
	assert.Len(t, slices.Compact(slices.Sorted(slices.Values(names))), len(names), "case names are unique")
}
