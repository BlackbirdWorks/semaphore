package corehttp_test

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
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
	return http.Header{xAPIKey(): {key}, contentType: {applicationJSON}}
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
		request(
			"auth-X-API-Key-wins-over-authorization.txt",
			withJSON(
				http.Header{xAPIKey(): {tenantKey}, authorization: {"Bearer " + testsecret.Decode("dW5rbm93bi1rZXk=")}},
			),
		),
		request("auth-bad-X-API-Key-wins-over-authorization.txt",
			withJSON(http.Header{xAPIKey(): {"unknown-key"}, authorization: {"Bearer " + tenantKey}})),
		request("auth-no-key.txt", withJSON(http.Header{})),
		request("auth-empty-key.txt", keyHeader("")),
		request("auth-unknown-key.txt", keyHeader("unknown-key")),
		request("auth-unknown-bearer.txt", bearer("unknown-key")),
		request("auth-admin-key.txt", keyHeader(adminKey)),
		{
			name: "auth-unknown-key-on-bulk.txt", method: http.MethodPost, path: pathOFREPBulk, body: body,
			headers: keyHeader("unknown-key"),
		},
		{
			name: "auth-unknown-key-on-legacy-eval.txt", method: http.MethodPost, path: "/v1/feature/bool-flag/eval",
			body: `{"evaluationContext":{"key":"u"},"defaultValue":false}`, headers: keyHeader("unknown-key"),
		},
		{
			name: "auth-unknown-key-on-allflags.txt", method: http.MethodPost, path: pathAllFlags,
			body: allFlagsBody, headers: keyHeader("unknown-key"),
		},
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

	_, _ = out.WriteString("\n")
	_, _ = out.Write(body)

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
		"legacy-bool-vip.txt": {
			`"variationType":"enabled","failed":false,"version":"","reason":"TARGETING_MATCH"`,
			ok,
		},
		"legacy-bool-default.txt": {
			`"variationType":"disabled","failed":false,"version":"","reason":"DEFAULT"`,
			ok,
		},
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

// the bodies and the texts that several rows share.
const (
	bulkVIP         = `{"context":{"targetingKey":"u","tier":"vip"}}`
	bulkScheduled   = `"key":"scheduled-over-flag","value":"new"`
	bulkKeyMissing  = `"errorCode":"TARGETING_KEY_MISSING"`
	bulkBoolEnabled = `{"flags":[{"key":"bool-flag","value":true`
	bulkInvalidCtx  = `"errorCode":"INVALID_CONTEXT"`
)

// the revalidation markers of a bulkCase: the tag that the same request was answered with, strong or weak.
const (
	noRevalidation = ""
	strongTag      = "{etag}"
	weakTag        = "W/{etag}"
)

// bulkCase is one request of the bulk evaluation fixture table.
type bulkCase struct {
	// name is the row name, and the name of the fixture file.
	name string
	// body is the request body.
	body string
	// ifNoneMatch is the If-None-Match header of the request, or a revalidation marker: the request is then sent once
	// without it, and the answer that is pinned is the one to the second request, with the tag of the first.
	ifNoneMatch string
	// wantBody is a text that the body contains, so a missing fixture fails the row instead of passing as an error.
	wantBody string
	// wantStatus is the status of the pinned answer.
	wantStatus int
}

func bulkCases() []bulkCase {
	const (
		ok          = http.StatusOK
		notModified = http.StatusNotModified
	)

	list := func(keys string) string {
		return `{"context":{"targetingKey":"u","tier":"vip","semaphore":{"flagList":` + keys + `}}}`
	}

	return []bulkCase{
		{
			name: "bulk-all-flags.txt", body: bulkVIP,
			wantStatus: ok, wantBody: bulkScheduled,
		},
		{
			name: "bulk-all-flags-other-user.txt", body: `{"context":{"targetingKey":"v"}}`,
			wantStatus: ok, wantBody: `"key":"bool-flag","value":false`,
		},
		{
			name: "bulk-all-flags-no-targeting-key.txt", body: `{"context":{"tier":"vip"}}`,
			wantStatus: ok, wantBody: bulkKeyMissing,
		},
		{
			name: "bulk-empty-context.txt", body: `{"context":{}}`,
			wantStatus: ok, wantBody: `"key":"string-flag","value":"alpha"`,
		},
		{
			name: "bulk-list-of-static-flags.txt", body: list(`["bool-flag","string-flag"]`),
			wantStatus: ok, wantBody: bulkBoolEnabled,
		},
		{
			name: "bulk-list-in-another-order.txt", body: list(`["string-flag","bool-flag"]`),
			wantStatus: ok, wantBody: bulkBoolEnabled,
		},
		{
			name: "bulk-list-with-a-duplicate.txt", body: list(`["string-flag","bool-flag","string-flag"]`),
			wantStatus: ok, wantBody: bulkBoolEnabled,
		},
		{
			name: "bulk-list-with-an-unknown-flag.txt", body: list(`["bool-flag","no-such-flag"]`),
			wantStatus: ok, wantBody: bulkBoolEnabled,
		},
		{
			name: "bulk-list-of-unknown-flags.txt", body: list(`["no-such-flag"]`),
			wantStatus: ok, wantBody: `{"flags":[]}`,
		},
		{
			name: "bulk-list-with-a-scheduled-flag.txt", body: list(`["bool-flag","scheduled-over-flag"]`),
			wantStatus: ok, wantBody: bulkScheduled,
		},
		{
			name: "bulk-list-of-a-bucket-flag.txt", body: list(`["bucket-flag"]`),
			wantStatus: ok, wantBody: `"reason":"SPLIT"`,
		},
		{
			name: "bulk-list-of-a-disabled-flag.txt", body: list(`["disabled-flag"]`),
			wantStatus: ok, wantBody: `"reason":"DISABLED","variant":"SdkDefault"`,
		},
		{
			name: "bulk-empty-list.txt", body: list(`[]`),
			wantStatus: ok, wantBody: bulkScheduled,
		},
		{
			name:       "bulk-legacy-list.txt",
			body:       `{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["json-flag"]}}}`,
			wantStatus: ok,
			wantBody:   `"nested":{"deep":true}`,
		},
		{
			name: "bulk-number-integral.txt", body: `{"context":{"targetingKey":"u","size":11}}`,
			wantStatus: ok, wantBody: `"key":"number-flag","value":42`,
		},
		{
			name: "bulk-number-written-as-float.txt", body: `{"context":{"targetingKey":"u","size":11.0}}`,
			wantStatus: ok, wantBody: `"key":"number-flag","value":42`,
		},
		{
			name: "bulk-number-as-string.txt", body: `{"context":{"targetingKey":"u","size":"11"}}`,
			wantStatus: ok, wantBody: `"key":"number-flag","value":1`,
		},
		{
			name:       "bulk-nested-context.txt",
			body:       `{"context":{"targetingKey":"u","org":{"b":[1,{"y":2,"x":1}],"a":true}}}`,
			wantStatus: ok,
			wantBody:   `"key":"string-flag","value":"alpha"`,
		},
		{
			name:       "bulk-reserved-keys.txt",
			body:       `{"context":{"targetingKey":"u","semaphore":{"exporterMetadata":{"k":"v"}}}}`,
			wantStatus: ok,
			wantBody:   `"key":"bool-flag","value":false`,
		},
		{
			name: "bulk-no-context.txt", body: `{}`,
			wantStatus: http.StatusBadRequest, wantBody: bulkInvalidCtx,
		},
		{
			name: "bulk-invalid-json.txt", body: `{`,
			wantStatus: http.StatusBadRequest, wantBody: bulkInvalidCtx,
		},
		{
			name: "bulk-revalidate-all-flags.txt", body: bulkVIP,
			ifNoneMatch: strongTag, wantStatus: notModified,
		},
		{
			name: "bulk-revalidate-weak-all-flags.txt", body: bulkVIP,
			ifNoneMatch: weakTag, wantStatus: notModified,
		},
		{
			name: "bulk-revalidate-list-of-static-flags.txt", body: list(`["bool-flag","string-flag"]`),
			ifNoneMatch: strongTag, wantStatus: notModified,
		},
		{
			name: "bulk-revalidate-weak-list-of-static-flags.txt", body: list(`["bool-flag","string-flag"]`),
			ifNoneMatch: weakTag, wantStatus: notModified,
		},
		{
			name: "bulk-revalidate-list-with-a-scheduled-flag.txt", body: list(`["bool-flag","scheduled-over-flag"]`),
			ifNoneMatch: strongTag, wantStatus: notModified,
		},
		{
			name: "bulk-revalidate-no-targeting-key.txt", body: `{"context":{"tier":"vip"}}`,
			ifNoneMatch: strongTag, wantStatus: notModified,
		},
		{
			name: "bulk-if-none-match-star.txt", body: list(`["bool-flag"]`),
			ifNoneMatch: "*", wantStatus: notModified,
		},
		{
			name: "bulk-if-none-match-another-tag.txt", body: list(`["bool-flag"]`),
			ifNoneMatch: `"another"`, wantStatus: ok, wantBody: bulkBoolEnabled,
		},
		{
			name: "bulk-if-none-match-list.txt", body: list(`["bool-flag"]`),
			ifNoneMatch: `"another", "and-another"`, wantStatus: ok,
			wantBody: bulkBoolEnabled,
		},
	}
}

// TestServer_BulkEvaluateFixtures pins the status, the contract headers and the body of the bulk OFREP evaluation for
// a table of requests: the bodies are the answers of the relay before the evaluation hot path of the bulk endpoint
// changed, and stay byte for byte. UPDATE_FIXTURES=1 rewrites the files.
func TestServer_BulkEvaluateFixtures(t *testing.T) {
	t.Parallel()

	url := newV2(t).url

	for _, tt := range bulkCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			headers := keyHeader(tenantKey)
			if tt.ifNoneMatch != noRevalidation {
				headers.Set("If-None-Match", tt.ifNoneMatch)
			}

			if tt.ifNoneMatch == strongTag || tt.ifNoneMatch == weakTag {
				first, firstHeader, _ := do(t, http.MethodPost, url+pathOFREPBulk, tt.body, keyHeader(tenantKey))
				require.Equal(t, http.StatusOK, first)
				require.NotEmpty(t, firstHeader.Get("ETag"), "the first answer carries a tag")

				tag := firstHeader.Get("ETag")
				if tt.ifNoneMatch == weakTag {
					tag = "W/" + tag
				}

				headers.Set("If-None-Match", tag)
			}

			status, header, body := do(t, http.MethodPost, url+pathOFREPBulk, tt.body, headers)
			assert.Equal(t, tt.wantStatus, status, "status")
			assert.Contains(t, string(body), tt.wantBody, "body")

			got := render(status, header, body)

			fixture.Assert(t, fixturesFS, path.Join("answers", tt.name), got)
		})
	}
}

const (
	// digestFrom is the size of a body from which a fixture keeps its length and SHA-256 instead of the bytes.
	digestFrom = 4096
	// staleTag is a tag of the form of the flag change endpoint that no answer has.
	staleTag = `"1-0000000000000000000000000000000000000000"`
	// staleConfigTag is a tag of the form of the configuration endpoint that no answer has.
	staleConfigTag = `"cfg-0000000000000000"`
	// oddKeysYAML is flags whose keys the JSON encoding escapes or writes as they are.
	oddKeysYAML = "\"odd<&>flag\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
		"\"caf\u00e9-\\u2028-flag\":\n  variations: {on: \"a<b&c\"}\n  defaultRule: {variation: on}\n" +
		"\"\U0001F600-emoji\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
		"\"\uff5e-high-bmp\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
		"plain:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n  trackEvents: true\n"
	enrichmentExtra = "evaluation:\n  environment: prod\n" +
		"  contextEnrichment: {env: from-file, region: eu, \"a<b\": \"x&y\", nested: {n: [1, 2]}}\n"
	enrichmentOnlyEnv = "evaluation:\n  environment: prod\n"
	noSuchFlag        = "no-such-flag"
	boolFlag          = "bool-flag"
	heldWeak          = "weak"
	heldTagList       = "list"
)

// readCase is a relay with flags, and the headers of the client that reads them.
type readCase struct {
	build   func(tb testing.TB) *v2
	headers http.Header
	name    string
	// first, second and unknown are the names of flags of the flag set (and one it does not hold) for the lists.
	first, second, unknown string
}

func readCases() []readCase {
	many := func(count int) func(tb testing.TB) *v2 {
		return func(tb testing.TB) *v2 {
			tb.Helper()

			return newV2With(tb, &v2Options{flags: loadtest.ManyFlagsYAML(count)})
		}
	}

	manyNames := func(name string, count int) readCase {
		return readCase{
			name: name, build: many(count), headers: keyHeader(tenantKey),
			first: "flag-0", second: fmt.Sprintf("flag-%d", min(count-1, 1)), unknown: "flag-absent",
		}
	}

	return []readCase{
		{
			name: "default-flags.txt", build: newV2, headers: keyHeader(tenantKey),
			first: boolFlag, second: changeTenantFlag, unknown: noSuchFlag,
		},
		manyNames("flags-1.txt", 1),
		manyNames("flags-100.txt", 100),
		manyNames("flags-1000.txt", 1000),
		{
			name: "other-flag-set.txt", headers: keyHeader(otherKey),
			first: "added-flag", second: boolFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				rig := newV2(tb)
				rig.flags[otherSetName] = []byte(addedFlagYAML + flagsYAML)
				rig.sets = append(rig.sets, flagspec.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
				rig.publish(tb)
				rig.poll(tb)

				return rig
			},
		},
		{
			name: "public-flag-set.txt", headers: withJSON(http.Header{}),
			first: "open-a", second: "open-b", unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				rig := newV2(tb)
				rig.flags[changeOpenObject] = []byte(changeOpenYAML)
				rig.sets = append(
					rig.sets,
					flagspec.FlagSet{Name: changeOpenSet, Sources: []string{changeOpenObject}},
				)
				rig.publish(tb)
				rig.poll(tb)

				return rig
			},
		},
		{
			name: "odd-keys.txt", headers: keyHeader(tenantKey),
			first: "odd<&>flag", second: "plain", unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				return newV2With(tb, &v2Options{flags: oddKeysYAML})
			},
		},
		{
			name: "enrichment.txt", headers: keyHeader(tenantKey),
			first: boolFlag, second: changeTenantFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				return newV2With(tb, &v2Options{extra: enrichmentExtra})
			},
		},
		{
			name: "environment-only.txt", headers: keyHeader(tenantKey),
			first: boolFlag, second: changeTenantFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				return newV2With(tb, &v2Options{extra: enrichmentOnlyEnv})
			},
		},
		{
			name: "segments.txt", headers: keyHeader(tenantKey),
			first: "beta-flag", second: boolFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				rig := newV2With(tb, &v2Options{connections: deadConnection(tb)})
				rig.flags[segFlagsObject] = []byte(segFlagsYAML)
				rig.segments = map[string][]byte{segObjectName: []byte(segDocOne)}
				rig.sets = []flagspec.FlagSet{
					{
						Name:           setName,
						Sources:        []string{flagsObject, segFlagsObject},
						SegmentSources: []string{segObjectName},
						APIKeys:        []string{tenantKey},
					},
				}
				rig.publish(tb)
				rig.poll(tb)

				return rig
			},
		},
	}
}

// renderRead is the fixture form of an answer of the read endpoints: the status, the contract headers, the length the
// body has, and the body (for a large one its SHA-256).
func renderRead(status int, header http.Header, body []byte) string {
	var out strings.Builder

	fmt.Fprintf(&out, "status: %d\n", status)

	for _, name := range append(contractHeaders(), "Content-Length", "Content-Encoding") {
		for _, value := range header.Values(name) {
			fmt.Fprintf(&out, "%s: %s\n", name, value)
		}
	}

	fmt.Fprintf(&out, "body-bytes: %d\n\n", len(body))

	if len(body) >= digestFrom {
		sum := sha256.Sum256(body)

		fmt.Fprintf(&out, "sha256: %s\n", hex.EncodeToString(sum[:]))

		return out.String()
	}

	_, _ = out.Write(body)

	return out.String()
}

// readRequest is one request of a scenario: the endpoint, the body, and which tag the request holds.
type readRequest struct {
	name   string
	method string
	path   string
	body   string
	// holds is "" for no If-None-Match, "current" for the tag that the same request got, or the value itself.
	holds string
	// wantStatus is the status of the answer: 304 for a tag that is the current one (or *), a full answer for any
	// other value of If-None-Match, a refusal for a body that is not JSON.
	wantStatus int
}

func readRequests(scenario *readCase) []readRequest {
	list := fmt.Sprintf(`{"flags":[%q]}`, scenario.first)
	messy := fmt.Sprintf(`{"flags":[%q,%q,%q,%q]}`, scenario.unknown, scenario.second, scenario.first, scenario.first)
	json := func(name, body, holds string, wantStatus int) readRequest {
		return readRequest{
			name: name, method: http.MethodPost, path: pathConfig, body: body, holds: holds, wantStatus: wantStatus,
		}
	}
	change := func(name, holds string, wantStatus int) readRequest {
		return readRequest{name: name, method: http.MethodGet, path: pathChange, holds: holds, wantStatus: wantStatus}
	}

	const (
		full     = http.StatusOK
		notFresh = http.StatusNotModified
		refused  = http.StatusBadRequest
	)

	return []readRequest{
		change("change", "", full),
		change("change-current", "current", notFresh),
		change("change-weak-current", heldWeak, notFresh),
		change("change-stale", staleTag, full),
		change("change-malformed", "not a tag", full),
		change("change-star", "*", notFresh),
		change("change-list-of-tags", heldTagList, notFresh),
		json("configuration", `{}`, "", full),
		json("configuration-current", `{}`, "current", notFresh),
		json("configuration-weak-current", `{}`, heldWeak, notFresh),
		json("configuration-stale", `{}`, staleConfigTag, full),
		json("configuration-malformed", `{}`, "not a tag", full),
		json("configuration-star", `{}`, "*", notFresh),
		json("configuration-list", list, "", full),
		json("configuration-list-current", list, "current", notFresh),
		json("configuration-list-stale", list, staleConfigTag, full),
		json("configuration-messy-list", messy, "", full),
		json("configuration-messy-list-current", messy, "current", notFresh),
		json("configuration-empty-list", `{"flags":[]}`, "", full),
		json("configuration-unknown-only", fmt.Sprintf(`{"flags":[%q]}`, scenario.unknown), "", full),
		json("configuration-null-list", `{"flags":null}`, "", full),
		json("configuration-no-body-fields", `{"other":1}`, "", full),
		json("configuration-invalid", `{`, "", refused),
	}
}

// The flag change and flag configuration answers are the same bytes, with the same headers, as the ones the relay gave
// before they were served from stored encodings: the fixtures under testdata/fixtures/reads were captured from the
// relay that built them for each request. A scenario is one relay; the requests of a scenario run in order, and a
// request that holds a tag holds the tag that the same request got without one.
func TestE2E_ReadAnswersAreByteIdentical(t *testing.T) {
	t.Parallel()

	for _, scenario := range readCases() {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			rig := scenario.build(t)

			var doc strings.Builder

			tags := map[string]string{}

			for _, req := range readRequests(&scenario) {
				headers := scenario.headers.Clone()

				switch req.holds {
				case "":
				case "current", heldWeak, heldTagList:
					base := strings.TrimSuffix(strings.TrimSuffix(req.name, "-current"), "-weak")
					base = strings.TrimSuffix(base, "-list-of-tags")
					tag := tags[base]
					require.NotEmpty(t, tag, "the tag of %s", base)

					switch req.holds {
					case heldWeak:
						tag = "W/" + tag
					case heldTagList:
						tag = `"x", ` + tag + `, "y"`
					}

					headers.Set("If-None-Match", tag)
				default:
					headers.Set("If-None-Match", req.holds)
				}

				status, header, body := do(t, req.method, rig.url+req.path, req.body, headers)

				assert.Equal(t, req.wantStatus, status, req.name)

				if req.holds == "" {
					tags[req.name] = header.Get("ETag")
				}

				fmt.Fprintf(&doc, "=== %s\n%s\n", req.name, renderRead(status, header, body))
			}

			fixture.Assert(t, fixturesFS, path.Join("reads", scenario.name), doc.String())
		})
	}
}

// readAnswer is what a client got: the body of an answer and its tag.
type readAnswer struct {
	body string
	tag  string
}

// readLog is what a client got: its answers, and what failed.
type readLog struct {
	answers  []readAnswer
	failures []string
}

// readOnce is one request of a client: its answer, or what failed. A request that the end of ctx cut short is neither.
func readOnce(ctx context.Context, rig *v2, method, target, body string) (readAnswer, string, bool) {
	req, err := http.NewRequestWithContext(ctx, method, rig.url+target, strings.NewReader(body))
	if err != nil {
		return readAnswer{}, err.Error(), false
	}

	req.Header.Set(xAPIKey(), tenantKey)
	req.Header.Set(contentType, applicationJSON)

	resp, err := rig.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return readAnswer{}, "", false
		}

		return readAnswer{}, err.Error(), false
	}

	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	switch {
	case err != nil:
		if ctx.Err() != nil {
			return readAnswer{}, "", false
		}

		return readAnswer{}, err.Error(), false
	case resp.StatusCode != http.StatusOK:
		return readAnswer{}, resp.Status + " " + string(data), false
	default:
		return readAnswer{body: string(data), tag: resp.Header.Get("ETag")}, "", true
	}
}

// readUntil is one client of the read endpoints that runs until ctx ends and keeps every answer it got. It reports
// through what it returns, never through the test, so it is safe off the test goroutine. It sends on started once,
// after its first request has ended.
func readUntil(ctx context.Context, started chan<- struct{}, rig *v2, method, target, body string) readLog {
	var log readLog

	for first := true; ctx.Err() == nil; first = false {
		answer, failure, ok := readOnce(ctx, rig, method, target, body)

		switch {
		case ok:
			log.answers = append(log.answers, answer)
		case failure != "":
			log.failures = append(log.failures, failure)
		}

		if first {
			started <- struct{}{}
		}
	}

	return log
}

// assertAnswersOfOneGeneration checks that no reader failed and that every answer is one of the two generations, and
// returns the number of answers.
func assertAnswersOfOneGeneration(t *testing.T, logs []readLog, answerA, answerB readAnswer) int {
	t.Helper()

	total := 0

	for i := range logs {
		assert.Empty(t, logs[i].failures, "reader %d failed", i)

		for _, answer := range logs[i].answers {
			total++

			if answer != answerA && answer != answerB {
				assert.Failf(
					t, "an answer that is the body and the tag of neither generation", "tag %s: %s",
					answer.tag, answer.body,
				)
			}
		}
	}

	return total
}

// The answers that are served from stored bytes are the answers of one generation, never a mix of two: clients read
// the flag change and the configuration without stopping while the relay swaps between two generations again and
// again. The generations differ in every flag (the name of its default rule), in a variation and in the flags they
// hold, so an answer that took a piece of one and a piece of the other equals neither whole answer; each answer is
// the body and the tag of one generation. The enrichment is part of the bootstrap file, which a reload of the flags
// does not change, so it is the same in both and is covered by the byte-identity fixtures.
func TestE2E_ReadAnswersAreOfOneGenerationDuringSwaps(t *testing.T) {
	t.Parallel()

	const (
		readers = 4
		swaps   = 8
	)

	tests := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "flag change", method: http.MethodGet, path: pathChange},
		{name: "configuration of every flag", method: http.MethodPost, path: pathConfig, body: configAll},
		{name: "configuration of a list", method: http.MethodPost, path: pathConfig, body: configList},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			generationA := flagsYAML
			generationB := strings.Replace(
				strings.ReplaceAll(flagsYAML, "name: default", "name: other-default"), "a: alpha", stringFlagEdited, 1,
			) + addedFlagYAML

			read := func() readAnswer {
				status, header, body := do(t, tt.method, rig.url+tt.path, tt.body, keyHeader(tenantKey))
				require.Equal(t, http.StatusOK, status)

				return readAnswer{body: string(body), tag: header.Get("ETag")}
			}

			answerA := read()

			rig.flags[flagsObject] = []byte(generationB)
			rig.publish(t)
			rig.poll(t)

			answerB := read()
			require.NotEqual(t, answerA.body, answerB.body, "the two generations answer differently")
			require.NotEqual(t, answerA.tag, answerB.tag, "the two generations have different tags")

			// the readers stop on every way out of the test, the failing require of publish or poll included
			ctx, stop := context.WithCancel(t.Context())
			logs := make([]readLog, readers)
			started := make(chan struct{}, readers)

			var group sync.WaitGroup

			t.Cleanup(func() {
				stop()
				group.Wait()
			})

			for i := range readers {
				group.Go(func() {
					logs[i] = readUntil(ctx, started, rig, tt.method, tt.path, tt.body)
				})
			}

			// the swaps begin when every reader has had an answer of the first generation
			for range readers {
				<-started
			}

			for i := range swaps {
				next := generationA
				if i%2 == 1 {
					next = generationB
				}

				rig.flags[flagsObject] = []byte(next)
				rig.publish(t)
				rig.poll(t)
			}

			stop()
			group.Wait()

			total := assertAnswersOfOneGeneration(t, logs, answerA, answerB)

			assert.Positive(t, total, "the readers got answers during the swaps")
		})
	}
}

func xAPIKey() string {
	return testsecret.Decode("WC1BcGktS2V5")
}
