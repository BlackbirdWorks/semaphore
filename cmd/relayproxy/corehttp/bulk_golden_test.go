package corehttp_test

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// the revalidation markers of a bulkCase: the tag that the same request was answered with, strong or weak.
const (
	noRevalidation = ""
	strongTag      = "{etag}"
	weakTag        = "W/{etag}"
)

// bulkCase is one request of the bulk evaluation golden table.
type bulkCase struct {
	// name is the row name, and the name of the golden file.
	name string
	// body is the request body.
	body string
	// ifNoneMatch is the If-None-Match header of the request, or a revalidation marker: the request is then sent once
	// without it, and the answer that is pinned is the one to the second request, with the tag of the first.
	ifNoneMatch string
	// wantStatus is the status of the pinned answer.
	wantStatus int
	// wantBody is a text that the body contains, so a missing fixture fails the row instead of passing as an error.
	wantBody string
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
		{name: "bulk all flags", body: `{"context":{"targetingKey":"u","tier":"vip"}}`,
			wantStatus: ok, wantBody: `"key":"scheduled-over-flag","value":"new"`},
		{name: "bulk all flags other user", body: `{"context":{"targetingKey":"v"}}`,
			wantStatus: ok, wantBody: `"key":"bool-flag","value":false`},
		{name: "bulk all flags no targeting key", body: `{"context":{"tier":"vip"}}`,
			wantStatus: ok, wantBody: `"errorCode":"TARGETING_KEY_MISSING"`},
		{name: "bulk empty context", body: `{"context":{}}`,
			wantStatus: ok, wantBody: `"key":"string-flag","value":"alpha"`},
		{name: "bulk list of static flags", body: list(`["bool-flag","string-flag"]`),
			wantStatus: ok, wantBody: `{"flags":[{"key":"bool-flag","value":true`},
		{name: "bulk list in another order", body: list(`["string-flag","bool-flag"]`),
			wantStatus: ok, wantBody: `{"flags":[{"key":"bool-flag","value":true`},
		{name: "bulk list with a duplicate", body: list(`["string-flag","bool-flag","string-flag"]`),
			wantStatus: ok, wantBody: `{"flags":[{"key":"bool-flag","value":true`},
		{name: "bulk list with an unknown flag", body: list(`["bool-flag","no-such-flag"]`),
			wantStatus: ok, wantBody: `{"flags":[{"key":"bool-flag","value":true`},
		{name: "bulk list of unknown flags", body: list(`["no-such-flag"]`),
			wantStatus: ok, wantBody: `{"flags":[]}`},
		{name: "bulk list with a scheduled flag", body: list(`["bool-flag","scheduled-over-flag"]`),
			wantStatus: ok, wantBody: `"key":"scheduled-over-flag","value":"new"`},
		{name: "bulk list of a bucket flag", body: list(`["bucket-flag"]`),
			wantStatus: ok, wantBody: `"reason":"SPLIT"`},
		{name: "bulk list of a disabled flag", body: list(`["disabled-flag"]`),
			wantStatus: ok, wantBody: `"reason":"DISABLED","variant":"SdkDefault"`},
		{name: "bulk empty list", body: list(`[]`),
			wantStatus: ok, wantBody: `"key":"scheduled-over-flag","value":"new"`},
		{name: "bulk legacy list", body: `{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["json-flag"]}}}`,
			wantStatus: ok, wantBody: `"nested":{"deep":true}`},
		{name: "bulk number integral", body: `{"context":{"targetingKey":"u","size":11}}`,
			wantStatus: ok, wantBody: `"key":"number-flag","value":42`},
		{name: "bulk number written as float", body: `{"context":{"targetingKey":"u","size":11.0}}`,
			wantStatus: ok, wantBody: `"key":"number-flag","value":42`},
		{name: "bulk number as string", body: `{"context":{"targetingKey":"u","size":"11"}}`,
			wantStatus: ok, wantBody: `"key":"number-flag","value":1`},
		{name: "bulk nested context", body: `{"context":{"targetingKey":"u","org":{"b":[1,{"y":2,"x":1}],"a":true}}}`,
			wantStatus: ok, wantBody: `"key":"string-flag","value":"alpha"`},
		{name: "bulk reserved keys", body: `{"context":{"targetingKey":"u","semaphore":{"exporterMetadata":{"k":"v"}}}}`,
			wantStatus: ok, wantBody: `"key":"bool-flag","value":false`},
		{name: "bulk no context", body: `{}`,
			wantStatus: http.StatusBadRequest, wantBody: `"errorCode":"INVALID_CONTEXT"`},
		{name: "bulk invalid json", body: `{`,
			wantStatus: http.StatusBadRequest, wantBody: `"errorCode":"INVALID_CONTEXT"`},
		{name: "bulk revalidate all flags", body: `{"context":{"targetingKey":"u","tier":"vip"}}`,
			ifNoneMatch: strongTag, wantStatus: notModified},
		{name: "bulk revalidate weak all flags", body: `{"context":{"targetingKey":"u","tier":"vip"}}`,
			ifNoneMatch: weakTag, wantStatus: notModified},
		{name: "bulk revalidate list of static flags", body: list(`["bool-flag","string-flag"]`),
			ifNoneMatch: strongTag, wantStatus: notModified},
		{name: "bulk revalidate weak list of static flags", body: list(`["bool-flag","string-flag"]`),
			ifNoneMatch: weakTag, wantStatus: notModified},
		{name: "bulk revalidate list with a scheduled flag", body: list(`["bool-flag","scheduled-over-flag"]`),
			ifNoneMatch: strongTag, wantStatus: notModified},
		{name: "bulk revalidate no targeting key", body: `{"context":{"tier":"vip"}}`,
			ifNoneMatch: strongTag, wantStatus: notModified},
		{name: "bulk if-none-match star", body: list(`["bool-flag"]`),
			ifNoneMatch: "*", wantStatus: notModified},
		{name: "bulk if-none-match another tag", body: list(`["bool-flag"]`),
			ifNoneMatch: `"another"`, wantStatus: ok, wantBody: `{"flags":[{"key":"bool-flag","value":true`},
		{name: "bulk if-none-match list", body: list(`["bool-flag"]`),
			ifNoneMatch: `"another", "and-another"`, wantStatus: ok,
			wantBody: `{"flags":[{"key":"bool-flag","value":true`},
	}
}

// TestGolden_BulkEvaluate pins the status, the contract headers and the body of the bulk OFREP evaluation for a table of
// requests: the bodies are the answers of the relay before the evaluation hot path of the bulk endpoint changed, and
// stay byte for byte. GOLDEN_UPDATE=1 rewrites the files.
func TestGolden_BulkEvaluate(t *testing.T) {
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
			path := filepath.Join("testdata", "golden", goldenName(tt.name))

			if os.Getenv(goldenUpdate) != "" {
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
				require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
			}

			want, err := os.ReadFile(path)
			require.NoError(t, err, "missing golden file, run with GOLDEN_UPDATE=1")
			assert.Equal(t, string(want), got)
		})
	}
}
