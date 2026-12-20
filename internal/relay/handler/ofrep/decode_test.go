package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

func TestEvaluate_DecodeRequestEdgeCases(t *testing.T) {
	t.Parallel()

	const targetFlag = "array-flag"

	cfg := relaymock.FileConfig(configFlagsLocation)
	ctrl := ofrep.NewOFREPEvaluate(relaymock.NewDefault(t, &cfg), &metric.Metrics{}, ofrep.EventStream{})
	mux := http.NewServeMux()
	mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

	tests := []struct {
		name        string
		body        string
		contentType string
		wantContain string
		wantStatus  int
	}{
		{
			name:        "flat context with targetingKey and scalars",
			body:        `{"context":{"targetingKey":"user-1","tier":"vip","n":5,"rate":1.5,"ok":true,"off":false,"opt":null}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusOK,
			wantContain: `"key":"` + targetFlag + `"`,
		},
		{
			name:        "empty context object",
			body:        `{"context":{}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusBadRequest,
			wantContain: `TARGETING_KEY_MISSING`,
		},
		{
			name:        "null context",
			body:        `{"context":null}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusBadRequest,
			wantContain: errInvalidContextCode,
		},
		{
			name:        "case-variant Context falls back to lenient decoder",
			body:        `{"Context":{"targetingKey":"user-1"}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusOK,
			wantContain: `"key":"` + targetFlag + `"`,
		},
		{
			name:        "escaped string and unicode fall back cleanly",
			body:        `{"context":{"targetingKey":"user-\u0031","city":"caf\u00e9"}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusOK,
			wantContain: `"key":"` + targetFlag + `"`,
		},
		{
			name:        "nested object and array fall back cleanly",
			body:        `{"context":{"targetingKey":"user-1","meta":{"a":1},"tags":["x","y"]}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusOK,
			wantContain: `"key":"` + targetFlag + `"`,
		},
		{
			name:        "scientific notation and negative zero fall back cleanly",
			body:        `{"context":{"targetingKey":"user-1","n":1e3,"z":-0,"big":9007199254740993}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusOK,
			wantContain: `"key":"` + targetFlag + `"`,
		},
		{
			name:        "duplicate flat attribute last wins",
			body:        `{"context":{"targetingKey":"user-1","targetingKey":"user-2"}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusOK,
			wantContain: `"key":"` + targetFlag + `"`,
		},
		{
			name:        "duplicate attribute type mismatch falls back to lenient decoder error",
			body:        `{"context":{"targetingKey":1,"targetingKey":"user-2"}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusBadRequest,
			wantContain: errInvalidContextCode,
		},
		{
			name:        "trailing comma rejected",
			body:        `{"context":{"targetingKey":"user-1",}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusBadRequest,
			wantContain: errInvalidContextCode,
		},
		{
			name:        "trailing tokens rejected",
			body:        `{"context":{"targetingKey":"user-1"}} {}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusBadRequest,
			wantContain: errInvalidContextCode,
		},
		{
			name:        "leading zero number rejected",
			body:        `{"context":{"targetingKey":"user-1","n":01}}`,
			contentType: protocol.MIMEApplicationJSON,
			wantStatus:  http.StatusBadRequest,
			wantContain: errInvalidContextCode,
		},
		{
			name:        "wrong content type rejected",
			body:        `{"context":{"targetingKey":"user-1"}}`,
			contentType: "text/plain",
			wantStatus:  http.StatusBadRequest,
			wantContain: errInvalidContextCode,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(
				t.Context(), http.MethodPost, ofrepEvaluatePrefix+targetFlag, strings.NewReader(tt.body),
			)
			req.Header.Set(protocol.HeaderContentType, tt.contentType)

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			require.Equal(t, tt.wantStatus, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantContain)
		})
	}
}

// TestEvaluate_DecodeContextValues verifies decoded attribute types and values drive flag targeting rules.
func TestEvaluate_DecodeContextValues(t *testing.T) {
	t.Parallel()

	const wantMatchedVariant = `"variant":"matched"`

	const flagYAML = `
rule-flag:
  variations:
    matched: "hit"
    miss: "miss"
  targeting:
    - name: scalar-and-key-match
      query: n eq 5 and ok eq true and user-name eq "alice" and tier eq "gold"
      variation: matched
  defaultRule:
    variation: miss
`

	flagPath := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(flagPath, []byte(flagYAML), 0o600))

	cfg := relaymock.FileConfig(flagPath)
	ctrl := ofrep.NewOFREPEvaluate(relaymock.NewDefault(t, &cfg), &metric.Metrics{}, ofrep.EventStream{})
	mux := http.NewServeMux()
	mux.Handle(postOfrepVOneEvaluate, helper.Handle(ctrl.Evaluate, false))

	tests := []struct {
		name        string
		body        string
		wantVariant string
	}{
		{
			name:        "flat fast path decodes numbers bools and strings",
			body:        `{"context":{"targetingKey":"u1","n":5,"ok":true,"user-name":"alice","tier":"gold"}}`,
			wantVariant: wantMatchedVariant,
		},
		{
			name:        "duplicate key winner drives rule evaluation",
			body:        `{"context":{"targetingKey":"u1","n":5,"ok":true,"user-name":"alice","tier":"silver","tier":"gold"}}`,
			wantVariant: wantMatchedVariant,
		},
		{
			name:        "escaped member name decodes cleanly via fallback",
			body:        `{"context":{"targetingKey":"u1","n":5,"ok":true,"user\u002dname":"alice","tier":"gold"}}`,
			wantVariant: wantMatchedVariant,
		},
		{
			name:        "non-matching scalar falls back to default",
			body:        `{"context":{"targetingKey":"u1","n":6,"ok":true,"user-name":"alice","tier":"gold"}}`,
			wantVariant: `"variant":"miss"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(
				t.Context(), http.MethodPost, ofrepEvaluatePrefix+"rule-flag", strings.NewReader(tt.body),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantVariant)
		})
	}
}
