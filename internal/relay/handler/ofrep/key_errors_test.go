package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// The key that the bulk answer puts in its event stream URL is the one that the authentication accepted: a proxy's
// Basic credential, an empty value in front of the bearer token or a key without a scheme never change it.
func TestBulkEvaluate_EventStreamKey(t *testing.T) {
	t.Parallel()

	plain := testsecret.Decode("cGxhaW4ta2V5LTAwMDE=")
	proxyBasic := testsecret.Decode("QmFzaWMgZFhObGNqcHdkdz09")

	tests := []struct {
		name          string
		xAPIKey       string
		wantURLKey    string
		wantAbsent    string
		authorization []string
	}{
		{name: "bearer plain string key", authorization: []string{"Bearer " + plain}, wantURLKey: plain},
		{name: "X-API-Key plain string key", xAPIKey: plain, wantURLKey: plain},
		{name: "key without a scheme", authorization: []string{plain}, wantURLKey: plain},
		{name: "proxy Basic is never reflected", authorization: []string{proxyBasic}, wantAbsent: proxyBasic},
		{name: "proxy Basic in front of a bearer token", authorization: []string{proxyBasic, "Bearer " + plain},
			wantURLKey: plain, wantAbsent: proxyBasic},
		{name: "empty value in front of a bearer token", authorization: []string{"", "Bearer " + plain},
			wantURLKey: plain},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, relayConfig{stream: true})

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, bulkPath, strings.NewReader(vipBody))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			if tt.xAPIKey != "" {
				req.Header.Set(helper.XAPIKeyHeader, tt.xAPIKey)
			}

			for _, value := range tt.authorization {
				req.Header.Add(protocol.HeaderAuthorization, value)
			}

			rec := httptest.NewRecorder()
			require.NoError(t, subject.ctrl.BulkEvaluate(rec, req))
			require.Equal(t, http.StatusOK, rec.Code)

			if tt.wantURLKey != "" {
				assert.Contains(t, rec.Body.String(), "?apiKey="+tt.wantURLKey)
			} else {
				assert.NotContains(t, rec.Body.String(), "?apiKey=")
			}

			if tt.wantAbsent != "" {
				assert.NotContains(t, rec.Body.String(), tt.wantAbsent)
			}
		})
	}
}

// The text of the decoder that read a request body is for the debug level: the answer of a server that is not in debug
// carries the code and the message only.
func TestEvaluate_RequestErrorDetails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantDetails string
		expose      bool
	}{
		{name: "not exposed", wantDetails: `"errorDetails":"code=400, message=Bad Request"`},
		{name: "exposed", expose: true, wantDetails: `"errorDetails":"code=400, message=Bad Request, err=json`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			engineCfg := relaymock.FileConfig(configFlagsLocation)
			flagSets := relaymock.NewDefault(t, &engineCfg)
			ctrl := ofrep.NewOFREPEvaluate(flagSets, &metric.Metrics{}, ofrep.EventStream{},
				ofrep.WithExposeErrors(tt.expose))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, bulkPath,
				strings.NewReader(`{"context":{"targetingKey":"a"`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			require.NoError(t, ctrl.BulkEvaluate(rec, req))
			assert.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantDetails)
		})
	}
}

// A context that nests deeper than the hash follows is answered, but not memoized: a client that holds the tag of the
// answer is answered with an evaluation, where the tag of a context within the depth is known without one.
func TestBulkEvaluate_DeepContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		depth           int
		wantEvaluations bool
	}{
		{name: "shallow context is memoized", depth: 10},
		{name: "context past the hash depth is evaluated", depth: 5000, wantEvaluations: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, relayConfig{})
			body := `{"context":{"targetingKey":"u","deep":` + strings.Repeat("[", tt.depth) +
				strings.Repeat("]", tt.depth) + `}}`

			first := subject.send(t, baseRequest().with(withBody(body)))
			require.Equal(t, http.StatusOK, first.status)

			second, evaluations := subject.evaluationsOf(t,
				baseRequest().with(withBody(body), withMatch(first.header.Get("ETag"))))

			assert.Equal(t, http.StatusNotModified, second.status)
			assert.Equal(t, tt.wantEvaluations, evaluations > 0)
		})
	}
}
