package evaluate_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/evaluate"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
)

func TestRun_HeaderEqualsWithColon(t *testing.T) {
	t.Parallel()

	const (
		kindHTTP = "http"
		flagURL  = "--url"
	)

	tests := []struct {
		name       string
		wantOrigin string
		wantTime   string
		headers    []string
	}{
		{
			name:       "equals separator with colon in URL value",
			headers:    []string{"X-Origin=https://example.com:8443"},
			wantOrigin: "https://example.com:8443",
		},
		{
			name:     "colon separator with colon in time value",
			headers:  []string{"X-Time: 12:30:00"},
			wantTime: "12:30:00",
		},
		{
			name:       "mixed equals and colon headers",
			headers:    []string{"X-Origin=https://example.com:8443", "X-Time: 12:30:00"},
			wantOrigin: "https://example.com:8443",
			wantTime:   "12:30:00",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var gotOrigin, gotTime string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotOrigin = r.Header.Get("X-Origin")
				gotTime = r.Header.Get("X-Time")
				//nolint:errcheck // best-effort write in test handler
				_, _ = w.Write([]byte("flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n"))
			}))

			t.Cleanup(srv.Close)

			args := []string{"--flag", "flag", "--ctx", `{"targetingKey":"u1"}`, "--kind", kindHTTP, flagURL, srv.URL}
			for _, header := range tt.headers {
				args = append(args, "--header", header)
			}

			var out, errOut bytes.Buffer

			err := evaluate.Run(t.Context(), args, &helper.Streams{Stdout: &out, Stderr: &errOut})
			require.NoError(t, err)
			assert.Equal(t, tt.wantOrigin, gotOrigin)
			assert.Equal(t, tt.wantTime, gotTime)
		})
	}
}
