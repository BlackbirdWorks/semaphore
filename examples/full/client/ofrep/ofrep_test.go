package ofrep_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/examples/full/client/ofrep"
)

const (
	singleFR = `{"key":"banner-text","value":"Bienvenue","reason":"TARGETING_MATCH","variant":"french"}`
	singleUS = `{"key":"banner-text","value":"Welcome","reason":"STATIC","variant":"standard"}`
	bulkOK   = `{"flags":[{"key":"a","value":true,"reason":"STATIC","variant":"on"},` +
		`{"key":"b","value":{"max":1},"reason":"SPLIT","variant":"v"}]}`
)

// relay answers the two OFREP routes like the relay does. It records the key header of every call.
func relay(t *testing.T, bulk string, status int) *httptest.Server {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /ofrep/v1/evaluate/flags/banner-text", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "good-key" {
			http.Error(w, `{"errorCode":"UNAUTHORIZED"}`, http.StatusUnauthorized)

			return
		}

		body := new(bytes.Buffer)
		_, _ = body.ReadFrom(r.Body)

		if strings.Contains(body.String(), `"FR"`) {
			_, _ = w.Write([]byte(singleFR))

			return
		}

		_, _ = w.Write([]byte(singleUS))
	})
	mux.HandleFunc("POST /ofrep/v1/evaluate/flags", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(bulk))
	})

	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	return server
}

func TestRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		bulk       string
		bulkStatus int
		args       func(url string) []string
		want       []string
		wantErr    string
	}{
		{
			name:       "success with the key flag",
			bulk:       bulkOK,
			bulkStatus: http.StatusOK,
			args:       func(url string) []string { return []string{"-url", url, "-key", "good-key"} },
			want: []string{
				"banner-text for user-1 (country US): Welcome (variant standard)",
				"banner-text for user-2 (country FR): Bienvenue (variant french)",
				"all flags for user-1: 2",
				"  a = true (STATIC)",
				"  b = map[max:1] (SPLIT)",
			},
		},
		{
			name:       "wrong key is refused",
			bulk:       bulkOK,
			bulkStatus: http.StatusOK,
			args:       func(url string) []string { return []string{"-url", url, "-key", "bad"} },
			wantErr:    "unexpected status 401",
		},
		{
			name:       "bulk call refused",
			bulk:       `{}`,
			bulkStatus: http.StatusForbidden,
			args:       func(url string) []string { return []string{"-url", url, "-key", "good-key"} },
			wantErr:    "unexpected status 403",
		},
		{
			name:       "answer is not JSON",
			bulk:       `not json`,
			bulkStatus: http.StatusOK,
			args:       func(url string) []string { return []string{"-url", url, "-key", "good-key"} },
			wantErr:    "decode answer of /ofrep/v1/evaluate/flags",
		},
		{
			name:       "a flag carries an error code",
			bulk:       `{"flags":[{"key":"broken","errorCode":"PARSE_ERROR"}]}`,
			bulkStatus: http.StatusOK,
			args:       func(url string) []string { return []string{"-url", url, "-key", "good-key"} },
			wantErr:    "flag failed: broken: PARSE_ERROR",
		},
		{
			name:       "bad value of a flag option",
			bulk:       bulkOK,
			bulkStatus: http.StatusOK,
			args:       func(string) []string { return []string{"-nope"} },
			wantErr:    "parse flags",
		},
		{
			name:       "relay is down",
			bulk:       bulkOK,
			bulkStatus: http.StatusOK,
			args:       func(string) []string { return []string{"-url", "http://127.0.0.1:1", "-key", "good-key"} },
			wantErr:    "call /ofrep/v1/evaluate/flags/banner-text",
		},
		{
			name:       "bad address",
			bulk:       bulkOK,
			bulkStatus: http.StatusOK,
			args:       func(string) []string { return []string{"-url", "http://[::1", "-key", "good-key"} },
			wantErr:    "build request",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := relay(t, tt.bulk, tt.bulkStatus)

			var out bytes.Buffer

			err := ofrep.Run(context.Background(), tt.args(server.URL), &out)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			for _, line := range tt.want {
				assert.Contains(t, out.String(), line)
			}
		})
	}
}

func TestRunStopsWhenContextIsCancelled(t *testing.T) {
	t.Parallel()

	server := relay(t, bulkOK, http.StatusOK)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := ofrep.Run(ctx, []string{"-url", server.URL, "-key", "good-key"}, new(bytes.Buffer))
	require.ErrorIs(t, err, context.Canceled)
}
