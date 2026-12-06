package demo_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/examples/full/client/demo"
)

const (
	testKey      = "test-key"
	flagKey      = "-key"
	flagURL      = "-url"
	pathPrefix   = "/ofrep/v1/evaluate/flags/"
	wantAllLines = "banner-text for user-1 (country US): Welcome (variant standard)\n" +
		"banner-text for user-2 (country FR): Bienvenue (variant french)\n" +
		"new-checkout for user-1: true (variant enabled)\n" +
		"checkout-limits for user-1: map[maxItems:10 maxTotal:500] (variant small)\n"
)

// relay answers the OFREP evaluate route with fixed answers. The flag named missing is unknown to it.
func relay(missing string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != testKey {
			w.WriteHeader(http.StatusUnauthorized)

			return
		}

		key := strings.TrimPrefix(r.URL.Path, pathPrefix)

		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		var answer string

		switch {
		case key == missing:
			w.WriteHeader(http.StatusNotFound)

			return
		case key == "banner-text" && strings.Contains(string(body), `"FR"`):
			answer = `{"key":"banner-text","value":"Bienvenue","reason":"TARGETING_MATCH","variant":"french"}`
		case key == "banner-text":
			answer = `{"key":"banner-text","value":"Welcome","reason":"STATIC","variant":"standard"}`
		case key == "new-checkout":
			answer = `{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled"}`
		case key == "checkout-limits":
			answer = `{"key":"checkout-limits","value":{"maxItems":10,"maxTotal":500},"reason":"STATIC","variant":"small"}`
		default:
			w.WriteHeader(http.StatusNotFound)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, answer)
	})
}

func TestRun(t *testing.T) {
	t.Parallel()

	closed := httptest.NewServer(relay(""))
	closedURL := closed.URL
	closed.Close()

	tests := []struct {
		name    string
		missing string
		key     string
		url     string
		want    string
		wantErr string
	}{
		{name: "success", key: testKey, want: wantAllLines},
		{name: "wrong key", key: "other", wantErr: "evaluate banner-text: "},
		{name: "unreachable relay", key: testKey, url: closedURL, wantErr: "evaluate banner-text: "},
		{name: "missing flag", key: testKey, missing: "new-checkout", wantErr: "evaluate new-checkout: "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(relay(tt.missing))
			t.Cleanup(server.Close)

			address := tt.url
			if address == "" {
				address = server.URL
			}

			var stdout bytes.Buffer

			err := demo.Run(t.Context(), demo.Config{URL: address, Key: tt.key}, &stdout)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, stdout.String())
		})
	}
}

func TestRunNames(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(relay(""))
	t.Cleanup(server.Close)

	var stdout bytes.Buffer

	err := demo.Run(t.Context(), demo.Config{URL: server.URL, Key: "wrong"}, &stdout)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "authentication/authorization error")
	assert.Empty(t, stdout.String())

	err = demo.Run(t.Context(), demo.Config{URL: server.URL, Key: testKey}, errWriter{})
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

// errWriter fails every write.
type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestMainExitCodes(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(relay("checkout-limits"))
	t.Cleanup(server.Close)

	tests := []struct {
		name       string
		wantStdout string
		wantStderr string
		args       []string
		wantCode   int
	}{
		{name: "missing flag", args: []string{flagURL, server.URL, flagKey, testKey}, wantCode: 1,
			wantStdout: "banner-text for user-1 (country US): Welcome (variant standard)\n" +
				"banner-text for user-2 (country FR): Bienvenue (variant french)\n",
			wantStderr: "client: evaluate checkout-limits: "},
		{name: "wrong key", args: []string{flagURL, server.URL, flagKey, "x"}, wantCode: 1,
			wantStderr: "client: evaluate banner-text: "},
		{name: "bad argument", args: []string{"-nope"}, wantCode: 2, wantStderr: "flag provided but not defined"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := demo.Main(t.Context(), tt.args, &stdout, &stderr)

			assert.Equal(t, tt.wantCode, code)
			assert.Equal(t, tt.wantStdout, stdout.String())
			assert.Contains(t, stderr.String(), tt.wantStderr)
		})
	}

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		ok := httptest.NewServer(relay(""))
		t.Cleanup(ok.Close)

		var stdout, stderr bytes.Buffer

		code := demo.Main(t.Context(), []string{flagURL, ok.URL, flagKey, testKey}, &stdout, &stderr)

		assert.Equal(t, 0, code)
		assert.Equal(t, wantAllLines, stdout.String())
		assert.Empty(t, stderr.String())
	})
}
