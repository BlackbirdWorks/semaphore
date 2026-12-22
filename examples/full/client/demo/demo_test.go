package demo_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/open-feature/go-sdk-contrib/providers/ofrep"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/examples/full/client/demo"
)

const (
	testKey    = "test-key"
	bannerFlag = "banner-text"
	bannerFail = "evaluate banner-text: "
	pathPrefix = "/ofrep/v1/evaluate/flags/"
	// The metadata is what the relay sends for these flags, captured from a real answer.
	metaPlain = `"metadata":{"gofeatureflag_cacheable":true,"semaphore_cacheable":true}`
	metaRule  = `"metadata":{"evaluatedRuleName":"french visitors",` +
		`"gofeatureflag_cacheable":true,"semaphore_cacheable":true}`
	wantAllLines = "banner-text for user-1 (country US): Welcome (variant standard)\n" +
		"banner-text for user-2 (country FR): Bienvenue (variant french)\n" +
		"new-checkout for user-1: true (variant enabled)\n" +
		"checkout-limits for user-1: map[maxItems:10 maxTotal:500] (variant small)\n"

	hintNotFound = "hint: check that -url points at the API port (1031 in the example), not the ops port (1032)"
	hintOther    = "hint: is the relay running at the address of -url, and is -key the API key of the flag set?"
)

// errWriter fails every write.
type errWriter struct{}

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
		case key == bannerFlag && strings.Contains(string(body), `"FR"`):
			answer = `{"key":"banner-text","value":"Bienvenue","reason":"TARGETING_MATCH","variant":"french",` + metaRule + `}`
		case key == bannerFlag:
			answer = `{"key":"banner-text","value":"Welcome","reason":"STATIC","variant":"standard",` + metaPlain + `}`
		case key == "new-checkout":
			answer = `{"key":"new-checkout","value":true,"reason":"STATIC","variant":"enabled",` + metaPlain + `}`
		case key == "checkout-limits":
			answer = `{"key":"checkout-limits","value":{"maxItems":10,"maxTotal":500},"reason":"STATIC",` +
				`"variant":"small",` + metaPlain + `}`
		default:
			w.WriteHeader(http.StatusNotFound)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = io.WriteString(w, answer)
	})
}

// clientFor returns a client of an isolated OpenFeature API instance, so tests run in parallel without the global API.
func clientFor(t *testing.T, url, key string) *openfeature.Client {
	t.Helper()

	api := isolated.NewAPI()
	require.NoError(t, api.SetProviderAndWait(t.Context(), ofrep.NewProvider(url, ofrep.WithApiKeyAuth(key))))

	return api.NewClient()
}

func TestPrint(t *testing.T) {
	t.Parallel()

	// Port 0 is never listened on: a connect to it is refused by construction.
	// A port freed by a closed test server could be taken by a parallel
	// subtest's server before this one dials.
	const closedURL = "http://127.0.0.1:0"

	tests := []struct {
		name      string
		missing   string
		key       string
		url       string
		want      string
		wantErr   string
		wantHint  string
		wantNoKey string
	}{
		{name: "success", key: testKey, want: wantAllLines},
		{name: "wrong key", key: "other-secret", wantErr: bannerFail, wantHint: hintOther,
			wantNoKey: "other-secret"},
		{name: "unreachable relay", key: testKey, url: closedURL, wantErr: bannerFail,
			wantHint: hintOther},
		{name: "missing flag", key: testKey, missing: bannerFlag, wantErr: bannerFail,
			wantHint: hintNotFound},
		{name: "missing later flag", key: testKey, missing: "new-checkout", wantErr: "evaluate new-checkout: ",
			wantHint: hintNotFound},
		{name: "missing last flag", key: testKey, missing: "checkout-limits", wantErr: "evaluate checkout-limits: ",
			wantHint: hintNotFound},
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

			err := demo.Print(t.Context(), clientFor(t, address, tt.key), &stdout)

			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.Equal(t, tt.want, stdout.String())

				return
			}

			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Contains(t, err.Error(), "error code: ", "the text of the SDK stays")
			assert.True(t, strings.HasSuffix(err.Error(), tt.wantHint), "one hint line ends the message: %q", err)

			if tt.wantNoKey != "" {
				assert.NotContains(t, err.Error(), tt.wantNoKey)
			}
		})
	}
}

func TestPrintStopsAfterTheFirstAnswerWhenALaterFlagFails(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(relay("new-checkout"))
	t.Cleanup(server.Close)

	var stdout bytes.Buffer

	err := demo.Print(t.Context(), clientFor(t, server.URL, testKey), &stdout)
	require.Error(t, err)
	assert.Equal(t, "banner-text for user-1 (country US): Welcome (variant standard)\n"+
		"banner-text for user-2 (country FR): Bienvenue (variant french)\n", stdout.String())
}

func TestPrintReportsAWriteError(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(relay(""))
	t.Cleanup(server.Close)

	err := demo.Print(t.Context(), clientFor(t, server.URL, testKey), errWriter{})
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func (errWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
