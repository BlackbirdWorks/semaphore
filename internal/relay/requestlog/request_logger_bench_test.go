package requestlog_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

const shortURI = "/v1/feature/x/eval?a=b"

func BenchmarkRequestLogger(b *testing.B) {
	for _, testCase := range []struct {
		name   string
		level  string
		uri    string
		status int
	}{
		{"info/200", "info", shortURI, http.StatusOK},
		{"info/404", "info", shortURI, http.StatusNotFound},
		{"debug/200", "debug", shortURI, http.StatusOK},
		{"debug/200/long query", "debug", "/ofrep/v1/evaluate/flags/x?flagSet=prod&env=eu&trace=1", http.StatusOK},
	} {
		b.Run(testCase.name, func(b *testing.B) {
			l, err := slogkit.New("json", testCase.level, slogkit.WithWriter(discard{}))
			require.NoError(b, err)

			handler := requestLogger(l.Slog, true)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(testCase.status)
			}))
			req := httptest.NewRequestWithContext(b.Context(), http.MethodGet, testCase.uri, nil)

			b.ReportAllocs()

			for b.Loop() {
				handler.ServeHTTP(httptest.NewRecorder(), req)
			}
		})
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
