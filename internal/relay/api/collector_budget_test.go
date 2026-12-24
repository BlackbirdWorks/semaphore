package api_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestSettings_CollectorMaxInFlightBytes checks the bound of the collector bodies in flight through the whole chain:
// while one request is still sending its body, a second one that does not fit beside it gets a 503 with a
// Retry-After, a request that is alone is let through whatever its size, and the bytes are given back at the end.
func TestSettings_CollectorMaxInFlightBytes(t *testing.T) {
	t.Parallel()

	const (
		held = 4096
		head = `{"events":[{"kind":"tracking","key":"k","trackingEventDetails":{"p":"`
		tail = `"}}]}`
	)

	body := head + strings.Repeat("x", 512) + tail
	// white space is valid between the members, and larger than the piece that the first read takes
	padded := `{"events":[]` + strings.Repeat(" ", held) + `}`

	tests := []struct {
		name           string
		wantRetryAfter string
		// limit is the setting; holding says that another request has sent more than held bytes and not its end
		limit      int64
		wantStatus int
		holding    bool
	}{
		{name: "a request beside another one that fits", limit: 64 << 10, holding: true, wantStatus: http.StatusOK},
		{name: "the default holds both", holding: true, wantStatus: http.StatusOK},
		{
			name: "a request that does not fit beside another one", limit: held + 100, holding: true,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "1",
		},
		{name: "a request alone over the limit", limit: 100, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.CollectorMaxInFlightBytes = tt.limit
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, _ := slogutil.NewObserver(slog.LevelInfo)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger)

			send := func(from io.Reader) *httptest.ResponseRecorder {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, v1DataCollector, from)
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, req)

				return rec
			}

			reader, writer := io.Pipe()
			first := make(chan int, 1)

			if tt.holding {
				go func() { first <- send(reader).Code }()

				// the write of the byte after the first piece returns once the server took it, after it counted the piece
				_, err = io.WriteString(writer, padded[:held])
				require.NoError(t, err)
				_, err = io.WriteString(writer, padded[held:held+1])
				require.NoError(t, err)
			}

			rec := send(strings.NewReader(body))

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantRetryAfter, rec.Header().Get("Retry-After"))

			if tt.holding {
				_, err = io.WriteString(writer, padded[held+1:])
				require.NoError(t, err)
				require.NoError(t, writer.Close())
				assert.Equal(t, http.StatusOK, <-first, "the request that was in flight")

				assert.Equal(t, http.StatusOK, send(strings.NewReader(body)).Code, "after the bytes were given back")
			}
		})
	}
}
