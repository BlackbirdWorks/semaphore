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

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// holdingSet is a flag set that keeps the request with the event of the flag "held" in the handover until release is
// closed.
type holdingSet struct {
	service.FlagSet

	entered, release chan struct{}
}

func (s *holdingSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Events: s}
}

func (s *holdingSet) AcceptEventData(event *exporter.FeatureEvent) bool {
	if event.Key == "held" {
		s.entered <- struct{}{}

		<-s.release
	}

	return true
}

func (*holdingSet) AcceptTrackingEventData(*exporter.TrackingEvent) bool { return true }

// newCollector is a server whose collector hands its events to set, and the function that sends it a body.
func newCollector(
	t *testing.T, limit int64, set service.FlagSet,
) func(io.Reader) *httptest.ResponseRecorder {
	t.Helper()

	conf := testConfig(t)
	conf.settings.CollectorMaxInFlightBytes = limit

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	logger, _ := slogutil.NewObserver(slog.LevelInfo)
	srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger,
		api.WithFlagSetResolver(&relaymock.Resolver{Set: set, Default: true}))

	return func(from io.Reader) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, v1DataCollector, from)
		req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		return rec
	}
}

func collectorBody(key string) string {
	return `{"events":[{"kind":"feature","key":"` + key + `","value":"` + strings.Repeat("x", 512) + `"}]}`
}

// A body that is still being sent holds no share of the bound: stalled requests, however large, do not make a complete
// one get a 503.
func TestSettings_CollectorMaxInFlightBytes_StalledBodies(t *testing.T) {
	t.Parallel()

	const (
		stalled = 3
		limit   = 4096
	)

	send := newCollector(t, limit, &holdingSet{})
	writers := make([]*io.PipeWriter, stalled)
	codes := make(chan int, stalled)

	for i := range writers {
		reader, writer := io.Pipe()
		writers[i] = writer

		go func() {
			code := send(reader).Code
			// a refused request leaves its body unread: its writer must not wait for it
			assert.NoError(t, reader.Close())

			codes <- code
		}()

		// white space is valid before the document; the write of the last byte returns once the server took it,
		// after it took the first part
		//nolint:errcheck // the request may have been answered already, which the statuses below tell
		_, _ = io.WriteString(writer, strings.Repeat(" ", 2*limit))
		//nolint:errcheck // as above
		_, _ = io.WriteString(writer, " ")
	}

	assert.Equal(t, http.StatusOK, send(strings.NewReader(collectorBody("k"))).Code)

	// one at a time: released together they would be decoded together, and the limit would rightly refuse some
	for _, writer := range writers {
		//nolint:errcheck // as above
		_, _ = io.WriteString(writer, `{"events":[]}`)
		require.NoError(t, writer.Close())
		assert.Equal(t, http.StatusOK, <-codes, "a stalled request that finished")
	}
}

// The bodies that are being decoded and handled are bounded together: a second request that does not fit beside them
// gets a 503 with a Retry-After, a request that is alone is let through whatever its size, and the bytes are given
// back at the end.
func TestSettings_CollectorMaxInFlightBytes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantRetryAfter string
		limit          int64
		wantStatus     int
	}{
		{name: "a request beside another one that fits", limit: 64 << 10, wantStatus: http.StatusOK},
		{name: "the default holds both", wantStatus: http.StatusOK},
		{
			name: "a request that does not fit beside another one", limit: 700,
			wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "1",
		},
		{
			name:           "a request let through alone over the limit leaves no room",
			limit:          100,
			wantStatus:     http.StatusServiceUnavailable,
			wantRetryAfter: "1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &holdingSet{entered: make(chan struct{}), release: make(chan struct{})}
			send := newCollector(t, tt.limit, set)
			first := make(chan int, 1)

			// the first request is alone: it is let through, over the limit or not
			go func() { first <- send(strings.NewReader(collectorBody("held"))).Code }()

			<-set.entered

			rec := send(strings.NewReader(collectorBody("k")))

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, tt.wantRetryAfter, rec.Header().Get("Retry-After"))

			close(set.release)
			assert.Equal(t, http.StatusOK, <-first, "the request that was in flight")
			assert.Equal(t, http.StatusOK, send(strings.NewReader(collectorBody("k"))).Code, "after it was given back")
		})
	}
}
