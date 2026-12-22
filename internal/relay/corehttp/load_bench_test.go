//go:build bench

package corehttp_test

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	// envIdleStreams sets the number of idle streams of TestStreams_IdleLoad.
	envIdleStreams = "SEMAPHORE_STREAM_LOAD_CONNS"
	// defaultIdleStreams is the number of idle streams when the environment sets none.
	defaultIdleStreams = 2000
)

// trackingFlags are two flags that differ only in trackEvents.
const trackingFlags = `
tracked:
  variations: {a: alpha, b: beta}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: b}
  defaultRule: {name: default, variation: a}
  trackEvents: true
untracked:
  variations: {a: alpha, b: beta}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: b}
  defaultRule: {name: default, variation: a}
  trackEvents: false
`

// discardEvents is the manager of the exporters of the benchmark: it takes the events and keeps nothing, so the cost
// measured is the one of the evaluation and of the pipeline up to the manager.
type discardEvents struct{ exporter.NoDrops }

// Many idle streams on one replica: every one of them is served (the cap is just above the count) and the next one is
// refused. The clients are bare connections that read the first bytes and then
// sit idle, so that the server is the only one that does work.
func TestStreams_IdleLoad(t *testing.T) {
	t.Parallel()

	count := defaultIdleStreams

	if value := os.Getenv(envIdleStreams); value != "" {
		parsed, err := strconv.Atoi(value)
		require.NoError(t, err)

		count = parsed
	}

	rig := newV2With(t, &v2Options{streamOpts: []stream.Option{stream.WithMaxStreams(count)}})
	handler, _ := rig.chain(t)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	conns := make([]net.Conn, 0, count)

	t.Cleanup(func() {
		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	})

	request := "GET " + ssePath + " HTTP/1.1\r\nHost: relay\r\nX-Api-Key: " + tenantKey + "\r\n\r\n"

	for range count {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", server.Listener.Addr().String())
		require.NoError(t, err)

		conns = append(conns, conn)

		_, err = conn.Write([]byte(request))
		require.NoError(t, err)

		reader := bufio.NewReader(conn)
		status, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, "HTTP/1.1 200 OK\r\n", status)

		// the headers end at the blank line; the first bytes of the stream follow
		for line := ""; line != "\r\n"; {
			line, err = reader.ReadString('\n')
			require.NoError(t, err)
		}
	}

	assert.Equal(t, count, rig.streams.Limiter().Open())

	// the stream over the cap is refused
	refused := httptest.NewRecorder()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ssePath, http.NoBody)
	require.NoError(t, err)

	req.Header.Set(apiKeyHeader, tenantKey)
	handler.ServeHTTP(refused, req)
	assert.Equal(t, http.StatusServiceUnavailable, refused.Code)
}

func (discardEvents) AddEvent(events.Event) {}

func (discardEvents) QueueEvents([]events.Event) {}

func (discardEvents) Start() {}

func (discardEvents) Stop(context.Context) error { return nil }

// BenchmarkEvaluationTracking measures the evaluation of one flag with its tracking off and on. The criterion of the
// event pipeline: the tracked evaluation stays within 5 % of the untracked one, and neither allocates more than it
// did before the pipeline had its overflow policies.
func BenchmarkEvaluationTracking(b *testing.B) {
	rig := buildV2(b, &v2Options{cold: true}, func(string, exporter.Config, *slog.Logger) events.EventManager {
		return discardEvents{}
	})
	rig.flags = map[string][]byte{flagsObject: []byte(trackingFlags)}
	rig.publish(b)
	rig.poll(b)

	resolver := corehttp.NewAdapter(rig.core)

	for _, flag := range []string{"untracked", "tracked"} {
		b.Run(flag, func(b *testing.B) {
			flagSet, err := resolver.FlagSet(tenantKey)
			require.NoError(b, err)

			evalCtx := ffcontext.NewEvaluationContext("user-1")

			b.ReportAllocs()

			for b.Loop() {
				_, err = flagSet.RawVariation(b.Context(), flag, evalCtx, nil)
				if err != nil {
					require.NoError(b, err)
				}
			}
		})
	}

	// the same through the HTTP server of the relay: what a client of the OFREP endpoint pays
	for _, flag := range []string{"untracked", "tracked"} {
		b.Run("request/"+flag, func(b *testing.B) {
			userCtx := `{"context":{"targetingKey":"user-1"}}`
			url := rig.url + pathOFREPOne + flag

			b.ReportAllocs()

			for b.Loop() {
				status, _, _ := do(b, http.MethodPost, url, userCtx, keyHeader(tenantKey))
				require.Equal(b, http.StatusOK, status)
			}
		})
	}
}
