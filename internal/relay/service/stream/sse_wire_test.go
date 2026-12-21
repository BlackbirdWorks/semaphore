package stream_test

import (
	"context"
	"embed"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/nosniff"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const wirePreamble = ": connected\n\nretry: 3000\n\n"

// wireFixtures hold the bytes that the service of the previous release (the library based one) wrote to a client: the
// hub must write the same ones.
//
//go:embed testdata/fixtures
var wireFixtures embed.FS

// wireClient reads one stream over a real connection.
type wireClient struct {
	resp *http.Response
	body strings.Builder
	// mark is how much of the body earlier reads consumed.
	mark int
}

// plainWriter is a response that cannot flush and cannot set a deadline.
type plainWriter struct {
	header http.Header
	body   strings.Builder
	status int
}

// wireChange is the configuration of the events of the fixtures.
func wireChange(etag string) stream.ConfigIdentity {
	return stream.ConfigIdentity{ETag: etag, ModifiedAt: time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)}
}

func openWire(t *testing.T, svc *stream.SSEBroker, state stream.State, lastID string) *wireClient {
	t.Helper()

	// the NoSniff middleware of the listeners is the one place that sets X-Content-Type-Options
	srv := httptest.NewServer(nosniff.Handler()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if state != nil {
			r = r.WithContext(stream.ContextWithState(r.Context(), state))
		}

		svc.ServeHTTP(w, r)
	})))
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"?stream="+resumeStream, http.NoBody)
	require.NoError(t, err)

	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = resp.Body.Close() })

	return &wireClient{resp: resp}
}

// readUntil reads the body until it ends with the suffix, and reads on from where the last call stopped. The test ends
// by its own timeout when the bytes never come.
func (c *wireClient) readUntil(t *testing.T, suffix string) {
	t.Helper()

	buf := make([]byte, 1)

	defer func() { c.mark = c.body.Len() }()

	for c.body.Len() == c.mark || !strings.HasSuffix(c.body.String(), suffix) {
		n, err := c.resp.Body.Read(buf)
		_, _ = c.body.Write(buf[:n])

		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			require.Failf(t, "the stream ended", "read %q before the end, wanted %q", c.body.String(), suffix)
		}
	}
}

// head is the headers of the response, one line each, without the ones that vary (the date), sorted: a set.
func (c *wireClient) head() string {
	lines := make([]string, 0, len(c.resp.Header))

	for name, values := range c.resp.Header {
		if name == "Date" {
			continue
		}

		for _, value := range values {
			lines = append(lines, name+": "+value)
		}
	}

	slices.Sort(lines)

	return strings.Join(lines, "\n") + "\n"
}

func (c *wireClient) transcript() string {
	return c.head() + "\n--- body ---\n" + c.body.String()
}

func newWireService(opts ...stream.Option) *stream.SSEBroker {
	base := make([]stream.Option, 0, 2+len(opts))
	base = append(base,
		stream.WithJitter(func() float64 { return 0.5 }),
		stream.WithReconnectWindow(2*time.Second, 4*time.Second),
	)

	return stream.NewSSEBroker(append(base, opts...)...)
}

// The bytes of a stream: the headers, the opening of the body, an event, the catch-up of a client that resumes and a
// heartbeat are the ones the previous implementation wrote.
func TestSSEServiceWritesTheBytesOfTheLibraryServer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// run drives the stream and returns the transcript
		run func(t *testing.T) string
		// fixture is the file of the expected transcript
		fixture string
	}{
		{
			name: "open and one event", fixture: "sse_open_event.txt",
			run: func(t *testing.T) string {
				t.Helper()

				svc := newWireService()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				client := openWire(t, svc, nil, "")
				client.readUntil(t, wirePreamble)
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, wireChange("feed1")))
				client.readUntil(t, "\n\n")

				return client.transcript()
			},
		},
		{
			name: "resume of a client that is behind", fixture: "sse_resume_catch_up.txt",
			run: func(t *testing.T) string {
				t.Helper()

				svc := newWireService()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				state := func() (stream.ConfigIdentity, error) { return wireChange("feed2"), nil }
				client := openWire(t, svc, state, "feed1")
				client.readUntil(t, wirePreamble)
				client.readUntil(t, "\n\n")

				return client.transcript()
			},
		},
		{
			name: "heartbeat", fixture: "sse_heartbeat.txt",
			run: func(t *testing.T) string {
				t.Helper()

				svc := newWireService(stream.WithSSEHeartbeatInterval(5 * time.Millisecond))

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				client := openWire(t, svc, nil, "")
				client.readUntil(t, wirePreamble)
				client.readUntil(t, ": heartbeat\n\n")

				return client.transcript()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := tt.run(t)
			fixture.Assert(t, wireFixtures, tt.fixture, got)
			assert.NotEmpty(t, got)
		})
	}
}

func (w *plainWriter) Header() http.Header { return w.header }

func (w *plainWriter) WriteHeader(status int) { w.status = status }

func (w *plainWriter) Write(data []byte) (int, error) {
	got, err := w.body.Write(data)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

// A response that cannot flush gets the answer the previous implementation gave (its writer wrapper always flushed, so
// the library never saw a missing flusher): the stream starts, 200 and the opening of the body.
func TestSSEServiceAnswersAResponseThatCannotFlushAsBefore(t *testing.T) {
	t.Parallel()

	svc := newWireService()

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	writer := &plainWriter{header: http.Header{}}
	svc.ServeHTTP(writer, httptest.NewRequestWithContext(ctx, http.MethodGet, "/?stream="+resumeStream, http.NoBody))

	assert.Equal(t, http.StatusOK, writer.status)
	assert.Equal(t, wirePreamble, writer.body.String())
	assert.Equal(t, "text/event-stream", writer.header.Get("Content-Type"))
}
