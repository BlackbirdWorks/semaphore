package httpsink_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

const limit = 1 << 20

// recordingTB runs its cleanups like [testing.T] (last registered first) and records an Errorf instead of failing the
// real test, so a test can assert that the sink's own check failed.
type recordingTB struct {
	testing.TB

	cleanups []func()
	errors   []string
}

// gatedBody sends the limit, then waits for the gate and sends one byte more.
type gatedBody struct {
	gate    chan struct{}
	started chan struct{}
	sent    int
	once    sync.Once
	tail    bool
}

func TestSink_Body(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		size         int
		wantStatus   int
		wantRequests int
		wantFailures int
	}{
		{name: "at the limit is recorded", size: limit, wantStatus: http.StatusOK, wantRequests: 1},
		{name: "over the limit is refused, not recorded empty", size: limit + 1,
			wantStatus: http.StatusRequestEntityTooLarge, wantFailures: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, http.StatusOK)

			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, sink.URL,
				bytes.NewReader(bytes.Repeat([]byte("a"), tt.size)))
			require.NoError(t, err)

			resp, err := httpclient.DefaultHTTPClient().Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.Len(t, sink.Requests(), tt.wantRequests)
			assert.Len(t, sink.Failures(), tt.wantFailures)
		})
	}
}

func (r *recordingTB) Cleanup(fn func()) { r.cleanups = append(r.cleanups, fn) }

func (r *recordingTB) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *recordingTB) runCleanups() {
	for _, cleanup := range slices.Backward(r.cleanups) {
		cleanup()
	}
}

func (g *gatedBody) Read(buf []byte) (int, error) {
	g.once.Do(func() { close(g.started) })

	if g.sent < limit {
		count := min(len(buf), limit-g.sent)
		for i := range count {
			buf[i] = 'a'
		}

		g.sent += count

		return count, nil
	}

	<-g.gate

	if g.tail {
		return 0, io.EOF
	}

	g.tail = true
	buf[0] = 'a'

	return 1, nil
}

// TestSink_CheckRunsAfterShutdown: an over-limit request that is still being read when the test ends is refused
// during the shutdown, and the sink's check must see that refusal.
func TestSink_CheckRunsAfterShutdown(t *testing.T) {
	t.Parallel()

	rec := &recordingTB{TB: t}
	sink := httpsink.New(rec, http.StatusOK)
	body := &gatedBody{gate: make(chan struct{}), started: make(chan struct{})}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, sink.URL, body)
	require.NoError(t, err)
	// The handler is already reading when the body starts to flow: the server answers 100 Continue on its first read.
	req.Header.Set("Expect", "100-continue")

	client := &http.Client{Transport: &http.Transport{ExpectContinueTimeout: time.Minute}}
	done := make(chan struct{})

	go func() {
		defer close(done)

		resp, doErr := client.Do(req)
		if doErr == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = resp.Body.Close()
		}
	}()

	<-body.started

	// The shutdown starts by closing the listener: once a dial is refused, release the rest of the body.
	go func() {
		defer close(body.gate)

		var dialer net.Dialer

		addr := strings.TrimPrefix(sink.URL, "http://")

		for {
			conn, dialErr := dialer.DialContext(context.Background(), "tcp", addr)
			if dialErr != nil {
				return
			}

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()

			runtime.Gosched()
		}
	}()

	rec.runCleanups()
	<-done

	require.Len(t, rec.errors, 1, "the check ran before the handler recorded its refusal")
	assert.Contains(t, rec.errors[0], "the sink refused a request")
}
