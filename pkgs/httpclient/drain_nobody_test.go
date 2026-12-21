package httpclient_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

// countBody counts reads and closes of a body.
type countBody struct {
	io.Reader

	closeErr error
	reads    atomic.Int64
	closes   atomic.Int64
}

type errReader struct{}

func (b *countBody) Read(p []byte) (int, error) {
	b.reads.Add(1)

	got, err := b.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		return got, io.EOF // a reader reports the end bare
	}

	if err != nil {
		return got, fmt.Errorf("read counted body: %w", err)
	}

	return got, nil
}

func (b *countBody) Close() error {
	b.closes.Add(1)

	return b.closeErr
}

func (errReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestDrain_Bodies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		body      io.Reader
		name      string
		wantReads bool
	}{
		{name: "nil body"},
		{name: "no body", body: http.NoBody},
		{name: "a body with data", body: strings.NewReader("data"), wantReads: true},
		{name: "a body that fails", body: errReader{}, wantReads: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counted := &countBody{Reader: strings.NewReader("data")}
			body := tt.body

			if tt.wantReads {
				counted.Reader = body

				body = counted
			}

			assert.NotPanics(t, func() { httpclient.Drain(body) })

			if tt.wantReads {
				assert.Positive(t, counted.reads.Load())
			}

			assert.Zero(t, counted.closes.Load(), "Drain leaves the close to the caller")
		})
	}
}

// TestDrain_ConnectionReuse checks which answers leave a connection that the next request reuses: the ones that were
// read to the end or had no body, and not the one with more than the bound.
func TestDrain_ConnectionReuse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		status     int
		size       int
		wantReused bool
	}{
		{name: "an answer with a body", method: http.MethodGet, status: http.StatusOK, size: 100, wantReused: true},
		{name: "a HEAD answer", method: http.MethodHead, status: http.StatusOK, size: 100, wantReused: true},
		{name: "a 304 answer", method: http.MethodGet, status: http.StatusNotModified, wantReused: true},
		{name: "a body over the bound", method: http.MethodGet, status: http.StatusOK, size: httpclient.MaxDrain * 8},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srvURL := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)

				if tt.status != http.StatusNotModified {
					//nolint:errcheck // best-effort write in test handler or fake
					_, _ = w.Write([]byte(strings.Repeat("x", tt.size)))
				}
			}))

			// a pool of its own: the answers of the rows must not share a connection
			transport := httpclient.NewTransport()
			t.Cleanup(transport.CloseIdleConnections)

			client := &http.Client{Transport: transport}

			var reused atomic.Bool

			for round := range 2 {
				trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}

				ctx := httptrace.WithClientTrace(t.Context(), trace)

				req, err := http.NewRequestWithContext(ctx, tt.method, srvURL, http.NoBody)
				require.NoError(t, err)

				resp, err := client.Do(req)
				require.NoError(t, err)

				httpclient.Drain(resp.Body)
				require.NoError(t, resp.Body.Close())

				if round == 1 {
					assert.Equal(t, tt.wantReused, reused.Load())
				}
			}
		})
	}
}

func BenchmarkDrain(b *testing.B) {
	for _, testCase := range []struct {
		body io.Reader
		name string
	}{
		{name: "no body", body: http.NoBody},
		{name: "small body", body: nil},
	} {
		b.Run(testCase.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				body := testCase.body
				if body == nil {
					body = strings.NewReader("small body")
				}

				httpclient.Drain(body)
			}
		})
	}
}
