package memhttp_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

var errClosedTwice = errors.New("body closed twice")

type closeCounter struct {
	io.Reader

	closed atomic.Bool
}

func TestNet_RoundTrip(t *testing.T) {
	t.Parallel()

	network := memhttp.New()
	network.Handle("api.test", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		//nolint:errcheck // best-effort body read/copy in test fake
		body, _ := io.ReadAll(r.Body)

		w.WriteHeader(http.StatusAccepted)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(r.Method + " " + r.RequestURI + " " + string(body)))
	}))

	client := &http.Client{Transport: network}
	reached := network.Reached(1)

	req, err := http.NewRequestWithContext(
		context.Background(), http.MethodPost, "https://api.test/x?y=1", strings.NewReader("hi"),
	)
	require.NoError(t, err)

	req.Header.Set("Content-Type", "text/plain")

	resp, err := client.Do(req)
	require.NoError(t, err)

	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	assert.Equal(t, "POST /x?y=1 hi", string(got))
	assert.Equal(t, int64(len(got)), resp.ContentLength, "a body without a length is delimited, as a server does")
	assert.Equal(t, []memhttp.Request{{
		Header: http.Header{"Content-Type": {"text/plain"}}, Method: http.MethodPost, URL: "https://api.test/x?y=1",
		Body: "hi",
	}}, network.Requests())
	assert.NotNil(t, <-reached)
	assert.NotNil(t, <-network.Reached(1))
}

func TestNet_RoundTrip_unknownHost(t *testing.T) {
	t.Parallel()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://nowhere.test/", http.NoBody)
	require.NoError(t, err)

	resp, err := (&http.Client{Transport: memhttp.New()}).Do(req)
	if err == nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()
	}

	require.ErrorIs(t, err, memhttp.ErrNoHost)
}

// A request to a host that has no handler still has its body closed, as the contract of a transport says.
func TestNet_RoundTrip_unknownHostClosesTheBody(t *testing.T) {
	t.Parallel()

	body := &closeCounter{Reader: strings.NewReader("x")}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://nowhere.test/", body)
	require.NoError(t, err)

	resp, err := memhttp.New().RoundTrip(req)
	if err == nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()
	}

	require.ErrorIs(t, err, memhttp.ErrNoHost)
	assert.True(t, body.closed.Load())
}

func (c *closeCounter) Close() error {
	if c.closed.Swap(true) {
		return errClosedTwice
	}

	return nil
}

// A context that ends before the handler answers ends the call with the context error, for a handler of both kinds.
func TestNet_RoundTrip_contextEnds(t *testing.T) {
	t.Parallel()

	tests := map[string]func(*memhttp.Net, string, http.Handler){
		"a plain handler":     (*memhttp.Net).Handle,
		"a streaming handler": (*memhttp.Net).HandleStream,
	}

	for name, register := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			network := memhttp.New()
			release := make(chan struct{})

			register(network, "slow.test", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
			t.Cleanup(func() { close(release) })

			ctx, cancel := context.WithCancel(t.Context())
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://slow.test/", http.NoBody)
			require.NoError(t, err)

			go func() {
				<-network.Reached(1)
				cancel()
			}()

			resp, err := (&http.Client{Transport: network}).Do(req)
			if err == nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = resp.Body.Close()
			}

			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

// An answer carries a Date, as a real server sends one: the one that the handler set stays.
func TestNet_RoundTrip_dateHeader(t *testing.T) {
	t.Parallel()

	handlerDate := time.Date(2006, time.January, 2, 15, 4, 5, 0, time.UTC)

	tests := map[string]struct {
		handler  http.HandlerFunc
		wantDate time.Time
	}{
		"the handler sets none": {handler: func(http.ResponseWriter, *http.Request) {}, wantDate: clock.Now()},
		"the handler sets one": {
			handler: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Date", handlerDate.Format(http.TimeFormat))
			},
			wantDate: handlerDate,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			network := memhttp.New()
			network.Handle("api.test", tt.handler)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.test/", http.NoBody)
			require.NoError(t, err)

			resp, err := network.RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			got, err := http.ParseTime(resp.Header.Get("Date"))
			require.NoError(t, err)
			assert.WithinDuration(t, tt.wantDate, got, time.Minute)
		})
	}
}

// HandleStream returns response headers on Flush before the handler exits, so a client reads streamed chunks while the
// handler keeps running until the request context ends.
func TestNet_HandleStream_FlushedChunks(t *testing.T) {
	t.Parallel()

	network := memhttp.New()
	gate := make(chan struct{})

	network.HandleStream("stream.test", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)

		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("one\n"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		select {
		case <-gate:
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte("two\n"))
		case <-r.Context().Done():
		}
	}))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://stream.test/", http.NoBody)
	require.NoError(t, err)

	resp, err := (&http.Client{Transport: network}).Do(req)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	buf := make([]byte, 4)
	n, err := io.ReadFull(resp.Body, buf)
	require.NoError(t, err)
	assert.Equal(t, "one\n", string(buf[:n]))

	close(gate)

	rest, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "two\n", string(rest))
	require.NoError(t, resp.Body.Close())
}

// Closing the response body early makes a later Write of the handler fail with an error.
func TestNet_HandleStream_WriteAfterEarlyClose(t *testing.T) {
	t.Parallel()

	// closing the response body early makes a subsequent Write on the handler fail with an error
	writeErr := make(chan error, 1)
	closedReady := make(chan struct{})
	errNetwork := memhttp.New()

	errNetwork.HandleStream("early.test", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(0)
		<-closedReady

		_, werr := w.Write([]byte("late"))
		writeErr <- werr
	}))

	ereq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://early.test/", http.NoBody)
	require.NoError(t, err)

	eresp, err := (&http.Client{Transport: errNetwork}).Do(ereq)
	require.NoError(t, err)
	require.NoError(t, eresp.Body.Close())
	close(closedReady)
	require.Error(t, <-writeErr)
}

// The body of a streamed response ends with the error of the context when the context ends, as the body of a real
// connection does, also when the handler does not watch its context: a client does not mistake a cancel for the end of
// the stream.
func TestNet_HandleStream_BodyEndsWithTheContext(t *testing.T) {
	t.Parallel()

	tests := map[string]http.Handler{
		"a handler that watches its context": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = http.NewResponseController(w).Flush()

			<-r.Context().Done()
		}),
		"a handler that ignores its context": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = http.NewResponseController(w).Flush()

			select {}
		}),
	}

	for name, handler := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			network := memhttp.New()
			network.HandleStream("s.test", handler)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://s.test/", http.NoBody)
			require.NoError(t, err)

			resp, err := (&http.Client{Transport: network}).Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			cancel()

			_, err = io.ReadAll(resp.Body)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}
