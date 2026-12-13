package memhttp_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

func TestNet_RoundTrip(t *testing.T) {
	t.Parallel()

	network := memhttp.New()
	network.Handle("api.test", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)

		w.WriteHeader(http.StatusAccepted)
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
		_ = resp.Body.Close()
	}

	require.ErrorIs(t, err, memhttp.ErrNoHost)
	assert.True(t, body.closed.Load())
}

var errClosedTwice = errors.New("body closed twice")

type closeCounter struct {
	io.Reader

	closed atomic.Bool
}

func (c *closeCounter) Close() error {
	if c.closed.Swap(true) {
		return errClosedTwice
	}

	return nil
}

func TestNet_RoundTrip_contextEnds(t *testing.T) {
	t.Parallel()

	network := memhttp.New()
	release := make(chan struct{})

	network.Handle("slow.test", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(func() { close(release) })

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://slow.test/", http.NoBody)
	require.NoError(t, err)

	go func() {
		<-network.Reached(1)
		cancel()
	}()

	resp, err := (&http.Client{Transport: network}).Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}

	require.ErrorIs(t, err, context.Canceled)
}
