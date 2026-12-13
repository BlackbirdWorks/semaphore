package memhttp_test

import (
	"context"
	"io"
	"net/http"
	"strings"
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

	resp, err := client.Post("https://api.test/x?y=1", "text/plain", strings.NewReader("hi"))
	require.NoError(t, err)

	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	assert.Equal(t, "POST /x?y=1 hi", string(got))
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

	_, err = (&http.Client{Transport: memhttp.New()}).Do(req)
	require.ErrorIs(t, err, memhttp.ErrNoHost)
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

	_, err = (&http.Client{Transport: network}).Do(req)
	require.ErrorIs(t, err, context.Canceled)
}
