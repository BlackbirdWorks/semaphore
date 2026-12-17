package shared_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever/shared"
)

// closeTracker is a response body that tells what was left of it when it was closed.
type closeTracker struct {
	*strings.Reader

	leftAtClose int
	closed      bool
}

func (b *closeTracker) Close() error {
	b.leftAtClose = b.Len()
	b.closed = true

	return nil
}

type trackerClient struct{ body *closeTracker }

func (c trackerClient) Do(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusInternalServerError, Body: c.body}, nil
}

// A response with an error status is read to its end before it is closed, so that the connection can be used again.
func TestFetch_DrainsTheBodyOfAnErrorStatus(t *testing.T) {
	t.Parallel()

	body := &closeTracker{Reader: strings.NewReader(strings.Repeat("x", 4096))}

	_, err := shared.Fetch(context.Background(), &shared.Request{
		URL: "http://example.invalid/flags", Client: trackerClient{body},
	})
	require.Error(t, err)
	assert.True(t, body.closed)
	assert.Zero(t, body.leftAtClose)
	assert.Equal(t, 0, body.Len())
}
