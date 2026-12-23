package bitbucketretriever_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever/bitbucketretriever"
)

// closeTracker is a response body that tells what was left of it when it was closed.
type closeTracker struct {
	*strings.Reader

	leftAtClose int
}

type trackerClient struct{ body *closeTracker }

func (b *closeTracker) Close() error {
	b.leftAtClose = b.Len()

	return nil
}

func (c trackerClient) Do(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusInternalServerError, Header: http.Header{}, Body: c.body}, nil
}

// A response with an error status is read to its end before it is closed, so that the connection can be used again.
func TestRetriever_DrainsTheBodyOfAnErrorStatus(t *testing.T) {
	t.Parallel()

	body := &closeTracker{Reader: strings.NewReader(strings.Repeat("x", 4096)), leftAtClose: -1}
	r := &bitbucketretriever.Retriever{RepositorySlug: "ws/repo", Branch: mainBranch, FilePath: flagsFile}
	r.SetHTTPClient(trackerClient{body})

	_, err := r.Retrieve(t.Context())
	require.Error(t, err)
	assert.Zero(t, body.leftAtClose)
}
