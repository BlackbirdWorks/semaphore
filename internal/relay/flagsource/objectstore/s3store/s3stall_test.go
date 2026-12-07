package s3store_test

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
)

// stallBody sends the first bytes and then blocks until the request context ends, as a half-open connection does.
type stallBody struct {
	done <-chan struct{}
	err  func() error
	sent bool
}

func (b *stallBody) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true

		return copy(p, "hello"), nil
	}

	<-b.done

	return 0, b.err()
}

func (*stallBody) Close() error { return nil }

type stallTransport struct{}

func (stallTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	header := http.Header{etagHeader: {s3ETag}, "Content-Length": {strconv.Itoa(100)}}

	return &http.Response{
		StatusCode: http.StatusOK, Status: "200 OK", Header: header, Request: req,
		Body: &stallBody{done: req.Context().Done(), err: req.Context().Err}, ContentLength: 100,
	}, nil
}

// A body that stalls after the headers does not hold Get for ever: the request timeout covers the body, and the
// failure is a retryable one of the source.
func TestS3Store_Get_StalledBodyEndsAtTheRequestTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fac := connection.New(connection.WithRoundTripper(stallTransport{}))
		require.NoError(t, fac.Set(s3Conn, s3Spec()))

		_, err := s3store.New(fac, s3Conn, s3Bucket).
			Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: 1000})

		var fetchErr *objectstore.FetchError

		require.ErrorAs(t, err, &fetchErr)
		assert.True(t, fetchErr.Retryable)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
