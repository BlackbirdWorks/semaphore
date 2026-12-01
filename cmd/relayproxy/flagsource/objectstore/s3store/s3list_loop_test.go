package s3store_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/s3store"
)

type fixedProvider struct{ client *s3.Client }

func (f fixedProvider) S3(context.Context, string) (*s3.Client, error) { return f.client, nil }

// A listing that answers with the token it was given ends with a failure of the store, not with the timeout of the
// pass.
func TestS3Store_List_RepeatedToken(t *testing.T) {
	t.Parallel()

	var requests int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++

		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><ListBucketResult><IsTruncated>true</IsTruncated>` +
			`<NextContinuationToken>same</NextContinuationToken></ListBucketResult>`))
	}))
	t.Cleanup(srv.Close)

	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(srv.URL), Region: "us-east-1", UsePathStyle: true,
		Credentials:      credentials.NewStaticCredentialsProvider("a", "b", ""),
		RetryMaxAttempts: 1,
	})

	store := s3store.New(fixedProvider{client: client}, "src", "bucket")

	first, err := store.List(t.Context(), objectstore.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Equal(t, "same", first.Next)

	_, err = store.List(t.Context(), objectstore.ListRequest{Limit: 10, Token: first.Next})
	require.ErrorIs(t, err, s3store.ErrListLoop)

	fetch := &objectstore.FetchError{}
	require.ErrorAs(t, err, &fetch)
	assert.True(t, fetch.Retryable)
	assert.LessOrEqual(t, requests, 3)
}
