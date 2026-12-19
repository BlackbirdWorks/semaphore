package gcstorageretriever_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/retriever/gcstorageretriever"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// counting counts the requests that reach the storage service.
type counting struct {
	base http.RoundTripper
	n    *atomic.Int64
}

func (c counting) RoundTrip(req *http.Request) (*http.Response, error) {
	c.n.Add(1)

	got, err := c.base.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	return got, nil
}

// A read of an object is one request, whether the retriever holds the object or not, and it always answers the content
// the bucket holds now.
func TestRetriever_RequestsAndContent(t *testing.T) {
	t.Parallel()

	mocked := testhelpers.NewMockedGCS(t)
	mocked.WithFiles(t, bucket, map[string]string{fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile})

	var requests atomic.Int64

	retriever := &gcstorageretriever.Retriever{
		Bucket: bucket, Object: fixtures.FlagConfigFile,
		Options: []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithHTTPClient(&http.Client{
				Transport: counting{base: mocked.Server.HTTPClient().Transport, n: &requests},
			}),
		},
	}

	first, err := os.ReadFile(fixtures.FlagConfigYAMLPath)
	require.NoError(t, err)

	// the same size, another content
	second := bytes.Clone(first)
	second[0] ^= 0x01

	steps := []struct {
		name   string
		change []byte
		want   []byte
	}{
		{name: "the first read", want: first},
		{name: "the object did not change", want: first},
		{name: "the object did not change, again", want: first},
		{name: "the object changed to a content of the same size", change: second, want: second},
		{name: "and did not change after that", want: second},
	}

	for _, step := range steps {
		if step.change != nil {
			mocked.Server.CreateObject(fakestorage.Object{
				BucketName: bucket, Name: fixtures.FlagConfigFile, Content: step.change,
				Md5Hash: testhelpers.EncodedMd5Hash(step.change),
			})
		}

		before := requests.Load()

		got, retrieveErr := retriever.Retrieve(context.Background())
		require.NoError(t, retrieveErr, step.name)
		assert.Equal(t, string(step.want), string(got), step.name)
		assert.Equal(t, int64(1), requests.Load()-before, "%s: one request", step.name)
	}
}

// An object that is gone is an error, never the content held before; a context that ended is an error too.
func TestRetriever_ObjectGoneAfterARead(t *testing.T) {
	t.Parallel()

	mocked := testhelpers.NewMockedGCS(t)
	mocked.WithFiles(t, bucket, map[string]string{fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile})

	retriever := &gcstorageretriever.Retriever{
		Bucket: bucket, Object: fixtures.FlagConfigFile,
		Options: []option.ClientOption{
			option.WithoutAuthentication(), option.WithHTTPClient(mocked.Server.HTTPClient()),
		},
	}

	_, err := retriever.Retrieve(context.Background())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = retriever.Retrieve(ctx)
	require.Error(t, err, "a context that ended")

	gone := mocked.Server.Client().Bucket(bucket).Object(fixtures.FlagConfigFile)
	require.NoError(t, gone.Delete(context.Background()))

	got, err := retriever.Retrieve(context.Background())
	require.Error(t, err)
	assert.Nil(t, got)
}

// What a caller does to the bytes it gets never reaches the next read: not the first answer, and not the answer of a
// "not modified" read.
func TestRetriever_TheCallerOwnsTheBytes(t *testing.T) {
	t.Parallel()

	mocked := testhelpers.NewMockedGCS(t)
	mocked.WithFiles(t, bucket, map[string]string{fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile})

	retriever := &gcstorageretriever.Retriever{
		Bucket: bucket, Object: fixtures.FlagConfigFile,
		Options: []option.ClientOption{
			option.WithoutAuthentication(), option.WithHTTPClient(mocked.Server.HTTPClient()),
		},
	}

	want, err := os.ReadFile(fixtures.FlagConfigYAMLPath)
	require.NoError(t, err)

	for _, step := range []string{"the first read", "a not modified read", "another not modified read"} {
		got, retrieveErr := retriever.Retrieve(context.Background())
		require.NoError(t, retrieveErr, step)
		require.Equal(t, string(want), string(got), step)

		clear(got) // the caller writes into what it got
	}
}
