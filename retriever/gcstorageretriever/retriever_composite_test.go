package gcstorageretriever_test

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	retrieverport "github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/gcstorageretriever"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const bucket = "composite-bucket"

// noChecksum removes the md5Hash of the object attributes: a composite object has none.
type noChecksum struct{ base http.RoundTripper }

func (n noChecksum) RoundTrip(req *http.Request) (*http.Response, error) {
	got, err := n.base.RoundTrip(req)
	if err != nil {
		return got, fmt.Errorf("round trip: %w", err)
	}

	if req.URL.Query().Get("alt") == "media" || !strings.Contains(req.URL.Path, "/storage/v1/") {
		return got, nil
	}

	body, readErr := io.ReadAll(got.Body)
	_ = got.Body.Close()

	if readErr != nil {
		return nil, fmt.Errorf("read attributes: %w", readErr)
	}

	var doc map[string]any
	if jsonv2.Unmarshal(body, &doc, jsonkit.Lenient()) == nil {
		delete(doc, "md5Hash")

		body, err = jsonv2.Marshal(doc, jsonkit.Wire())
		if err != nil {
			return nil, fmt.Errorf("marshal attributes: %w", err)
		}
	}

	got.Body = io.NopCloser(bytes.NewReader(body))
	got.ContentLength = int64(len(body))
	got.Header.Del("Content-Length")

	return got, nil
}

func TestRetriever_CompositeObjectWithoutChecksum(t *testing.T) {
	t.Parallel()

	mocked := testhelpers.NewMockedGCS(t)
	mocked.WithFiles(t, bucket, map[string]string{fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile})

	retriever := &gcstorageretriever.Retriever{
		Bucket: bucket, Object: fixtures.FlagConfigFile,
		Options: []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithHTTPClient(&http.Client{Transport: noChecksum{base: mocked.Server.HTTPClient().Transport}}),
		},
	}

	for range 2 {
		got, err := retriever.Retrieve(context.Background())
		require.NoError(t, err)
		assert.NotEmpty(t, got, "an object without checksum must be read, not served from an empty cache")
	}
}

func TestRetriever_ShutdownThenRetrieve(t *testing.T) {
	t.Parallel()

	mocked := testhelpers.NewMockedGCS(t)
	mocked.WithFiles(t, bucket, map[string]string{fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile})

	retriever := &gcstorageretriever.Retriever{
		Bucket: bucket, Object: fixtures.FlagConfigFile,
		Options: []option.ClientOption{
			option.WithoutAuthentication(), option.WithHTTPClient(mocked.Server.HTTPClient()),
		},
	}

	require.NoError(t, retriever.Shutdown(context.Background()), "a retriever never used shuts down")
	require.NoError(t, retriever.Init(context.Background(), nil))
	assert.Equal(t, retrieverport.RetrieverReady, retriever.Status())

	_, err := retriever.Retrieve(context.Background())
	require.NoError(t, err)
	require.NoError(t, retriever.Shutdown(context.Background()))

	_, err = retriever.Retrieve(context.Background())
	require.NoError(t, err, "a retriever opens a new client after Shutdown")
}

// The client is created once, in the first call: the end of that call does not break the next ones.
func TestRetriever_ClientOutlivesTheFirstCall(t *testing.T) {
	t.Parallel()

	mocked := testhelpers.NewMockedGCS(t)
	mocked.WithFiles(t, bucket, map[string]string{fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile})

	retriever := &gcstorageretriever.Retriever{
		Bucket: bucket, Object: fixtures.FlagConfigFile,
		Options: []option.ClientOption{
			option.WithoutAuthentication(), option.WithHTTPClient(mocked.Server.HTTPClient()),
		},
	}

	first, cancel := context.WithCancel(context.Background())

	got, err := retriever.Retrieve(first)
	require.NoError(t, err)

	cancel()

	again, err := retriever.Retrieve(context.Background())
	require.NoError(t, err, "the client made in a call that is over still works")
	assert.Equal(t, got, again)
}
