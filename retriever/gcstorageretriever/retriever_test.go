package gcstorageretriever_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/retriever/gcstorageretriever"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

var errBrokenBody = errors.New("the body broke")

// downloadFault leaves the requests for the attributes of an object alone, and refuses ("refuse") the download of
// its content, or breaks ("break") the body of the download after one byte.
type downloadFault struct {
	base http.RoundTripper
	mode string
}

// errReader fails every read: the connection of a download that broke.
type errReader struct{}

func TestRetriever_Retrieve(t *testing.T) {
	t.Parallel()

	bucketFiles := map[string]string{
		fixtures.FlagConfigYAMLPath: fixtures.FlagConfigFile,
	}

	bucketName := "flags"

	type fields struct {
		Bucket string
		Object string
	}

	type storageConfig struct {
		files        map[string]string
		updatedFiles map[string]string
		bucket       string
	}

	tests := []struct {
		name            string
		fields          fields
		storage         storageConfig
		want            string
		wantWhenUpdated string
		download        string
		wantErrContains string
		wantFromCache   bool
		wantUpdated     bool
		wantErr         bool
		setOptions      bool
		badCredentials  bool
	}{
		{
			name: "first bootstrap of cloud storage retriever",
			storage: storageConfig{
				bucket: bucketName,
				files:  bucketFiles,
			},
			fields: fields{
				Bucket: bucketName,
				Object: fixtures.FlagConfigFile,
			},
			want: fixtures.FlagConfigYAMLPath,
		},
		{
			name: "get content from cache",
			storage: storageConfig{
				bucket: bucketName,
				files:  bucketFiles,
			},
			fields: fields{
				Bucket: bucketName,
				Object: fixtures.FlagConfigFile,
			},
			want:          fixtures.FlagConfigYAMLPath,
			wantFromCache: true,
		},
		{
			name: "retriever update file when it changes in bucket",
			storage: storageConfig{
				bucket: bucketName,
				files:  bucketFiles,
				updatedFiles: map[string]string{
					"testdata/flag-config-updated.yaml": fixtures.FlagConfigFile,
				},
			},
			fields: fields{
				Bucket: bucketName,
				Object: fixtures.FlagConfigFile,
			},
			want:            fixtures.FlagConfigYAMLPath,
			wantWhenUpdated: "testdata/flag-config-updated.yaml",
			wantUpdated:     true,
		},
		{
			name: "object not found in bucket",
			storage: storageConfig{
				bucket: bucketName,
				files:  bucketFiles,
			},
			fields: fields{
				Bucket: bucketName,
				Object: "fake-flag-config.yaml",
			},
			wantErr: true,
		},
		{
			name: "options set after construction", setOptions: true,
			storage: storageConfig{bucket: bucketName, files: bucketFiles},
			fields:  fields{Bucket: bucketName, Object: fixtures.FlagConfigFile},
			want:    fixtures.FlagConfigYAMLPath,
		},
		{
			name: "a client that cannot be created", badCredentials: true,
			storage: storageConfig{bucket: bucketName, files: bucketFiles},
			fields:  fields{Bucket: bucketName, Object: fixtures.FlagConfigFile},
			wantErr: true, wantErrContains: "create GCS client",
		},
		{
			name: "a download that is refused", download: "refuse",
			storage: storageConfig{bucket: bucketName, files: bucketFiles},
			fields:  fields{Bucket: bucketName, Object: fixtures.FlagConfigFile},
			wantErr: true, wantErrContains: "open GCS object reader",
		},
		{
			name: "a download that breaks names the object and then the bucket", download: "break",
			storage: storageConfig{bucket: bucketName, files: bucketFiles},
			fields:  fields{Bucket: bucketName, Object: fixtures.FlagConfigFile},
			wantErr: true, wantErrContains: "unable to read from GCP Object " + fixtures.FlagConfigFile +
				" in Bucket " + bucketName + ",",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockedStorage := testhelpers.NewMockedGCS(t)
			mockedStorage.WithFiles(t, tt.storage.bucket, tt.storage.files)

			options := []option.ClientOption{
				option.WithoutAuthentication(),
				option.WithHTTPClient(&http.Client{Transport: downloadFault{
					base: mockedStorage.Server.HTTPClient().Transport, mode: tt.download,
				}}),
			}
			if tt.badCredentials {
				options = []option.ClientOption{
					option.WithAuthCredentialsFile(option.ServiceAccount, "/does/not/exist.json"),
				}
			}

			retriever := &gcstorageretriever.Retriever{Bucket: tt.fields.Bucket, Object: tt.fields.Object}
			if tt.setOptions {
				retriever.SetOptions(options)
			} else {
				retriever.Options = options
			}

			assertRetrieve := func(want string) {
				assertRetrieved(t, retriever, tt.wantErr, tt.wantErrContains, want)
			}

			assertRetrieve(tt.want)

			if tt.wantFromCache {
				assertRetrieve(tt.want)
			}

			if tt.wantUpdated {
				mockedStorage.WithFiles(t, tt.storage.bucket, tt.storage.updatedFiles)
				assertRetrieve(tt.wantWhenUpdated)
			}
		})
	}
}

// assertRetrieved retrieves from the retriever and checks the error, and the content against the file want.
func assertRetrieved(
	t *testing.T,
	retriever *gcstorageretriever.Retriever,
	wantErr bool,
	wantErrContains, want string,
) {
	t.Helper()

	gotContent, err := retriever.Retrieve(context.Background())
	assert.Equal(t, wantErr, err != nil, "retrieve() error = %v, wantErr %v", err, wantErr)

	if wantErrContains != "" {
		require.ErrorContains(t, err, wantErrContains)
	}

	if err == nil {
		wantContent, readFileErr := os.ReadFile(want)
		require.NoError(t, readFileErr)

		assert.Equal(t, wantContent, gotContent, "retrieve() got = %v, want %v", gotContent, wantContent)
	}
}

func (d downloadFault) RoundTrip(req *http.Request) (*http.Response, error) {
	isDownload := req.URL.Query().Get("alt") == "media" || !strings.Contains(req.URL.Path, "/storage/v1/")
	if isDownload && d.mode == "refuse" {
		return &http.Response{
			StatusCode: http.StatusForbidden, Status: "403 Forbidden", Header: http.Header{},
			Body: io.NopCloser(strings.NewReader("forbidden")), Request: req,
		}, nil
	}

	got, err := d.base.RoundTrip(req)
	if err != nil {
		return got, fmt.Errorf("round trip: %w", err)
	}

	if isDownload && d.mode == "break" {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = got.Body.Close()
		got.Body = io.NopCloser(io.MultiReader(strings.NewReader("x"), errReader{}))
		got.ContentLength = -1
		got.Header.Del("Content-Length")
		got.Header.Del("X-Goog-Hash")
	}

	return got, nil
}

func (errReader) Read([]byte) (int, error) { return 0, errBrokenBody }
