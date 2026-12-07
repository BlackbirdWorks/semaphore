package s3exporterv2_test

import (
	"bytes"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/s3exporterv2"
)

// The key of the object is the configured directory and the file name, joined by one slash: no leading slash, no empty
// directory, and the address of the bucket never reaches the log.
func TestExporter_Export_ObjectKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		s3Path        string
		wantKeyPrefix string
	}{
		{name: "no path", s3Path: "", wantKeyPrefix: ""},
		{name: "a directory", s3Path: "a", wantKeyPrefix: "a/"},
		{name: "a trailing slash", s3Path: "a/", wantKeyPrefix: "a/"},
		{name: "a leading slash", s3Path: "/a", wantKeyPrefix: "a/"},
		{name: "both slashes and a subdirectory", s3Path: "/a/b/", wantKeyPrefix: "a/b/"},
		{name: "only slashes", s3Path: "//", wantKeyPrefix: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeS3(t, 200)
			exp := &s3exporterv2.Exporter{
				Bucket: testBucket, Format: "JSON", S3Path: tt.s3Path, AwsConfig: connection(fake),
			}

			var logs bytes.Buffer

			err := exp.Export(withLogger(t.Context(), &logs), []exporter.ExportableEvent{feature()})
			require.NoError(t, err)

			got := fake.all()
			require.Len(t, got, 1)

			key := strings.TrimPrefix(got[0].path, "/"+testBucket+"/")
			assert.True(t, strings.HasPrefix(key, tt.wantKeyPrefix+"flag-variation-"), "key %q", key)
			assert.NotContains(t, key, "//")
			assert.False(t, strings.HasPrefix(key, "/"))

			endpoint, parseErr := url.Parse(fake.url)
			require.NoError(t, parseErr)

			assert.NotContains(t, logs.String(), endpoint.Host, "the address of the bucket is not logged")
			assert.NotContains(t, logs.String(), "location")
		})
	}
}
