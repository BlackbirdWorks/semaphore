package s3exporterv2_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/s3exporterv2"
	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	testBucket    = "test"
	flagVariation = "^/flag-variation-"
	testRegion    = "eu-west-1"
	keyID         = "AKIDTEST"
	chainRegion   = "from-the-chain"
	chainKeyID    = "AKIDCHAIN"
)

var credentialScope = regexp.MustCompile(`Credential=([^/]+)/[^/]+/([^/]+)/`)

// upload is what the fake S3 endpoint saw of one request.
type upload struct {
	method string
	path   string
	body   string
	keyID  string
	region string
}

// fakeS3 is an S3 endpoint that accepts every upload, and keeps the requests.
type fakeS3 struct {
	url     string
	uploads []upload
	mu      sync.Mutex
}

func newFakeS3(tb testing.TB, status int) *fakeS3 {
	tb.Helper()

	fake := &fakeS3{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(tb, err)

		got := upload{method: r.Method, path: r.URL.Path, body: string(body)}
		if match := credentialScope.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
			got.keyID, got.region = match[1], match[2]
		}

		fake.mu.Lock()
		fake.uploads = append(fake.uploads, got)
		fake.mu.Unlock()

		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(status)
	}))
	tb.Cleanup(srv.Close)

	fake.url = srv.URL

	return fake
}

func (f *fakeS3) all() []upload {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]upload(nil), f.uploads...)
}

// connection is the configuration of a connection that points at the fake endpoint.
func connection(fake *fakeS3) *aws.Config {
	return &aws.Config{
		Region:       testRegion,
		BaseEndpoint: aws.String(fake.url),
		Credentials:  credentials.NewStaticCredentialsProvider(keyID, "secret", ""),
	}
}

func feature() *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: fixtures.UserKeyAnonymous, UserKey: fixtures.UserKeyABCD,
		CreationDate: 1617970547, Key: fixtures.UserKeyRandom, Variation: fixtures.VariationDefault, Value: "YO",
		Default: false, Source: fixtures.SourceServer,
	}
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	exp := s3exporterv2.Exporter{}
	assert.True(t, exp.IsBulk(), "DeprecatedExporterV1 is a bulk exporter")
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	hostname, _ := os.Hostname()
	events := []exporter.ExportableEvent{feature()}

	tests := []struct {
		wantFile     string
		wantName     string
		format       string
		s3Path       string
		filename     string
		csvTemplate  string
		wantErr      string
		name         string
		bucket       string
		events       []exporter.ExportableEvent
		status       int
		wantNoUpload bool
		noEndpoint   bool
		nilCtx       bool
	}{
		{
			name: "all default", bucket: testBucket, events: events, wantFile: fixtures.AllDefaultJSONPath,
			wantName: flagVariation + hostname + fixtures.JSONFileSuffixPattern,
		},
		{
			name: "all default with a nil context", bucket: testBucket, events: events, nilCtx: true,
			wantFile: fixtures.AllDefaultJSONPath, wantName: flagVariation + hostname + fixtures.JSONFileSuffixPattern,
		},
		{
			name: "with a path", bucket: testBucket, s3Path: "random/path", events: events,
			wantFile: fixtures.AllDefaultJSONPath,
			wantName: "^random/path/flag-variation-" + hostname + fixtures.JSONFileSuffixPattern,
		},
		{
			name: "all default CSV", bucket: testBucket, format: protocol.FormatCSV, events: events,
			wantFile: "./testdata/all_default.csv", wantName: flagVariation + hostname + "-[0-9]*\\.csv$",
		},
		{
			name:        "custom CSV",
			bucket:      testBucket,
			format:      protocol.FormatCSV,
			csvTemplate: "{{ .Kind}};{{ .ContextKind}}\n",
			events:      events,
			wantFile:    "./testdata/custom_csv_format.csv",
			wantName:    flagVariation + hostname + "-[0-9]*\\.csv$",
		},
		{
			name: "custom file name", bucket: testBucket, format: "json", filename: "{{ .Format}}-test-{{ .Timestamp}}",
			events: events, wantFile: fixtures.AllDefaultJSONPath, wantName: "^/json-test-[0-9]*$",
		},
		{
			name: "an unknown format is the extension of the file", bucket: testBucket, format: "xxx", events: events,
			wantFile: fixtures.AllDefaultJSONPath, wantName: flagVariation + hostname + "-[0-9]*\\.xxx$",
		},
		{
			name: "the endpoint refuses the upload", bucket: testBucket, events: events, status: http.StatusForbidden,
			wantErr: "upload export file to S3",
		},
		{
			name: "an invalid file name template", bucket: testBucket, filename: "{{ .InvalidField}}", events: events,
			wantErr: "export events to temp file for S3", wantNoUpload: true,
		},
		{
			name:         "an invalid CSV template",
			bucket:       testBucket,
			format:       protocol.FormatCSV,
			csvTemplate:  "{{ .Foo}}",
			events:       events,
			wantErr:      "export events to temp file for S3",
			wantNoUpload: true,
		},
		{
			name: "no bucket", events: events, wantErr: "S3 exporter: Bucket is required", wantNoUpload: true,
		},
		{
			name:         "no region",
			bucket:       "empty",
			noEndpoint:   true,
			wantErr:      "resolve endpoint: endpoint rule error, Invalid region",
			wantNoUpload: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status := tt.status
			if status == 0 {
				status = http.StatusOK
			}

			fake := newFakeS3(t, status)
			cfg := connection(fake)

			if tt.noEndpoint {
				cfg = &aws.Config{}
			}

			exp := &s3exporterv2.Exporter{
				Bucket: tt.bucket, Format: tt.format, S3Path: tt.s3Path, Filename: tt.filename,
				CsvTemplate: tt.csvTemplate, AwsConfig: cfg,
			}

			ctx := t.Context()
			if tt.nilCtx {
				ctx = nil
			}

			var logs bytes.Buffer

			err := exp.Export(ctx, slog.New(slog.NewTextHandler(&logs, nil)), tt.events)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			got := fake.all()
			if tt.wantNoUpload {
				assert.Empty(t, got)

				return
			}

			if tt.wantErr != "" {
				assert.Len(t, got, 1, "the refused upload reached the endpoint")

				return
			}

			require.Len(t, got, 1)

			want, readErr := os.ReadFile(tt.wantFile)
			require.NoError(t, readErr)
			assert.Equal(t, string(want), got[0].body, "invalid file content")
			assert.Equal(t, http.MethodPut, got[0].method)
			assert.Regexp(t, tt.wantName, strings.TrimPrefix(got[0].path, "/"+tt.bucket+"/"), "invalid file name")
			assert.Equal(t, keyID, got[0].keyID)
			assert.Equal(t, testRegion, got[0].region)
			assert.Contains(
				t,
				logs.String(),
				"[S3Exporter] file uploaded.",
				"logged through the logger given to Export",
			)
		})
	}
}

// Export removes the temporary directory it creates. Not parallel: the directory comes from the TMPDIR of the process.
func TestExporter_Export_removesItsTempDir(t *testing.T) {
	fake := newFakeS3(t, http.StatusOK)
	tmp := t.TempDir()

	t.Setenv("TMPDIR", tmp)

	exp := &s3exporterv2.Exporter{Bucket: testBucket, AwsConfig: connection(fake)}
	require.NoError(t, exp.Export(t.Context(), slog.Default(), []exporter.ExportableEvent{feature()}))

	left, err := os.ReadDir(tmp)
	require.NoError(t, err)
	assert.Empty(t, left, "Export() must remove its temp directory (os.RemoveAll)")
}

// An exporter that is given a client uses it as it is, whatever the configuration says.
func TestExporter_Export_givenClient(t *testing.T) {
	t.Parallel()

	fake := newFakeS3(t, http.StatusOK)
	client := s3.NewFromConfig(*connection(fake))

	tests := []struct {
		config *aws.Config
		name   string
	}{
		{name: "a client alone"},
		{name: "a client wins over a configuration", config: &aws.Config{Region: "ignored"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &s3exporterv2.Exporter{
				Bucket:    testBucket,
				Format:    protocol.FormatJSON,
				S3Client:  client,
				AwsConfig: tt.config,
			}
			require.NoError(t, exp.Export(t.Context(), slog.Default(), []exporter.ExportableEvent{feature()}))
		})
	}
}

// Several goroutines that export at the same time upload every file.
func TestExporter_Export_concurrent(t *testing.T) {
	t.Parallel()

	const goroutines = 10

	fake := newFakeS3(t, http.StatusOK)
	exp := &s3exporterv2.Exporter{Bucket: testBucket, AwsConfig: connection(fake)}

	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			assert.NoError(t, exp.Export(t.Context(), slog.Default(), []exporter.ExportableEvent{feature()}))
		})
	}

	wg.Wait()
	assert.Len(t, fake.all(), goroutines)
}

// Without a configuration the exporter loads the default AWS chain, and tries again at the next call when that
// failed. Not parallel: the chain reads the environment of the process.
func TestExporter_Export_defaultChain(t *testing.T) {
	fake := newFakeS3(t, http.StatusOK)

	t.Setenv("AWS_REGION", chainRegion)
	t.Setenv("AWS_ACCESS_KEY_ID", chainKeyID)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_ENDPOINT_URL", fake.url)
	t.Setenv("AWS_PROFILE", "profile-that-does-not-exist")

	exp := &s3exporterv2.Exporter{Bucket: testBucket}
	events := []exporter.ExportableEvent{feature()}

	require.ErrorContains(t, exp.Export(t.Context(), slog.Default(), events), "impossible to init S3 exporter")
	assert.Empty(t, fake.all())

	t.Setenv("AWS_PROFILE", "")
	require.NoError(t, exp.Export(t.Context(), slog.Default(), events))

	got := fake.all()
	require.Len(t, got, 1)
	assert.Equal(t, chainKeyID, got[0].keyID)
	assert.Equal(t, chainRegion, got[0].region)
}

// A configuration that is given is used as it is: the default chain is never loaded. Not parallel: environment.
func TestExporter_Export_givenConfigurationSkipsTheChain(t *testing.T) {
	fake := newFakeS3(t, http.StatusOK)

	t.Setenv("AWS_PROFILE", "profile-that-does-not-exist")

	exp := &s3exporterv2.Exporter{Bucket: testBucket, AwsConfig: connection(fake)}
	require.NoError(t, exp.Export(t.Context(), slog.Default(), []exporter.ExportableEvent{feature()}))
	assert.Len(t, fake.all(), 1)
}

// Export reports a temporary directory it cannot create. Not parallel: environment.
func TestExporter_Export_noTempDir(t *testing.T) {
	fake := newFakeS3(t, http.StatusOK)

	t.Setenv("TMPDIR", "/does/not/exist")

	exp := &s3exporterv2.Exporter{Bucket: testBucket, AwsConfig: connection(fake)}
	require.ErrorContains(t, exp.Export(t.Context(), slog.Default(), []exporter.ExportableEvent{feature()}),
		"create temp dir for S3 export")
	assert.Empty(t, fake.all())
}
