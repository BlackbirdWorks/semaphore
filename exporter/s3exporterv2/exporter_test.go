package s3exporterv2_test

import (
	"bytes"
	"context"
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
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	testBucket    = "test"
	flagVariation = "^flag-variation-"
	testRegion    = "eu-west-1"
	keyID         = "AKIDTEST"
	chainRegion   = "from-the-chain"
	chainKeyID    = "AKIDCHAIN"
	envProfile    = "AWS_PROFILE"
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

// exportCase is a row of TestExporter_Export.
type exportCase struct {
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
	calls        int
	wantNoUpload bool
	noEndpoint   bool
	nilCtx       bool
	useClient    bool
	wrongConfig  bool
}

// environment is a row of TestExporter_Export_Environment: the process environment before the call, then the one
// before a second call. "{url}" stands for the address of the fake endpoint and "{tmp}" for a new empty directory.
type environment struct {
	env         map[string]string
	thenEnv     map[string]string
	name        string
	wantErr     string
	wantKeyID   string
	wantRegion  string
	wantUploads int
	noConfig    bool
	wantTmpFree bool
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
		Version:  "",
		Metadata: nil,
	}
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	exp := s3exporterv2.Exporter{}
	assert.True(t, exp.IsBulk(), "the exporter is a bulk exporter")
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	for _, tt := range exportCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runExportCase(t, &tt)
		})
	}
}

func exportCases() []exportCase {
	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()
	events := []exporter.ExportableEvent{feature()}

	return []exportCase{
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
			name: "a given client", bucket: testBucket, events: events, useClient: true,
			wantFile: fixtures.AllDefaultJSONPath, wantName: flagVariation + hostname + fixtures.JSONFileSuffixPattern,
		},
		{
			name: "a given client wins over a configuration", bucket: testBucket, events: events, useClient: true,
			wrongConfig: true, wantFile: fixtures.AllDefaultJSONPath,
			wantName: flagVariation + hostname + fixtures.JSONFileSuffixPattern,
		},
		{
			name: "ten goroutines export at the same time", bucket: testBucket, events: events, calls: 10,
			wantFile: fixtures.AllDefaultJSONPath, wantName: flagVariation + hostname + fixtures.JSONFileSuffixPattern,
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
			events: events, wantFile: fixtures.AllDefaultJSONPath, wantName: "^json-test-[0-9]*$",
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
}

// runExportCase exports the events of the row, from one goroutine or several, and checks the errors and the uploads.
func runExportCase(t *testing.T, tt *exportCase) {
	t.Helper()

	status := tt.status
	if status == 0 {
		status = http.StatusOK
	}

	fake := newFakeS3(t, status)
	exp := exporterOf(tt, fake)

	ctx := t.Context()
	if tt.nilCtx {
		ctx = nil
	}

	calls := max(tt.calls, 1)
	logs := make([]bytes.Buffer, calls)
	errs := make([]error, calls)

	var wg sync.WaitGroup

	for i := range calls {
		wg.Go(func() {
			errs[i] = exp.Export(withLogger(ctx, &logs[i]), tt.events)
		})
	}

	wg.Wait()

	for _, err := range errs {
		if tt.wantErr != "" {
			require.ErrorContains(t, err, tt.wantErr)
		} else {
			require.NoError(t, err)
		}
	}

	assertUploads(t, tt, fake.all(), logs)
}

// exporterOf builds the exporter of the row against the fake endpoint.
func exporterOf(tt *exportCase, fake *fakeS3) *s3exporterv2.Exporter {
	cfg := connection(fake)

	if tt.noEndpoint {
		cfg = &aws.Config{}
	}

	exp := &s3exporterv2.Exporter{
		Bucket: tt.bucket, Format: tt.format, S3Path: tt.s3Path, Filename: tt.filename,
		CsvTemplate: tt.csvTemplate, AwsConfig: cfg,
	}

	if tt.useClient {
		exp.S3Client = s3.NewFromConfig(*connection(fake))
		exp.AwsConfig = nil

		if tt.wrongConfig {
			exp.AwsConfig = &aws.Config{Region: "ignored"}
		}
	}

	return exp
}

// assertUploads checks what reached the endpoint against the row.
func assertUploads(t *testing.T, tt *exportCase, got []upload, logs []bytes.Buffer) {
	t.Helper()

	if tt.wantNoUpload {
		assert.Empty(t, got)

		return
	}

	if tt.wantErr != "" {
		assert.Len(t, got, 1, "the refused upload reached the endpoint")

		return
	}

	require.Len(t, got, max(tt.calls, 1))

	want, readErr := os.ReadFile(tt.wantFile)
	require.NoError(t, readErr)

	for i, one := range got {
		assert.Equal(t, string(want), one.body, "invalid file content")
		assert.Equal(t, http.MethodPut, one.method)
		assert.Regexp(t, tt.wantName, strings.TrimPrefix(one.path, "/"+tt.bucket+"/"), "invalid file name")
		assert.Equal(t, keyID, one.keyID)
		assert.Equal(t, testRegion, one.region)

		assertUploadLogged(t, tt.nilCtx, logs[i].String())
	}
}

// Export reads the process environment (the temporary directory, the default AWS chain). Not parallel: the rows
// set environment variables.
func TestExporter_Export_Environment(t *testing.T) {
	tests := []environment{
		{
			name: "the temporary directory is removed", env: map[string]string{"TMPDIR": "{tmp}"},
			wantUploads: 1, wantKeyID: keyID, wantRegion: testRegion, wantTmpFree: true,
		},
		{
			name: "a temporary directory that cannot be created", env: map[string]string{"TMPDIR": "/does/not/exist"},
			wantErr: "create temp dir for S3 export",
		},
		{
			name: "a given configuration skips the default chain",
			env:  map[string]string{envProfile: "profile-that-does-not-exist"}, wantUploads: 1,
			wantKeyID: keyID, wantRegion: testRegion,
		},
		{
			name: "the default chain is loaded again at the next call after a failure", noConfig: true,
			env: map[string]string{
				"AWS_REGION": chainRegion, "AWS_ACCESS_KEY_ID": chainKeyID, "AWS_SECRET_ACCESS_KEY": "secret",
				"AWS_ENDPOINT_URL": "{url}", envProfile: "profile-that-does-not-exist",
			},
			thenEnv: map[string]string{envProfile: ""}, wantErr: "impossible to init S3 exporter",
			wantUploads: 1, wantKeyID: chainKeyID, wantRegion: chainRegion,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeS3(t, http.StatusOK)
			tmp := t.TempDir()
			expand := func(value string) string {
				return strings.NewReplacer("{url}", fake.url, "{tmp}", tmp).Replace(value)
			}

			for key, value := range tt.env {
				t.Setenv(key, expand(value))
			}

			exp := &s3exporterv2.Exporter{Bucket: testBucket}
			if !tt.noConfig {
				exp.AwsConfig = connection(fake)
			}

			events := []exporter.ExportableEvent{feature()}
			err := exp.Export(logctx.With(t.Context(), slog.Default()), events)

			assertFirstExport(t, tt.wantErr, err, fake)

			if tt.thenEnv != nil {
				for key, value := range tt.thenEnv {
					t.Setenv(key, expand(value))
				}

				require.NoError(t, exp.Export(logctx.With(t.Context(), slog.Default()), events))
			}

			assertEnvironmentUploads(t, &tt, fake, tmp)
		})
	}
}

// assertFirstExport checks the error of the first export and that nothing was uploaded when it failed.
func assertFirstExport(t *testing.T, wantErr string, err error, fake *fakeS3) {
	t.Helper()

	if wantErr != "" {
		require.ErrorContains(t, err, wantErr)
		assert.Empty(t, fake.all())
	} else {
		require.NoError(t, err)
	}
}

// assertEnvironmentUploads checks the uploads of the row and, when it asks for it, that the temporary directory is
// empty again.
func assertEnvironmentUploads(t *testing.T, tt *environment, fake *fakeS3, tmp string) {
	t.Helper()

	got := fake.all()
	require.Len(t, got, tt.wantUploads)

	for _, one := range got {
		assert.Equal(t, tt.wantKeyID, one.keyID)
		assert.Equal(t, tt.wantRegion, one.region)
	}

	if tt.wantTmpFree {
		left, readErr := os.ReadDir(tmp)
		require.NoError(t, readErr)
		assert.Empty(t, left, "Export() must remove its temp directory (os.RemoveAll)")
	}
}

// withLogger returns ctx with a logger that writes to out; a nil context stays nil (it cannot carry a logger).
func withLogger(ctx context.Context, out io.Writer) context.Context {
	if ctx == nil {
		return nil
	}

	return logctx.With(ctx, slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})))
}

// assertUploadLogged checks that the upload was logged through the logger in the context of Export, which a nil
// context cannot carry: its line goes to the default logger.
func assertUploadLogged(t *testing.T, nilCtx bool, logged string) {
	t.Helper()

	if nilCtx {
		assert.Empty(t, logged)

		return
	}

	assert.Contains(t, logged, "[S3Exporter] file uploaded.")
}

func TestExporter_RequestChecksumCalculation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		calc         aws.RequestChecksumCalculation
		wantChecksum bool
	}{
		{
			name:         "when required does not force x-amz-checksum-crc32",
			calc:         aws.RequestChecksumCalculationWhenRequired,
			wantChecksum: false,
		},
		{
			name:         "when supported sends x-amz-checksum-crc32",
			calc:         aws.RequestChecksumCalculationWhenSupported,
			wantChecksum: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu     sync.Mutex
				sawCRC bool
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				if r.Header.Get("X-Amz-Checksum-Crc32") != "" {
					sawCRC = true
				}
				mu.Unlock()

				w.Header().Set("ETag", `"etag"`)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(srv.Close)

			client := s3.NewFromConfig(aws.Config{
				Region:                     testRegion,
				BaseEndpoint:               aws.String(srv.URL),
				Credentials:                credentials.NewStaticCredentialsProvider(keyID, "secret", ""),
				RequestChecksumCalculation: tt.calc,
			})

			exp := &s3exporterv2.Exporter{Bucket: testBucket, S3Client: client}
			err := exp.Export(logctx.With(t.Context(), slog.Default()), []exporter.ExportableEvent{feature()})
			require.NoError(t, err)

			mu.Lock()
			got := sawCRC
			mu.Unlock()

			assert.Equal(t, tt.wantChecksum, got)
		})
	}
}
