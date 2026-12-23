package azureexporter_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/azureexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// formatCSV is the format of the file that the exporter writes in csv.
const formatCSV = "csv"

// blobSink is the Put Blob endpoint of the Blob service, in memory: it keeps what was uploaded and can refuse.
type blobSink struct {
	blobs  map[string]string
	refuse int
	mu     sync.Mutex
}

func (s *blobSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	//nolint:errcheck // best-effort body read/copy in test fake
	body, _ := io.ReadAll(r.Body)

	if s.refuse != 0 {
		w.Header().Set("X-Ms-Error-Code", "AuthorizationFailure")
		w.WriteHeader(s.refuse)

		return
	}

	s.mu.Lock()
	s.blobs[strings.TrimPrefix(r.URL.Path, "/"+cloudfake.AzureAccount+"/")] = string(body)
	s.mu.Unlock()

	w.Header().Set("ETag", `"0x1"`)
	w.Header().Set("Last-Modified", "Fri, 02 Jan 2026 03:04:05 GMT")
	w.WriteHeader(http.StatusCreated)
}

func oneEvent() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{
		&exporter.FeatureEvent{
			Kind: fixtures.KindFeature, ContextKind: fixtures.UserKeyAnonymous, UserKey: fixtures.UserKeyABCD,
			CreationDate: 1617970547, Key: fixtures.UserKeyRandom, Variation: fixtures.VariationDefault,
			Value: "YO", Default: false, Version: "", Source: "", Metadata: nil,
		},
	}
}

func TestExporter_ExportFake(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()

	tests := []struct {
		exporter      *azureexporter.Exporter
		name          string
		wantBlobName  string
		refuse        int
		wantBlobCount int
		wantErr       bool
		noAccount     bool
		noKey         bool
	}{
		{
			name:          "a json blob lands in the root of the container",
			exporter:      &azureexporter.Exporter{Container: "c1"},
			wantBlobName:  "^c1/flag-variation-" + hostname + "-[0-9]{25}\\.json$",
			wantBlobCount: 1,
		},
		{
			name:          "reserved container $web uploads cleanly",
			exporter:      &azureexporter.Exporter{Container: "$web"},
			wantBlobName:  "^\\$web/flag-variation-" + hostname + "-[0-9]{25}\\.json$",
			wantBlobCount: 1,
		},
		{
			name:          "a path is prepended to the blob name",
			exporter:      &azureexporter.Exporter{Container: "c1", Path: "random/path"},
			wantBlobName:  "^c1/random/path/flag-variation-" + hostname + "-[0-9]*\\.json$",
			wantBlobCount: 1,
		},
		{
			name:          "slashes around the path make no empty segment",
			exporter:      &azureexporter.Exporter{Container: "c1", Path: "/random/path/"},
			wantBlobName:  "^c1/random/path/flag-variation-" + hostname + "-[0-9]*\\.json$",
			wantBlobCount: 1,
		},
		{
			name:          "a path of slashes only is the root",
			exporter:      &azureexporter.Exporter{Container: "c1", Path: "//"},
			wantBlobName:  "^c1/flag-variation-" + hostname + "-[0-9]*\\.json$",
			wantBlobCount: 1,
		},
		{
			name:          "csv format gives a csv blob",
			exporter:      &azureexporter.Exporter{Container: "c1", Format: formatCSV},
			wantBlobName:  "^c1/flag-variation-" + hostname + "-[0-9]*\\.csv$",
			wantBlobCount: 1,
		},
		{
			name: "a filename template names the blob",
			exporter: &azureexporter.Exporter{
				Container: "c1",
				Filename:  "t-{{ .Timestamp}}-{{ .Hostname}}.{{ .Format}}",
			},
			wantBlobName:  "^c1/t-[0-9]*-" + hostname + "\\.json$",
			wantBlobCount: 1,
		},
		{
			name:      "an empty account name is refused before any request",
			exporter:  &azureexporter.Exporter{Container: "c1"},
			noAccount: true,
			wantErr:   true,
		},
		{
			name:     "an empty container is refused before any request",
			exporter: &azureexporter.Exporter{},
			wantErr:  true,
		},
		{
			name:     "a bad filename template uploads nothing",
			exporter: &azureexporter.Exporter{Container: "c1", Filename: "{{ .InvalidField}}"},
			wantErr:  true,
		},
		{
			name:     "a bad csv template uploads nothing",
			exporter: &azureexporter.Exporter{Container: "c1", Format: formatCSV, CsvTemplate: "{{ .Foo}}"},
			wantErr:  true,
		},
		{
			name:     "a refused upload is an error",
			exporter: &azureexporter.Exporter{Container: "c1"},
			refuse:   http.StatusForbidden,
			wantErr:  true,
		},
		{
			name:     "no key means the default credential, which the plain http fake refuses",
			exporter: &azureexporter.Exporter{Container: "c1"},
			noKey:    true,
			wantErr:  true,
		},
		{
			name:     "an account key that is not base64 is an error",
			exporter: &azureexporter.Exporter{Container: "c1", AccountKey: "%%%not-base64"},
			wantErr:  true,
		},
		{
			name:     "an invalid container name is an error",
			exporter: &azureexporter.Exporter{Container: "c/../x"},
			wantErr:  true,
		},
		{
			name:      "an invalid account name is an error",
			exporter:  &azureexporter.Exporter{AccountName: "acct.evil", Container: "c1"},
			noAccount: true,
			wantErr:   true,
		},
	}

	for i := range tests {
		tt := tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &blobSink{blobs: map[string]string{}, refuse: tt.refuse}
			srv := httptest.NewServer(sink)
			t.Cleanup(srv.Close)

			exp := tt.exporter
			exp.ServiceURL = (&cloudfake.Azure{}).Endpoint(srv.URL)

			if !tt.noAccount {
				exp.AccountName = cloudfake.AzureAccount
			}

			if exp.AccountKey == "" && !tt.noKey {
				exp.AccountKey = cloudfake.AzureKey()
			}

			err := exp.Export(logctx.With(context.Background(), slog.Default()), oneEvent())

			assert.Equal(t, tt.wantErr, err != nil, "error: %v", err)

			sink.mu.Lock()
			defer sink.mu.Unlock()

			assert.Len(t, sink.blobs, tt.wantBlobCount)

			for name, content := range sink.blobs {
				assert.Regexp(t, tt.wantBlobName, name)
				assert.Contains(t, content, fixtures.UserKeyABCD)
			}
		})
	}
}

// The path is a prefix of segments: slashes at its start and end and repeated slashes inside it make no empty segment.
func TestExporter_ExportFake_PathIsNormalised(t *testing.T) {
	t.Parallel()

	const blobA = "c1/a/file"

	tests := []struct {
		name string
		path string
		want string
	}{
		{name: "empty", path: "", want: "c1/file"},
		{name: "one slash", path: "/", want: "c1/file"},
		{name: "one segment", path: "a", want: blobA},
		{name: "trailing slash", path: "a/", want: blobA},
		{name: "slashes around", path: "/a/", want: blobA},
		{name: "repeated slash inside", path: "a//b/", want: "c1/a/b/file"},
		{name: "repeated slashes everywhere", path: "//a///b//", want: "c1/a/b/file"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &blobSink{blobs: map[string]string{}}
			srv := httptest.NewServer(sink)
			t.Cleanup(srv.Close)

			exp := azureexporter.Exporter{
				Container: "c1", Path: tt.path, Filename: "file",
				AccountName: cloudfake.AzureAccount, AccountKey: cloudfake.AzureKey(),
				ServiceURL: (&cloudfake.Azure{}).Endpoint(srv.URL),
			}

			require.NoError(t, exp.Export(logctx.With(context.Background(), slog.Default()), oneEvent()))

			sink.mu.Lock()
			defer sink.mu.Unlock()

			require.Len(t, sink.blobs, 1)

			for name := range sink.blobs {
				assert.Equal(t, tt.want, name)
			}
		})
	}
}

func TestExporter_ExportFakeFlushes(t *testing.T) {
	t.Parallel()

	sink := &blobSink{blobs: map[string]string{}}
	srv := httptest.NewServer(sink)
	t.Cleanup(srv.Close)

	exp := azureexporter.Exporter{
		Container: "c1", AccountName: cloudfake.AzureAccount, AccountKey: cloudfake.AzureKey(),
		ServiceURL:    (&cloudfake.Azure{}).Endpoint(srv.URL),
		ClientOptions: &azblob.ClientOptions{},
	}

	for range 3 {
		require.NoError(t, exp.Export(logctx.With(context.Background(), slog.Default()), oneEvent()))
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()

	assert.Len(t, sink.blobs, 3, "one blob per flush, none overwritten")
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	assert.True(t, (&azureexporter.Exporter{}).IsBulk(), "events are written in batches, one blob per flush")
}

// TestExporter_Export_Environment changes the process environment, so its rows cannot run in parallel.
func TestExporter_Export_Environment(t *testing.T) {
	sink := &blobSink{blobs: map[string]string{}}
	srv := httptest.NewServer(sink)
	t.Cleanup(srv.Close)

	t.Setenv("TMPDIR", t.TempDir()+"/missing")

	exp := azureexporter.Exporter{
		Container: "c1", AccountName: cloudfake.AzureAccount, AccountKey: cloudfake.AzureKey(),
		ServiceURL: (&cloudfake.Azure{}).Endpoint(srv.URL),
	}

	err := exp.Export(logctx.With(context.Background(), slog.Default()), oneEvent())

	require.ErrorIs(t, err, os.ErrNotExist, "no temp dir, no export")
	assert.Empty(t, sink.blobs, "nothing was uploaded")
}

func TestExporter_UploadLogsAreDebugAndMinimal(t *testing.T) {
	t.Parallel()

	const container = "sensitive-azure-container"

	tests := []struct {
		name      string
		wantMsg   string
		refuse    int
		wantLevel slog.Level
		wantErr   bool
	}{
		{
			name:      "successful upload logs at debug with file only",
			wantLevel: slog.LevelDebug,
			wantMsg:   "[Azure Exporter] file uploaded.",
		},
		{
			name:      "failed upload logs error with file only",
			refuse:    http.StatusForbidden,
			wantLevel: slog.LevelError,
			wantMsg:   "[Azure Exporter] failed to upload file",
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &blobSink{blobs: map[string]string{}, refuse: tt.refuse}
			srv := httptest.NewServer(sink)
			t.Cleanup(srv.Close)

			exp := azureexporter.Exporter{
				Container:     container,
				AccountName:   cloudfake.AzureAccount,
				AccountKey:    cloudfake.AzureKey(),
				ServiceURL:    (&cloudfake.Azure{}).Endpoint(srv.URL),
				ClientOptions: &azblob.ClientOptions{},
			}

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			err := exp.Export(logctx.With(t.Context(), logger), oneEvent())

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			matched := logs.FilterMessage(tt.wantMsg)
			require.Equal(t, 1, matched.Len())

			entry := matched.All()[0]
			assert.Equal(t, tt.wantLevel, entry.Level)

			fields := entry.ContextMap()
			fileVal, hasFile := fields["file"].(string)
			assert.True(t, hasFile)
			assert.NotEmpty(t, fileVal)
			assert.NotContains(t, fileVal, "/")
			assert.NotContains(t, fileVal, container)
			assert.NotContains(t, fields, "location")
			assert.NotContains(t, fields, "path")
		})
	}
}

// 16 first flushes at once: every flush uploads its own blob, and under -race the client is built once under the lock.
func TestExporter_ExportFakeConcurrentFirstFlushes(t *testing.T) {
	t.Parallel()

	sink := &blobSink{blobs: map[string]string{}}
	srv := httptest.NewServer(sink)
	t.Cleanup(srv.Close)

	exp := &azureexporter.Exporter{
		Container: "c1", AccountName: cloudfake.AzureAccount, AccountKey: cloudfake.AzureKey(),
		ServiceURL: (&cloudfake.Azure{}).Endpoint(srv.URL),
	}

	const flushes = 16

	errs := make([]error, flushes)

	var wg sync.WaitGroup

	for i := range flushes {
		wg.Go(func() {
			errs[i] = exp.Export(logctx.With(context.Background(), slog.Default()), oneEvent())
		})
	}

	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()

	assert.Len(t, sink.blobs, flushes)
}

// A client that cannot be built is not kept: the third flush builds it, once the key is right.
func TestExporter_ExportFakeInitFailsTwiceThenWorks(t *testing.T) {
	t.Parallel()

	sink := &blobSink{blobs: map[string]string{}}
	srv := httptest.NewServer(sink)
	t.Cleanup(srv.Close)

	exp := &azureexporter.Exporter{
		Container: "c1", AccountName: cloudfake.AzureAccount, AccountKey: "%%%not-base64",
		ServiceURL: (&cloudfake.Azure{}).Endpoint(srv.URL),
	}
	ctx := logctx.With(context.Background(), slog.Default())

	for range 2 {
		require.Error(t, exp.Export(ctx, oneEvent()))
	}

	exp.AccountKey = cloudfake.AzureKey()

	require.NoError(t, exp.Export(ctx, oneEvent()))
}
