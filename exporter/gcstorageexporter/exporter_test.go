package gcstorageexporter_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/gcstorageexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

type exportFields struct {
	Bucket      string
	Format      string
	Path        string
	Filename    string
	CsvTemplate string
}

type exportCase struct {
	fields       exportFields
	name         string
	expectedName string
	events       []exporter.ExportableEvent
	// batches, when set, replaces events: one Export call per batch, all inside the frozen clock of the package.
	batches [][]exporter.ExportableEvent
	// wantLines are all the lines of all the objects of a row with batches (in any order).
	wantLines []string
	// wantObjects is the number of objects in the bucket; zero means one object.
	wantObjects int
	wantErr     bool
}

// GoogleCloudStorageHandler is a GCS server that keeps every uploaded object (name and content) and the path of the
// last upload.
type GoogleCloudStorageHandler struct {
	objects  map[string]string
	lastPath string
	mu       sync.Mutex
}

func TestGoogleStorage_Export(t *testing.T) {
	t.Parallel()

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	hostname, _ := os.Hostname()
	flushes, flushLines := flushedEvents(4, 3)

	tests := []exportCase{
		{
			name:         "4 flushes in one second give 4 objects",
			fields:       exportFields{Bucket: fixtures.PlaceholderTest},
			batches:      flushes,
			wantLines:    flushLines,
			wantObjects:  4,
			expectedName: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]{25}\\.json$",
		},
		{
			name: "All default test",
			fields: exportFields{
				Bucket: fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			expectedName: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.json$",
		},
		{
			name: "With S3 Path",
			fields: exportFields{
				Path:   "random/path",
				Bucket: fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			expectedName: "^random/path/flag-variation-" + hostname + "-[0-9]*\\.json$",
		},
		{
			name: "All default CSV",
			fields: exportFields{
				Format: protocol.FormatCSV,
				Bucket: fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			expectedName: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.csv$",
		},
		{
			name: "Custom CSV",
			fields: exportFields{
				Format:      protocol.FormatCSV,
				CsvTemplate: "{{ .Kind}};{{ .ContextKind}}\n",
				Bucket:      fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			expectedName: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.csv$",
		},
		{
			name: "Custom FileName",
			fields: exportFields{
				Format:   "json",
				Filename: "{{ .Format}}-test-{{ .Timestamp}}",
				Bucket:   fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			expectedName: "^json-test-[0-9]*$",
		},
		{
			name: "Invalid format",
			fields: exportFields{
				Format: "xxx",
				Bucket: fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			expectedName: fixtures.FlagVariationPrefixPattern + hostname + "-[0-9]*\\.xxx$",
		},
		{
			name: "Empty Bucket",
			fields: exportFields{
				Format: "xxx",
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: true,
		},
		{
			name: "Invalid filename template",
			fields: exportFields{
				Filename: "{{ .InvalidField}}",
				Bucket:   fixtures.PlaceholderTest,
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: true,
		},
		{
			name: "Invalid csv formatter",
			fields: exportFields{
				Format:      protocol.FormatCSV,
				CsvTemplate: "{{ .Foo}}",
			},
			events: []exporter.ExportableEvent{
				&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
					ContextKind:  fixtures.UserKeyAnonymous,
					UserKey:      fixtures.UserKeyABCD,
					CreationDate: 1617970547,
					Key:          fixtures.UserKeyRandom,
					Variation:    fixtures.VariationDefault,
					Value:        "YO",
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				},
			},
			wantErr: true,
		},
	}
	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runExportCase(t, tt)
		})
	}
}

func runExportCase(t *testing.T, tt *exportCase) {
	t.Helper()

	// init mock httpclient
	handler := GoogleCloudStorageHandler{objects: map[string]string{}}

	serv := httptest.NewTLSServer(handler.handler(t))

	t.Cleanup(serv.Close)

	httpclient := http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
		},
	}

	// init the exporter
	gcsExp := gcstorageexporter.Exporter{
		Bucket: tt.fields.Bucket,
		Options: []option.ClientOption{
			option.WithEndpoint(serv.URL),
			option.WithoutAuthentication(),
			option.WithHTTPClient(&httpclient),
		},
		Format:      tt.fields.Format,
		Path:        tt.fields.Path,
		Filename:    tt.fields.Filename,
		CsvTemplate: tt.fields.CsvTemplate,
	}

	batches := tt.batches
	if len(batches) == 0 {
		batches = [][]exporter.ExportableEvent{tt.events}
	}

	var err error

	for _, batch := range batches {
		err = gcsExp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), batch)
		if err != nil {
			break
		}
	}

	if tt.wantErr {
		assert.Error(t, err, "Export should error")

		return
	}

	require.NoError(t, err, "Export should not error")

	handler.mu.Lock()
	defer handler.mu.Unlock()

	assert.Len(t, handler.objects, max(tt.wantObjects, 1))

	got := make([]string, 0, len(tt.wantLines))

	for name, content := range handler.objects {
		assert.Regexp(t, tt.expectedName, name)

		got = append(got, strings.Split(strings.TrimSpace(content), "\n")...)
	}

	if len(tt.batches) > 0 {
		assert.ElementsMatch(t, tt.wantLines, got, "events lost or duplicated")
	}

	// check that the bucket name is in the URL
	assert.Equal(t, "/upload/storage/v1/b/"+tt.fields.Bucket+"/o", handler.lastPath)
}

func (g *GoogleCloudStorageHandler) handler(t *testing.T) http.Handler {
	t.Helper()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		// a multipart upload: the first part is the metadata, the second one the content
		reader := multipart.NewReader(r.Body, params["boundary"])

		_, err = reader.NextPart()
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		part, err := reader.NextPart()
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		content, err := io.ReadAll(part)
		assert.NoError(t, err)

		g.mu.Lock()
		g.objects[r.URL.Query().Get("name")] = string(content)
		g.lastPath = r.URL.Path
		g.mu.Unlock()

		// Return a minimal but valid GCS object response so the client's writer
		// can decode it on Close() without reporting an upload error.
		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`{"name":"test-object","bucket":"test"}`))
	})
}

// flushedEvents returns flushes batches of perFlush events with different user keys, and their JSON lines.
func flushedEvents(flushes, perFlush int) ([][]exporter.ExportableEvent, []string) {
	batches := make([][]exporter.ExportableEvent, 0, flushes)
	lines := make([]string, 0, flushes*perFlush)

	for flush := range flushes {
		batch := make([]exporter.ExportableEvent, 0, perFlush)

		for i := range perFlush {
			event := &exporter.FeatureEvent{
				Kind: "feature", ContextKind: "user", Key: fixtures.UserKeyRandom, Source: "SERVER",
				UserKey: fmt.Sprintf("flush%d-user%d", flush, i), CreationDate: 1617970547,
				Variation: "",
				Value:     nil,
				Default:   false,
				Version:   "",
				Metadata:  nil,
			}
			//nolint:errcheck // controlled fixture event formatting in test
			line, _ := event.FormatInJSON()

			batch = append(batch, event)
			lines = append(lines, strings.TrimSuffix(string(line), "\n"))
		}

		batches = append(batches, batch)
	}

	return batches, lines
}

// TestGoogleStorage_Export_UploadError ensures that a failed upload is reported
// instead of being silently swallowed. The GCS writer buffers the payload and
// flushes it on Close, so the server error surfaces from wc.Close() rather than
// [io.Copy]; Export must still return an error.
func TestGoogleStorage_Export_UploadError(t *testing.T) {
	t.Parallel()

	serv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`{"error":{"code":500,"message":"boom"}}`))
	}))
	httpclient := http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
		},
	}

	gcsExp := gcstorageexporter.Exporter{
		Bucket:   fixtures.PlaceholderTest,
		Filename: "upload.json", // a fixed name: the default one changes with every export
		Options: []option.ClientOption{
			option.WithEndpoint(serv.URL),
			option.WithoutAuthentication(),
			option.WithHTTPClient(&httpclient),
		},
	}

	err := gcsExp.Export(logctx.With(context.Background(), slog.Default()), []exporter.ExportableEvent{
		&exporter.FeatureEvent{
			Kind:         fixtures.KindFeature,
			ContextKind:  fixtures.UserKeyAnonymous,
			UserKey:      fixtures.UserKeyABCD,
			CreationDate: 1617970547,
			Key:          fixtures.UserKeyRandom,
			Variation:    fixtures.VariationDefault,
			Value:        "YO",
			Default:      false,
			Version:      "",
			Source:       "",
			Metadata:     nil,
		},
	})
	assert.EqualError(
		t,
		err,
		"error: [GCP Exporter] impossible to copy the file from upload.json to bucket test: googleapi: Error 500: boom",
	)
}

// A client that cannot be made (credentials that are no JSON) is reported before anything is written.
func TestGoogleStorage_Export_ClientError(t *testing.T) {
	t.Parallel()

	gcsExp := gcstorageexporter.Exporter{
		Bucket:  fixtures.PlaceholderTest,
		Options: []option.ClientOption{option.WithAuthCredentialsJSON(option.ServiceAccount, []byte("not json"))},
	}

	err := gcsExp.Export(logctx.With(context.Background(), slog.Default()), nil)
	require.ErrorContains(t, err, "create GCS client")
}

// The temporary directory of the files is made in TMPDIR: a TMPDIR that does not exist is reported. The rows set an
// environment variable, so they are not parallel.
func TestGoogleStorage_Export_Environment(t *testing.T) {
	tests := []struct {
		name    string
		subdir  string
		wantErr string
	}{
		{
			name:    "a temporary directory that does not exist",
			subdir:  "missing",
			wantErr: "create temp dir for GCS export",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TMPDIR", filepath.Join(t.TempDir(), tt.subdir))

			gcsExp := gcstorageexporter.Exporter{
				Bucket:  fixtures.PlaceholderTest,
				Options: []option.ClientOption{option.WithoutAuthentication()},
			}

			err := gcsExp.Export(logctx.With(context.Background(), slog.Default()), nil)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestGoogleCloudStorage_IsBulk(t *testing.T) {
	t.Parallel()

	exp := gcstorageexporter.Exporter{}
	assert.True(t, exp.IsBulk(), "exporter is a bulk exporter")
}

// Sixteen flushes of one exporter at once share the client that the first one built, and Close closes it once.
func TestGoogleStorage_Export_ConcurrentFlushesShareOneClient(t *testing.T) {
	t.Parallel()

	var uploads atomic.Int64

	serv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		uploads.Add(1)

		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`{"name":"o","bucket":"test"}`))
	}))
	t.Cleanup(serv.Close)

	httpclient := http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}

	gcsExp := &gcstorageexporter.Exporter{
		Bucket: fixtures.PlaceholderTest,
		Options: []option.ClientOption{
			option.WithEndpoint(serv.URL),
			option.WithoutAuthentication(),
			option.WithHTTPClient(&httpclient),
		},
	}

	const flushes = 16

	var wg sync.WaitGroup

	errs := make([]error, flushes)

	for i := range flushes {
		wg.Go(func() {
			errs[i] = gcsExp.Export(logctx.With(context.Background(), slog.Default()), []exporter.ExportableEvent{
				flushEvent(),
			})
		})
	}

	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	assert.EqualValues(t, flushes, uploads.Load())
	require.NoError(t, gcsExp.Close())
	require.NoError(t, gcsExp.Close(), "a second Close has nothing to close")

	// a flush after Close builds nothing: no client is left that nothing closes
	err := gcsExp.Export(logctx.With(context.Background(), slog.Default()), []exporter.ExportableEvent{flushEvent()})
	require.ErrorIs(t, err, gcstorageexporter.ErrClosed)
	assert.EqualValues(t, flushes, uploads.Load(), "the flush after Close uploaded nothing")
	require.NoError(t, gcsExp.Close())
}

// A client that cannot be built is not kept: the third flush builds it, once the options are right.
func TestGoogleStorage_Export_InitFailsTwiceThenWorks(t *testing.T) {
	t.Parallel()

	var uploads atomic.Int64

	serv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		uploads.Add(1)

		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte(`{"name":"o","bucket":"test"}`))
	}))
	t.Cleanup(serv.Close)

	httpclient := http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	bad := []option.ClientOption{option.WithAuthCredentialsJSON(option.ServiceAccount, []byte("not json"))}
	good := []option.ClientOption{
		option.WithEndpoint(serv.URL), option.WithoutAuthentication(), option.WithHTTPClient(&httpclient),
	}

	gcsExp := &gcstorageexporter.Exporter{Bucket: fixtures.PlaceholderTest, Options: bad}
	ctx := logctx.With(context.Background(), slog.Default())

	for range 2 {
		require.ErrorContains(t, gcsExp.Export(ctx, []exporter.ExportableEvent{flushEvent()}), "create GCS client")
	}

	gcsExp.Options = good

	require.NoError(t, gcsExp.Export(ctx, []exporter.ExportableEvent{flushEvent()}))
	assert.EqualValues(t, 1, uploads.Load())
	require.NoError(t, gcsExp.Close())
}

// A missing bucket is reported before any client is built, so credentials that cannot load do not hide it.
func TestGoogleStorage_Export_BucketIsCheckedFirst(t *testing.T) {
	t.Parallel()

	gcsExp := gcstorageexporter.Exporter{
		Options: []option.ClientOption{option.WithAuthCredentialsJSON(option.ServiceAccount, []byte("not json"))},
	}

	err := gcsExp.Export(logctx.With(context.Background(), slog.Default()), nil)
	require.ErrorContains(t, err, "you should specify a bucket")
	require.NoError(t, gcsExp.Close())
}

func flushEvent() *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: fixtures.UserKeyRandom,
		Variation: "", Value: nil, Default: false, Version: "", Source: "", Metadata: nil,
	}
}

// After Close every Export answers ErrClosed first, also for a batch with nothing in it and for a missing bucket.
func TestExporter_Export_ClosedChecksFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		bucket string
		events []exporter.ExportableEvent
	}{
		{name: "nil batch", bucket: "b", events: nil},
		{name: "empty batch", bucket: "b", events: []exporter.ExportableEvent{}},
		{name: "no bucket", bucket: "", events: []exporter.ExportableEvent{flushEvent()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &gcstorageexporter.Exporter{Bucket: tt.bucket}
			require.NoError(t, exp.Close())
			require.ErrorIs(t, exp.Export(t.Context(), tt.events), gcstorageexporter.ErrClosed)
		})
	}
}
