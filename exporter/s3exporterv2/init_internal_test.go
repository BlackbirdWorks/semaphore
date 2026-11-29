package s3exporterv2

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// sequenceLoader returns a loader whose nth call (from 0) fails with steps[n] when it is not nil, and counts its calls.
func sequenceLoader(steps []error, loads *atomic.Int32) func(context.Context) (aws.Config, error) {
	return func(context.Context) (aws.Config, error) {
		n := int(loads.Add(1)) - 1
		if n < len(steps) && steps[n] != nil {
			return aws.Config{}, steps[n]
		}

		return aws.Config{Region: regionChain}, nil
	}
}

// TestExporter_InitialisationIsRetriedUntilItSucceeds: a first load of the configuration that fails must not make
// the later calls report success without a client.
func TestExporter_InitialisationIsRetriedUntilItSucceeds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		steps     []error
		wantErrs  []error
		wantLoads int32
		wantReady bool
	}{
		{
			name: "a failing first load is retried and then works", steps: []error{errNoChain, nil},
			wantErrs: []error{errNoChain, nil}, wantLoads: 2, wantReady: true,
		},
		{
			name: "a load that keeps failing keeps reporting the error", steps: []error{errNoChain, errNoChain},
			wantErrs: []error{errNoChain, errNoChain}, wantLoads: 2, wantReady: false,
		},
		{
			name: "a working load happens once", steps: nil,
			wantErrs: []error{nil, nil}, wantLoads: 1, wantReady: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var loads atomic.Int32

			exp := newInitTestExporter(sequenceLoader(tt.steps, &loads))

			for i, wantErr := range tt.wantErrs {
				err := callInit(t, exp)

				if wantErr != nil {
					require.ErrorIs(t, err, wantErr, "call %d", i)

					continue
				}

				require.NoError(t, err, "call %d", i)
			}

			assert.Equal(t, tt.wantLoads, loads.Load())
			assert.Equal(t, tt.wantReady, ready(exp))
		})
	}
}

// TestExporter_ConcurrentCallsInitialiseOnce: many callers at once load the configuration exactly once.
func TestExporter_ConcurrentCallsInitialiseOnce(t *testing.T) {
	t.Parallel()

	const callers = 16

	var loads atomic.Int32

	exp := newInitTestExporter(sequenceLoader(nil, &loads))
	errs := make([]error, callers)

	var wg sync.WaitGroup

	for i := range callers {
		wg.Go(func() { errs[i] = callInit(t, exp) })
	}

	wg.Wait()

	assert.Equal(t, make([]error, callers), errs)
	assert.Equal(t, int32(1), loads.Load(), "one successful initialisation")
}

func newInitTestExporter(load func(context.Context) (aws.Config, error)) *Exporter {
	return &Exporter{loadConfig: load}
}

func callInit(t *testing.T, exp *Exporter) error {
	t.Helper()

	return exp.initializeUploader(t.Context())
}

func ready(exp *Exporter) bool {
	exp.initMu.Lock()
	defer exp.initMu.Unlock()

	return exp.initDone && exp.s3Uploader != nil
}

// TestExporter_ConcurrentFirstExportsInitialiseOnce: many first calls of Export at once, through the public path, load
// the configuration once, share one uploader and all upload (run with -race: no unlocked read of the uploader).
func TestExporter_ConcurrentFirstExportsInitialiseOnce(t *testing.T) {
	t.Parallel()

	const callers = 8

	want := struct {
		errs  []error
		loads int32
		puts  int32
	}{errs: make([]error, callers), loads: 1, puts: callers}

	var puts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.Copy(io.Discard, r.Body)
		assert.NoError(t, err)

		if r.Method == http.MethodPut {
			puts.Add(1)
		}

		w.Header().Set("ETag", `"abc"`)
	}))
	t.Cleanup(srv.Close)

	var loads atomic.Int32

	exp := &Exporter{
		Bucket: "bucket",
		loadConfig: func(context.Context) (aws.Config, error) {
			loads.Add(1)

			return *connectionConfigFor(srv.URL), nil
		},
	}

	errs := make([]error, callers)

	var wg sync.WaitGroup

	for i := range callers {
		wg.Go(func() {
			errs[i] = exp.Export(t.Context(), slog.New(slog.DiscardHandler), []exporter.ExportableEvent{
				&exporter.FeatureEvent{Kind: kindFeature, Key: "flag-a", UserKey: "user-1", CreationDate: 1617970547},
			})
		})
	}

	wg.Wait()

	assert.Equal(t, want.errs, errs)
	assert.Equal(t, want.loads, loads.Load(), "one successful initialisation")
	assert.Equal(t, want.puts, puts.Load(), "every call uploaded its file")
}

func connectionConfigFor(endpoint string) *aws.Config {
	return &aws.Config{
		Region: "eu-west-1", BaseEndpoint: aws.String(endpoint),
		Credentials: credentials.NewStaticCredentialsProvider("AKIDCONNECTION", "secret", ""),
	}
}
