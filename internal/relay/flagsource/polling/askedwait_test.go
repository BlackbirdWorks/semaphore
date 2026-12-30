package polling_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// storeKind builds the store of one kind against the server at url; now is the clock of the stores that hold their
// own requests after a rate limit answer.
type storeKind func(t *testing.T, url string, now func() time.Time) (objectstore.ObjectStore, error)

func httpKind(settings func(url string, now func() time.Time) (*httpstore.Config, error)) storeKind {
	return func(t *testing.T, url string, now func() time.Time) (objectstore.ObjectStore, error) {
		t.Helper()

		cfg, err := settings(url, now)
		require.NoError(t, err)

		store, err := httpstore.New(cfg)
		if err != nil {
			return nil, fmt.Errorf("new store: %w", err)
		}

		t.Cleanup(store.CloseIdleConnections)

		return store, nil
	}
}

// For every store kind that can report an asked wait, the reader starts no pass before the whole of that wait, 20
// minutes, which is over its backoff. GitHub, GitLab and Bitbucket also hold their own requests until the same time:
// the pass that follows the wait of the reader sends its request, so the two waits do not add up.
func TestSource_Run_StoreKinds(t *testing.T) {
	t.Parallel()

	const (
		asked      = 20 * time.Minute
		repoSlug   = "acme/flags"
		bucketName = "flags" // the bucket, container or ConfigMap
	)

	// The waits after the first two passes, and the requests sent when each of those waits begins: the same for every
	// kind.
	wantWaits, wantRequests := []time.Duration{asked, asked}, []int64{1, 2}

	tests := []struct {
		build storeKind
		name  string
	}{
		{
			name: "http", build: httpKind(func(url string, _ func() time.Time) (*httpstore.Config, error) {
				return &httpstore.Config{BaseURL: url, MaxRedirects: -1}, nil
			}),
		},
		{
			name: "github holds too",
			build: httpKind(func(url string, now func() time.Time) (*httpstore.Config, error) {
				return (&httpstore.GitHubConfig{RepositorySlug: repoSlug, Endpoint: url, Now: now}).StoreConfig()
			}),
		},
		{
			name: "gitlab holds too",
			build: httpKind(func(url string, now func() time.Time) (*httpstore.Config, error) {
				return (&httpstore.GitLabConfig{RepositorySlug: repoSlug, Endpoint: url, Now: now}).StoreConfig()
			}),
		},
		{
			name: "bitbucket holds too",
			build: httpKind(func(url string, now func() time.Time) (*httpstore.Config, error) {
				return (&httpstore.BitbucketConfig{RepositorySlug: repoSlug, Endpoint: url, Now: now}).StoreConfig()
			}),
		},
		{
			name: "s3",
			build: func(_ *testing.T, url string, _ func() time.Time) (objectstore.ObjectStore, error) {
				conns := connection.New()
				err := conns.Set(connSrc, &connection.S3Spec{
					Endpoint: url, Region: "us-east-1", Bucket: bucketName, PathStyle: true,
					Credentials: connection.Credentials{
						Type: connection.CredentialsStatic, AccessKeyID: secret.New(testsecret.Decode("QUtJRFRFU1Q=")),
						SecretAccessKey: secret.New(testsecret.Decode("c2VjcmV0LXRlc3Q=")),
					},
					Retry: connection.Retry{MaxAttempts: 1, MaxBackoff: time.Millisecond},
				})

				return s3store.New(conns, connSrc, bucketName), err
			},
		},
		{
			name: "gcs",
			build: func(t *testing.T, url string, _ func() time.Time) (objectstore.ObjectStore, error) {
				t.Helper()

				return gcsstore.New(t.Context(), &gcsstore.Config{
					Bucket: bucketName, Endpoint: cloudfake.NewGCS("").Endpoint(url),
				})
			},
		},
		{
			name: "azure",
			build: func(_ *testing.T, url string, _ func() time.Time) (objectstore.ObjectStore, error) {
				return azurestore.New(&azurestore.Config{
					AccountName: cloudfake.AzureAccount,
					Container:   bucketName,
					Endpoint: cloudfake.NewAzure("").
						Endpoint(url),
					AccountKey: storekit.NewSecret(cloudfake.AzureKey()),
				})
			},
		},
		{
			name: "configmap",
			build: func(_ *testing.T, url string, _ func() time.Time) (objectstore.ObjectStore, error) {
				return configmapstore.New(&configmapstore.Config{Namespace: "ns", ConfigMap: bucketName, Endpoint: url})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var requests, elapsed atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.Header().Set("Retry-After", "1200")
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			t.Cleanup(srv.Close)

			start0 := clock.Now()
			now := func() time.Time { return start0.Add(time.Duration(elapsed.Load())) }

			store, err := tt.build(t, srv.URL, now)
			require.NoError(t, err)

			sched := newWaitScheduler()
			src := newSource(t, newMemStore(nil), func(cfg *polling.Config) {
				cfg.Backends = map[string]polling.Backend{connSrc: {Store: store}}
				cfg.Scheduler, cfg.DisableJitter, cfg.Sources = sched, true, nil
				cfg.Default = &flagsource.SetFile{
					APIKeys: []string{"k"},
					Flags:   []flagsource.Entry{{Connection: connSrc, Key: fileA}},
				}
			})
			run := start(t, src)

			waits, sent := make([]time.Duration, 0, len(wantWaits)), make([]int64, 0, len(wantRequests))
			waits, sent = append(waits, <-sched.waits), append(sent, requests.Load())

			elapsed.Add(int64(asked)) // the time the reader waited, on the clock of the store

			sched.release <- struct{}{}

			waits, sent = append(waits, <-sched.waits), append(sent, requests.Load())

			run.stop(t)
			assert.Equal(t, wantWaits, waits)
			assert.Equal(t, wantRequests, sent)
		})
	}
}
