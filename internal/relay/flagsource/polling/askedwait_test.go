package polling_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

// heldStore answers the first read of an object only when release is closed, and then throttles it with the wait asked.
type heldStore struct {
	*memStore

	release chan struct{}
	asked   time.Duration
	reads   atomic.Int64
}

// advancingWriter is the output of a logger that moves the clock on when a failed pass is logged: the pass then ends
// after that time.
type advancingWriter struct {
	advance func()
}

// storeKind builds the store of one kind against the server at url; now is the clock of the stores that hold their
// own requests after a rate limit answer.
type storeKind func(t *testing.T, url string, now func() time.Time) (objectstore.ObjectStore, error)

// Write implements [io.Writer].
func (w advancingWriter) Write(line []byte) (int, error) {
	if bytes.Contains(line, []byte("pass failed")) {
		w.advance()
	}

	return len(line), nil
}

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
			name: "http", build: httpKind(func(url string, now func() time.Time) (*httpstore.Config, error) {
				return &httpstore.Config{BaseURL: url, MaxRedirects: -1, Now: now}, nil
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
			build: func(_ *testing.T, url string, now func() time.Time) (objectstore.ObjectStore, error) {
				conns := connection.New()
				err := conns.Set(connSrc, s3SpecAt(url, bucketName))

				return s3store.New(conns, connSrc, bucketName, s3store.WithClock(now)), err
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

// s3SpecAt is an s3 connection to the server at url, without retries.
func s3SpecAt(url, bucket string) *connection.S3Spec {
	return &connection.S3Spec{
		Endpoint: url, Region: "us-east-1", Bucket: bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: secret.New(testsecret.Decode("QUtJRFRFU1Q=")),
			SecretAccessKey: secret.New(testsecret.Decode("c2VjcmV0LXRlc3Q=")),
		},
		Retry: connection.Retry{MaxAttempts: 1, MaxBackoff: time.Millisecond},
	}
}

func (h *heldStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if h.reads.Add(1) > 1 {
		obj, err := h.memStore.Get(ctx, req)
		if err != nil {
			return obj, fmt.Errorf("held store: %w", err)
		}

		return obj, nil
	}

	select {
	case <-h.release:
	case <-ctx.Done():
		return objectstore.Object{}, fmt.Errorf("held read: %w", context.Cause(ctx))
	}

	return objectstore.Object{}, &objectstore.FetchError{
		Err: errDown, Reason: objectstore.ReasonError, Retryable: true, Throttled: true, RetryAfter: h.asked,
	}
}

// The wait that the answer of a read asks for is kept when the answer arrives after the pass of the read ended. It ends
// that long after the answer arrived, however late it is taken: what is left is waited, and nothing when it is over.
func TestSource_Run_AskedWaitOfASlowRead(t *testing.T) {
	t.Parallel()

	const interval = time.Minute

	tests := []struct {
		name string
		// takenAfter is the time between the arrival of the answer and the end of the wait that runs.
		asked, takenAfter time.Duration
		wantWait          time.Duration
		wantWaiting       bool
	}{
		{name: "taken at once", asked: 2 * time.Hour, wantWait: 2 * time.Hour, wantWaiting: true},
		{
			name: "taken late", asked: 20 * time.Minute, takenAfter: 15 * time.Minute,
			wantWait: 5 * time.Minute, wantWaiting: true,
		},
		{name: "taken after its end", asked: 20 * time.Minute, takenAfter: 25 * time.Minute, wantWait: interval},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				sched := newWaitScheduler()
				clk := newNudgeClock()
				arrived := clk.now()
				mem := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
				store := &heldStore{memStore: mem, release: make(chan struct{}), asked: tt.asked}
				src := newSource(t, mem, func(cfg *polling.Config) {
					cfg.Backends = map[string]polling.Backend{connSrc: {Store: store, Lister: store}}
					cfg.Scheduler, cfg.DisableJitter, cfg.PollInterval, cfg.Now = sched, true, interval, clk.now
				})
				run := start(t, src)

				<-sched.waits // the pass stopped waiting for the read

				close(store.release)
				synctest.Wait()
				clk.advance(tt.takenAfter)

				sched.release <- struct{}{}

				assert.Equal(t, tt.wantWait, <-sched.waits)

				if tt.wantWaiting {
					waiting, ok := errors.AsType[*polling.WaitingError](src.Refresh(t.Context()))
					require.True(t, ok)
					assert.Equal(t, arrived.Add(tt.asked), waiting.Until)
				}

				run.stop(t)
			})
		})
	}
}

// The answer of a slow read can arrive while an asked wait runs. A Refresh then tells the latest end that is known,
// and the whole of it is waited.
func TestSource_Refresh_AskedWaitExtendedByASlowRead(t *testing.T) {
	t.Parallel()

	const (
		interval = time.Minute
		running  = 10 * time.Minute
		before   = 2 * time.Minute // from the start of the running wait to the arrival of the answer
	)

	tests := []struct {
		name  string
		asked time.Duration
		// wantEnd is the end that a Refresh is told, from the start of the running wait.
		wantEnd  time.Duration
		wantNext time.Duration
	}{
		{name: "a later end", asked: 20 * time.Minute, wantEnd: before + 20*time.Minute, wantNext: 12 * time.Minute},
		{name: "an earlier end", asked: time.Minute, wantEnd: running, wantNext: running},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				sched := newWaitScheduler()
				clk := newNudgeClock()
				begin := clk.now()
				mem := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
				store := &heldStore{memStore: mem, release: make(chan struct{}), asked: tt.asked}
				src := newSource(t, mem, func(cfg *polling.Config) {
					cfg.Backends = map[string]polling.Backend{connSrc: {Store: store, Lister: store}}
					cfg.Scheduler, cfg.DisableJitter, cfg.PollInterval, cfg.Now = sched, true, interval, clk.now
					cfg.RefreshInterval = time.Second
				})
				run := start(t, src)

				<-sched.waits // the pass stopped waiting for the read

				mem.mu.Lock()
				mem.failList, mem.failErr = true, &objectstore.FetchError{
					Err: errDown, Reason: objectstore.ReasonError, Retryable: true, RetryAfter: running,
				}
				mem.mu.Unlock()

				sched.release <- struct{}{}

				require.Equal(t, running, <-sched.waits)

				clk.advance(before)
				close(store.release)
				synctest.Wait()

				waiting, ok := errors.AsType[*polling.WaitingError](src.Refresh(t.Context()))
				require.True(t, ok)
				assert.Equal(t, begin.Add(tt.wantEnd), waiting.Until)

				clk.advance(running - before)

				sched.release <- struct{}{}

				assert.Equal(t, tt.wantNext, <-sched.waits)

				run.stop(t)
			})
		})
	}
}

// While a place waits as its store asked, a Refresh and a RefreshFiles answer at once with the time the wait ends. A
// reload that keeps the place keeps the wait, one that removes it ends it.
func TestSource_Refresh_AskedWait(t *testing.T) {
	t.Parallel()

	const asked = time.Hour

	other := polling.SourceSpec{Connection: connSrc, Prefix: otherPrefix}

	tests := []struct {
		name        string
		wantLog     string
		reload      []polling.SourceSpec
		deadline    time.Duration
		files       bool
		wantWaiting bool
	}{
		{name: "refresh", wantWaiting: true, wantLog: "flag source: waiting, as its store asked"},
		{name: "refresh of files", files: true, wantWaiting: true},
		{
			name: "past the start deadline", deadline: time.Minute, wantWaiting: true,
			wantLog: "past the start deadline: the start fails at startTimeout if nothing of this source was read " +
				"or restored",
		},
		{name: "a reload keeps the place", reload: []polling.SourceSpec{sourceSpec(), other}, wantWaiting: true},
		{name: "a reload removes the place", reload: []polling.SourceSpec{other}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer

				now := time.Now() // the time of the bubble, which the start deadline counts from
				sched := newWaitScheduler()
				store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
				store.failList, store.failErr = true, &objectstore.FetchError{
					Err: errDown, Reason: objectstore.ReasonError, Retryable: true, RetryAfter: asked,
				}

				src := newSource(t, store, func(cfg *polling.Config) {
					cfg.Scheduler, cfg.DisableJitter = sched, true
					cfg.RefreshInterval = time.Second
					cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))

					if tt.deadline != 0 {
						cfg.StartDeadline = now.Add(tt.deadline)
					}
				})
				run := start(t, src)

				<-sched.waits

				if tt.reload != nil {
					store.mu.Lock()
					store.failList = false
					store.mu.Unlock()

					_, err := src.SetSources(tt.reload)
					require.NoError(t, err)
					synctest.Wait()
				}

				var err error

				if tt.files {
					ref := flagsource.Ref{Connection: connSrc, Key: setsPrefix + "a.yaml"}
					err = src.RefreshFiles(t.Context(), []flagsource.Ref{ref})
				} else {
					err = src.Refresh(t.Context())
				}

				waiting, ok := errors.AsType[*polling.WaitingError](err)
				assert.Equal(t, tt.wantWaiting, ok, "%v", err)

				if tt.wantWaiting && ok {
					assert.Equal(t, clock.Now().Add(asked), waiting.Until)
					require.EqualError(t, waiting, "polling: the source is waiting, as its store asked, until "+
						clock.Now().Add(asked).UTC().Format(time.RFC3339))
				}

				run.stop(t)
				assert.Contains(t, logs.String(), tt.wantLog)
			})
		})
	}
}

// Two sources on one connection: the wait asked of one holds the other, which sends nothing and whose first Refresh
// already tells the wait. A source on another connection to the same host is not held.
func TestSource_Refresh_AskedWaitOfAConnection(t *testing.T) {
	t.Parallel()

	const (
		asked  = 20 * time.Minute
		bucket = "flags"
		other  = "other"
	)

	tests := []struct {
		name        string
		second      string // the connection of the second source
		wantWaiting bool
		wantSent    int64 // the requests of the look of the second source
	}{
		{name: "the same connection", second: connSrc, wantWaiting: true},
		{name: "another connection to the host", second: other, wantSent: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				throttle atomic.Bool
				sent     atomic.Int64
			)

			// an empty listing of a bucket, or the throttled answer
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				sent.Add(1)

				if throttle.Load() {
					w.Header().Set("Retry-After", "1200")
					w.WriteHeader(http.StatusTooManyRequests)

					return
				}

				_, err := io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
				assert.NoError(t, err)
			}))
			t.Cleanup(srv.Close)

			conns := connection.New()
			backends := map[string]polling.Backend{}

			for _, name := range []string{connSrc, other} {
				require.NoError(t, conns.Set(name, s3SpecAt(srv.URL, bucket)))

				store := s3store.New(conns, name, bucket, s3store.WithClock(clock.Now))
				backends[name] = polling.Backend{Store: store, Lister: store}
			}

			var logs logBuf

			sched := newWaitScheduler()
			src := newSource(t, newMemStore(nil), func(cfg *polling.Config) {
				cfg.Backends, cfg.Scheduler, cfg.DisableJitter = backends, sched, true
				cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
				cfg.Sources = []polling.SourceSpec{
					{Connection: connSrc, Prefix: setsPrefix},
					{Connection: tt.second, Prefix: otherPrefix},
				}
			})
			run := start(t, src)

			<-sched.waits
			<-sched.waits

			throttle.Store(true)

			first := flagsource.Ref{Connection: connSrc, Key: setsPrefix + "a.yaml"}
			require.Error(t, src.RefreshFiles(t.Context(), []flagsource.Ref{first}))
			<-sched.waits // the wait that the first lane was asked for began

			before := sent.Load()
			second := flagsource.Ref{Connection: tt.second, Key: otherPrefix + "a.yaml"}
			err := src.RefreshFiles(t.Context(), []flagsource.Ref{second})

			waiting, ok := errors.AsType[*polling.WaitingError](err)
			assert.Equal(t, tt.wantWaiting, ok, "%v", err)

			if ok {
				assert.Equal(t, clock.Now().Add(asked), waiting.Until)
			}

			assert.Equal(t, tt.wantSent, sent.Load()-before)
			<-sched.waits // the wait of the second lane began
			assert.Contains(t, src.Stats().LastError, "cannot list")
			// a call during the wait adds no line: there is one for each lane and wait
			require.Error(t, src.RefreshFiles(t.Context(), []flagsource.Ref{second}))
			run.stop(t)

			assert.Len(t, logs.lines("flag source: waiting, as its store asked"), 2)
		})
	}
}

// A Refresh is told that a place waits only when every failure of its pass was a request that the store held, and the
// wait has not ended.
func TestSource_Refresh_HeldPass(t *testing.T) {
	t.Parallel()

	const (
		asked  = time.Minute
		second = "second"
		fileB  = "flags/b.yaml"
	)

	held := &objectstore.FetchError{
		Err: errDown, Reason: objectstore.ReasonError, Retryable: true, Held: true, RetryAfter: asked,
	}
	down := &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonError, Retryable: true}

	tests := []struct {
		other       error // of the second connection, nil for one that works
		name        string
		passes      time.Duration // between the held answer and the end of the pass
		wantWaiting bool
	}{
		{name: "only holds", other: held, wantWaiting: true},
		{name: "a hold and a connection that works", wantWaiting: true},
		{name: "another connection failed", other: down},
		{name: "the wait ended during the pass", other: held, passes: 2 * asked},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var moved atomic.Int64

			one := newMemStore(map[string]string{fileA: flagFile(1)})
			two := newMemStore(map[string]string{fileB: flagFile(2)})
			sched := newWaitScheduler()
			src := newSource(t, one, func(cfg *polling.Config) {
				cfg.Now = func() time.Time { return clock.Now().Add(time.Duration(moved.Load())) }
				cfg.Scheduler, cfg.DisableJitter, cfg.Sources = sched, true, nil
				cfg.Backends[second] = polling.Backend{Store: two}
				cfg.Backends[connSrc] = polling.Backend{Store: one}
				cfg.Default = &flagsource.SetFile{
					APIKeys: []string{"k"},
					Flags:   []flagsource.Entry{{Connection: connSrc, Key: fileA}, {Connection: second, Key: fileB}},
				}
				advance := func() { moved.Add(int64(tt.passes)) }
				cfg.Logger = slog.New(slog.NewTextHandler(advancingWriter{advance: advance}, nil))
			})
			run := start(t, src)

			<-sched.waits

			one.mu.Lock()
			one.getErr = held
			one.mu.Unlock()
			two.mu.Lock()
			two.getErr = tt.other
			two.mu.Unlock()

			err := src.Refresh(t.Context())
			require.Error(t, err)

			_, ok := errors.AsType[*polling.WaitingError](err)
			assert.Equal(t, tt.wantWaiting, ok, "%v", err)
			run.stop(t)
		})
	}
}
