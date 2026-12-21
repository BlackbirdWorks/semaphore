package httpstore_test

import (
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
)

// gateClock is the clock of a store under test: it moves when the test moves it.
type gateClock struct{ at atomic.Int64 }

func newGateClock() *gateClock {
	c := &gateClock{}
	c.at.Store(clocktest.Instant().UnixNano())

	return c
}

func (c *gateClock) Now() time.Time { return time.Unix(0, c.at.Load()).UTC() }

func (c *gateClock) Advance(d time.Duration) { c.at.Add(int64(d)) }

// limited is the store on the fake, with the clock of the test.
func limited(t *testing.T, mod func(*httpstore.GitHubConfig)) (*httpstore.Store, *githubfake.Server, *gateClock) {
	t.Helper()

	clk := newGateClock()
	store, fake, _ := startGitHub(t, "", ghBranchMain, func(c *httpstore.GitHubConfig) {
		c.Now = clk.Now
		c.Token = storekit.NewSecret(ghPlanted)

		if mod != nil {
			mod(c)
		}
	})
	fake.Put(ghFileA, []byte("x"))

	return store, fake, clk
}

func read(t *testing.T, store *httpstore.Store, etag string) (objectstore.Object, error) {
	t.Helper()

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, ETag: etag, Limit: httpLimit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// assertThrottled checks the error of a read that was refused by the limit: retryable, throttled, naming the time.
func assertThrottled(t *testing.T, err error, wantAt string) {
	t.Helper()

	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	assert.True(t, fetch.Retryable)
	assert.True(t, fetch.Throttled)
	assert.Contains(t, err.Error(), wantAt)
	assert.NotContains(t, err.Error(), ghPlanted)
}

// After a rate limit answer the store sends no request before the reset time: every read in between returns the
// throttling error at once, and the first read after the time goes out.
func TestGitHubStore_Get_WaitsForTheReset(t *testing.T) {
	t.Parallel()

	store, fake, clk := limited(t, nil)
	reset := clk.Now().Add(time.Hour).Truncate(time.Second)

	_, err := read(t, store, "")
	require.NoError(t, err)
	require.Len(t, fake.Requests(), 1)

	fake.Throttle(reset)

	_, err = read(t, store, "")
	assertThrottled(t, err, "no request before "+reset.Format(time.RFC3339))
	require.Len(t, fake.Requests(), 2, "the answer that said the limit is used up")

	// the server is fine again, but the store keeps to the time it was given
	fake.Throttle(time.Time{})

	for range 5 {
		_, err = read(t, store, "")
		assertThrottled(t, err, "no request before "+reset.Format(time.RFC3339))
	}

	clk.Advance(time.Hour - time.Second)

	_, err = read(t, store, "")
	assertThrottled(t, err, reset.Format(time.RFC3339))
	assert.Len(t, fake.Requests(), 2, "no request one second before the reset")

	clk.Advance(time.Second)

	obj, err := read(t, store, "")
	require.NoError(t, err, "at the reset time the store asks again")
	assert.Equal(t, "x", string(obj.Bytes))
	assert.Len(t, fake.Requests(), 3)

	// a 200 and a 304 afterwards close nothing
	_, err = read(t, store, obj.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	_, err = read(t, store, "")
	require.NoError(t, err)
	assert.Len(t, fake.Requests(), 5)

	// and a new limit answer closes it again
	fake.Throttle(clk.Now().Add(time.Minute).Truncate(time.Second).Add(time.Minute))

	_, err = read(t, store, "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

	_, err = read(t, store, "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)
	assert.Len(t, fake.Requests(), 6)
}

// The wait the answer asks for: the Retry-After in seconds or as a date, the X-RateLimit-Reset time when no request
// remains, the later of them when both come, no wait for a time that is past, and the bound of the store for a
// Retry-After.
// The reset time is taken as the server gives it, with no cap (GO Feature Flag waits the full reset time).
func TestGitHubStore_Get_Gate(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	far := 100 * 365 * 24 * time.Hour
	unix := func(d time.Duration) string { return strconv.FormatInt(now.Add(d).Unix(), 10) }

	tests := []struct {
		header   http.Header
		name     string
		status   int
		wantWait time.Duration
	}{
		{
			name: "a reset time", status: http.StatusForbidden,
			header:   http.Header{headerRemaining: {"0"}, headerReset: {unix(10 * time.Minute)}},
			wantWait: 10 * time.Minute,
		},
		{
			name: "a reset time that is past", status: http.StatusForbidden,
			header: http.Header{headerRemaining: {"0"}, headerReset: {unix(-time.Minute)}},
		},
		{
			name: "a reset time without the empty count", status: http.StatusTooManyRequests,
			header: http.Header{headerRemaining: {"3"}, headerReset: {unix(time.Hour)}},
		},
		{
			name: "a reset time 3 hours ahead", status: http.StatusForbidden,
			header:   http.Header{headerRemaining: {"0"}, headerReset: {unix(3 * time.Hour)}},
			wantWait: 3 * time.Hour,
		},
		{
			name: "a reset time that is far away", status: http.StatusForbidden,
			header:   http.Header{headerRemaining: {"0"}, headerReset: {unix(far)}},
			wantWait: far,
		},
		{
			name: "a reset time one hour ahead", status: http.StatusForbidden,
			header:   http.Header{headerRemaining: {"0"}, headerReset: {unix(time.Hour)}},
			wantWait: time.Hour,
		},
		{
			name: "a negative reset time", status: http.StatusForbidden,
			header: http.Header{headerRemaining: {"0"}, headerReset: {"-5"}},
		},
		{
			name: "a reset time of zero", status: http.StatusForbidden,
			header: http.Header{headerRemaining: {"0"}, headerReset: {"0"}},
		},
		{
			name: "a reset time that is not a number", status: http.StatusForbidden,
			header: http.Header{headerRemaining: {"0"}, headerReset: {valueSoon}},
		},
		{
			name: "seconds", status: http.StatusForbidden, header: http.Header{headerRetryAfter: {"60"}},
			wantWait: time.Minute,
		},
		{
			name: "seconds on a 429", status: http.StatusTooManyRequests, header: http.Header{headerRetryAfter: {"7"}},
			wantWait: 7 * time.Second,
		},
		{
			name: "a date", status: http.StatusForbidden,
			header:   http.Header{headerRetryAfter: {now.Add(90 * time.Second).UTC().Format(http.TimeFormat)}},
			wantWait: 90 * time.Second,
		},
		{
			name: "a date that is past", status: http.StatusForbidden,
			header: http.Header{headerRetryAfter: {now.Add(-time.Minute).UTC().Format(http.TimeFormat)}},
		},
		{
			name: "zero seconds", status: http.StatusForbidden, header: http.Header{headerRetryAfter: {"0"}},
		},
		{
			name: "more than the bound", status: http.StatusForbidden, header: http.Header{headerRetryAfter: {"86400"}},
			wantWait: storekit.MaxHTTPRetryAfter,
		},
		{
			name: "a 429 that says nothing", status: http.StatusTooManyRequests, header: http.Header{},
		},
		{
			name: "both, the later is kept", status: http.StatusForbidden,
			header: http.Header{
				headerRetryAfter: {"30"}, headerRemaining: {"0"}, headerReset: {unix(20 * time.Minute)},
			},
			wantWait: 20 * time.Minute,
		},
		{
			name: "both, the later is the retry wait", status: http.StatusForbidden,
			header: http.Header{
				headerRetryAfter: {"120"}, headerRemaining: {"0"}, headerReset: {unix(time.Minute)},
			},
			wantWait: 2 * time.Minute,
		},
		{
			name: "both, a far reset time is the later", status: http.StatusForbidden,
			header: http.Header{
				headerRetryAfter: {"120"}, headerRemaining: {"0"}, headerReset: {unix(far)},
			},
			wantWait: far,
		},
		{
			name: "a refusal that is no limit", status: http.StatusForbidden,
			header: http.Header{headerRemaining: {"4999"}, headerReset: {unix(time.Hour)}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)

				maps.Copy(w.Header(), tt.header)

				w.WriteHeader(tt.status)
			}))
			t.Cleanup(srv.Close)

			clk := newGateClock()
			store, err := newGitHubStore(
				&httpstore.GitHubConfig{RepositorySlug: ghSlug, Endpoint: srv.URL, Now: clk.Now},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			_, first := read(t, store, "")
			require.Error(t, first)
			require.EqualValues(t, 1, requests.Load())

			if tt.wantWait == 0 {
				_, second := read(t, store, "")
				require.Error(t, second)
				assert.EqualValues(t, 2, requests.Load(), "no wait: the next read goes out")

				return
			}

			// the answer that sets the hold and the reads that follow name the same instant, the one the store waits for
			until := now.Add(tt.wantWait).UTC().Format(time.RFC3339)
			assert.Contains(t, first.Error(), until)

			assert.NotContains(t, first.Error(), "capped")

			_, err = read(t, store, "")
			assertThrottled(t, err, until)

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, min(tt.wantWait, storekit.MaxHTTPRetryAfter), fetch.RetryAfter)
			assert.EqualValues(t, 1, requests.Load(), "no request while the store waits")

			clk.Advance(tt.wantWait - time.Nanosecond)

			_, err = read(t, store, "")
			require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)
			assert.EqualValues(t, 1, requests.Load(), "none before the time")

			clk.Advance(time.Nanosecond)

			_, err = read(t, store, "")
			require.Error(t, err)
			assert.EqualValues(t, 2, requests.Load(), "the first read after the time goes out")
		})
	}
}

// Reads from many goroutines while the store waits send no request.
func TestGitHubStore_Get_WaitsForTheResetConcurrently(t *testing.T) {
	t.Parallel()

	store, fake, clk := limited(t, nil)
	fake.Throttle(clk.Now().Add(time.Hour))

	_, err := read(t, store, "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

	const readers, rounds = 8, 25

	var (
		wg       sync.WaitGroup
		throttle atomic.Int64
	)

	for range readers {
		wg.Go(func() {
			for range rounds {
				_, readErr := read(t, store, "")
				if assert.ErrorIs(t, readErr, httpstore.ErrHTTPRateLimited) {
					throttle.Add(1)
				}
			}
		})
	}

	wg.Wait()

	assert.EqualValues(t, readers*rounds, throttle.Load())
	assert.Len(t, fake.Requests(), 1)
}

// Without the rate limit headers (a plain http connection) a Retry-After closes nothing: every read is asked.
func TestHTTPStore_Get_NoWaitWithoutRateLimitHeaders(t *testing.T) {
	t.Parallel()

	var requests atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set(headerRetryAfter, "600")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)

	store, err := httpstore.New(&httpstore.Config{BaseURL: srv.URL, Now: newGateClock().Now, Tracing: tracing.Providers{
		TracerProvider: nil,
		MeterProvider:  nil,
		Propagator:     nil,
	},
		DialContext:      nil,
		RoundTripper:     nil,
		Headers:          nil,
		Authorize:        nil,
		Reject:           nil,
		ListingBody:      nil,
		Client:           nil,
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		CABundlePEM:      nil,
		ConnectTimeout:   0,
		HeaderTimeout:    0,
		RequestTimeout:   0,
		MaxRetryAfter:    0,
		MaxRedirects:     0,
		MinTLSVersion:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	for range 3 {
		_, err = store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})
		require.Error(t, err)
	}

	assert.EqualValues(t, 3, requests.Load())
}

// A key that is a directory is a clear refusal that names the key, not a parse problem of a listing later.
func TestGitHubStore_Get_Directory(t *testing.T) {
	t.Parallel()

	store, fake, _ := limited(t, nil)
	fake.Dir("flagsets")

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "flagsets", Limit: httpLimit})
	require.ErrorIs(t, err, httpstore.ErrHTTPDirectory)
	assert.Contains(t, err.Error(), `"flagsets"`)
	assert.NotContains(t, err.Error(), ghPlanted)

	var fetch *objectstore.FetchError

	require.ErrorAs(t, err, &fetch)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.False(t, fetch.Retryable)

	_, err = read(t, store, "")
	require.NoError(t, err, "a file next to it is read")
}

// Only the media type that is set marks a directory; the parameters and the case of the header do not matter.
func TestHTTPStore_Get_DirectoryMedia(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		contentType string
		media       string
		wantDir     bool
	}{
		{name: "the type", contentType: mimeJSON, media: mimeJSON, wantDir: true},
		{name: "with a parameter", contentType: "application/json; charset=utf-8", media: mimeJSON, wantDir: true},
		{name: "in capitals", contentType: "Application/JSON", media: mimeJSON, wantDir: true},
		{name: "the raw type", contentType: "application/vnd.github.raw; charset=utf-8", media: mimeJSON},
		{name: "another type", contentType: "text/plain", media: mimeJSON},
		{name: "no type is set", contentType: mimeJSON},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tt.contentType)

				_, err := w.Write([]byte("[]"))
				assert.NoError(t, err)
			}))
			t.Cleanup(srv.Close)

			store, err := httpstore.New(
				&httpstore.Config{BaseURL: srv.URL, DirectoryMedia: tt.media, Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
					DialContext:      nil,
					RoundTripper:     nil,
					Headers:          nil,
					Authorize:        nil,
					Reject:           nil,
					Now:              nil,
					ListingBody:      nil,
					Client:           nil,
					Accept:           "",
					Query:            "",
					RemainingHeaders: nil,
					KeySuffix:        "",
					RateLimitPrefix:  "",
					CABundlePEM:      nil,
					ConnectTimeout:   0,
					HeaderTimeout:    0,
					RequestTimeout:   0,
					MaxRetryAfter:    0,
					MaxRedirects:     0,
					MinTLSVersion:    0,
					AllowCleartext:   false,
					RateLimitHeaders: false,
					KeyAsSegment:     false},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			_, err = store.Get(t.Context(), objectstore.GetRequest{Key: ghFileA, Limit: httpLimit})

			if tt.wantDir {
				require.ErrorIs(t, err, httpstore.ErrHTTPDirectory)

				return
			}

			require.NoError(t, err)
		})
	}
}

// A Retry-After wait keeps the bound of the store (MaxRetryAfter, at most 10 minutes by validation), whatever the
// header asks for; only the reset time is not bounded.
func TestHTTPStore_Get_RetryAfterKeepsItsBound(t *testing.T) {
	t.Parallel()

	const bound = 10 * time.Minute

	var requests atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set(headerRetryAfter, strconv.Itoa(int((2 * time.Hour).Seconds())))
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)

	clk := newGateClock()
	store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
		cfg.RateLimitHeaders, cfg.Now, cfg.MaxRetryAfter = true, clk.Now, bound
	})

	_, err := getHTTP(t.Context(), store, "a.yaml", "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

	until := clocktest.Instant().Add(bound).UTC().Format(time.RFC3339)
	assert.Contains(t, err.Error(), until)

	clk.Advance(bound - time.Nanosecond)

	_, err = getHTTP(t.Context(), store, "a.yaml", "")
	require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)
	assert.Contains(t, err.Error(), until)
	assert.EqualValues(t, 1, requests.Load())

	clk.Advance(time.Nanosecond)

	_, err = getHTTP(t.Context(), store, "a.yaml", "")
	require.Error(t, err)
	assert.EqualValues(t, 2, requests.Load())
}

// Two answers of requests that were in flight together propose two holds: the later one stays, and the error of the
// second answer names the hold in force (its instant), not the candidate of that answer. Nothing is capped, so the
// later reset time always stays.
func TestHTTPStore_Get_CrossingAnswersNameTheHoldInForce(t *testing.T) {
	t.Parallel()

	now := clocktest.Instant()
	far := 100 * 365 * 24 * time.Hour

	tests := []struct {
		name     string
		first    time.Duration
		second   time.Duration
		wantWait time.Duration
	}{
		{name: "50 then 10 minutes", first: 50 * time.Minute, second: 10 * time.Minute, wantWait: 50 * time.Minute},
		{name: "10 then 50 minutes", first: 10 * time.Minute, second: 50 * time.Minute, wantWait: 50 * time.Minute},
		{name: "a far hold then 10 minutes", first: far, second: 10 * time.Minute, wantWait: far},
		{name: "50 minutes then a far hold", first: 50 * time.Minute, second: far, wantWait: far},
		{name: "a far hold twice", first: far, second: far, wantWait: far},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			offsets := [2]time.Duration{tt.first, tt.second}
			release := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
			arrivals := make(chan struct{}, 2)

			var arrived atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				order := arrived.Add(1) - 1

				arrivals <- struct{}{}

				<-release[order]

				w.Header().Set(headerRemaining, "0")
				w.Header().Set(headerReset, strconv.FormatInt(now.Add(offsets[order]).Unix(), 10))
				w.WriteHeader(http.StatusForbidden)
			}))
			t.Cleanup(srv.Close)

			store := storeOn(t, srv.URL, func(cfg *httpstore.Config) {
				cfg.RateLimitHeaders, cfg.Now = true, newGateClock().Now
			})

			var errs [2]chan error

			// the requests are in flight together and are answered in the order of their arrival
			for i := range errs {
				errs[i] = make(chan error, 1)

				go func() {
					_, err := getHTTP(t.Context(), store, "a.yaml", "")
					errs[i] <- err
				}()

				<-arrivals
			}

			close(release[0])
			require.ErrorIs(t, <-errs[0], httpstore.ErrHTTPRateLimited)
			close(release[1])

			second := <-errs[1]
			require.ErrorIs(t, second, httpstore.ErrHTTPRateLimited)

			until := now.Add(tt.wantWait).UTC().Format(time.RFC3339)
			assert.Contains(t, second.Error(), until)

			assert.NotContains(t, second.Error(), "capped")

			_, later := getHTTP(t.Context(), store, "a.yaml", "")
			assertThrottled(t, later, until)
			assert.EqualValues(t, 2, arrived.Load(), "no request while the store waits")
		})
	}
}

// A reset time too far away to be a duration (the largest int64, 2 to the 62) is a hold with no end that is
// reached, not a time that is past: the next read sends no request.
func TestGitHubStore_Get_HugeResetTimeHolds(t *testing.T) {
	t.Parallel()

	for _, reset := range []int64{math.MaxInt64, 1 << 62} {
		t.Run(strconv.FormatInt(reset, 10), func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.Header().Set(headerRemaining, "0")
				w.Header().Set(headerReset, strconv.FormatInt(reset, 10))
				w.WriteHeader(http.StatusForbidden)
			}))
			t.Cleanup(srv.Close)

			store, err := newGitHubStore(
				&httpstore.GitHubConfig{RepositorySlug: ghSlug, Endpoint: srv.URL, Now: newGateClock().Now},
			)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			_, first := read(t, store, "")
			require.ErrorIs(t, first, httpstore.ErrHTTPRateLimited)

			_, second := read(t, store, "")
			require.ErrorIs(t, second, httpstore.ErrHTTPRateLimited)
			assert.EqualValues(t, 1, requests.Load(), "held: no second request")
		})
	}
}
