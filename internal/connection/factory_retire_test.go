package connection_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
)

var (
	errNoNetwork = errors.New("no network in this test")
	errNilClient = errors.New("no client and no error")
)

// idleCloser is a transport that counts the CloseIdleConnections calls: the factory calls it when it drops or
// replaces the client it built on the transport.
type idleCloser struct {
	closed atomic.Int32
}

func (*idleCloser) RoundTrip(*http.Request) (*http.Response, error) { return nil, errNoNetwork }
func (c *idleCloser) CloseIdleConnections()                         { c.closed.Add(1) }

// TestFactory_RetiredConnection: what a caller gets after its connection left the factory (removed, dropped by a
// reload, replaced): nothing is built for the connection that is gone; the caller gets an unknown connection
// error, or the client of the entry that took the name over; and the client that was built before is closed.
func TestFactory_RetiredConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retire     func(*connection.Factory) error
		wantBuilds map[string]int
		wantErr    error
		name       string
		wantClosed int32
		built      bool
	}{
		{
			name:       "removed",
			retire:     removeFrom("a"),
			wantErr:    connection.ErrUnknownConnection,
			wantBuilds: map[string]int{},
		},
		{
			name:       "dropped by a reload",
			retire:     func(f *connection.Factory) error { return f.Replace(map[string]connection.Spec{}) },
			wantErr:    connection.ErrUnknownConnection,
			wantBuilds: map[string]int{},
		},
		{
			name: "removed and added again",
			retire: func(f *connection.Factory) error {
				f.Remove("a")

				return f.Set("a", testS3())
			},
			wantBuilds: map[string]int{"a": 1},
		},
		{
			name: "replaced by a changed spec",
			retire: func(f *connection.Factory) error {
				return f.Set("a", other(func(s *connection.S3Spec) { s.Bucket = "other" }))
			},
			wantBuilds: map[string]int{"a": 1},
		},
		{
			name:       "removed after it was built: its idle connections are closed",
			built:      true,
			retire:     removeFrom("a"),
			wantErr:    connection.ErrUnknownConnection,
			wantBuilds: map[string]int{"a": 1},
			wantClosed: 1,
		},
		{
			name:  "replaced after it was built: the old client is closed, a new one is built",
			built: true,
			retire: func(f *connection.Factory) error {
				return f.Set("a", other(func(s *connection.S3Spec) { s.Bucket = "other" }))
			},
			wantBuilds: map[string]int{"a": 2},
			wantClosed: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := &idleCloser{}
			fac := connection.New(connection.WithRoundTripper(transport))
			require.NoError(t, fac.Set("a", testS3()))

			if tt.built {
				_, err := fac.S3(t.Context(), "a")
				require.NoError(t, err)
			}

			require.NoError(t, tt.retire(fac))

			client, err := fac.S3(t.Context(), "a")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, client)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, client)
			}

			assert.Equal(t, tt.wantBuilds, fac.Builds())
			assert.Equal(t, tt.wantClosed, transport.closed.Load())
		})
	}
}

// TestFactory_RetireRacesBuild: callers build the client of a connection while it is replaced and removed over
// and over. Every caller gets a client or an unknown connection error, and nothing is built on an entry that
// already left: at the end every build has been closed by a retirement (a build that raced with the retirement
// of its entry, and was not closed, would leave the count of closes below the count of builds).
func TestFactory_RetireRacesBuild(t *testing.T) {
	t.Parallel()

	const callers, rounds = 4, 300

	transport := &idleCloser{}
	fac := connection.New(connection.WithRoundTripper(transport))
	require.NoError(t, fac.Set("a", testS3()))

	var wg sync.WaitGroup

	bad := make([]error, callers)

	for idx := range callers {
		wg.Go(func() {
			for range rounds {
				client, err := fac.S3(t.Context(), "a")

				switch {
				case err != nil && !errors.Is(err, connection.ErrUnknownConnection):
					bad[idx] = err
				case err == nil && client == nil:
					bad[idx] = errNilClient
				}
			}
		})
	}

	wg.Go(func() {
		for round := range rounds {
			if round%3 == 0 {
				fac.Remove("a")
			}

			_ = fac.Set("a", other(func(s *connection.S3Spec) {
				s.Bucket = []string{"one", "two"}[round%2]
			}))
		}
	})

	wg.Wait()

	for _, err := range bad {
		require.NoError(t, err)
	}

	fac.Remove("a")
	assert.Equal(t, int32(fac.Builds()["a"]), transport.closed.Load(), "every build was closed")
}

// TestTransport_HasNoProxy checks the transport the factory builds, for several settings of the spec. It does
// not read HTTP_PROXY: the standard library resolves the proxy environment once per process, so a test that sets
// it passes or fails depending on which test ran first. The property is that the transport has no proxy
// function at all, so no process setting can route a connection through one; the second server below would
// only be reached by a proxy, and a request through the production transport reaches the target.
func TestTransport_HasNoProxy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate          func(*connection.S3Spec)
		name            string
		wantHeaderLimit time.Duration
	}{
		{name: "defaults", mutate: func(*connection.S3Spec) {}},
		{
			name:            "request timeout",
			mutate:          func(s *connection.S3Spec) { s.RequestTimeout = 3 * time.Second },
			wantHeaderLimit: 3 * time.Second,
		},
		{name: "connect timeout", mutate: func(s *connection.S3Spec) { s.ConnectTimeout = time.Second }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var targetHits, proxyHits atomic.Int32

			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				targetHits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(target.Close)

			proxy := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { proxyHits.Add(1) }))
			t.Cleanup(proxy.Close)

			fac := connection.New()
			spec := testS3()
			spec.Endpoint = target.URL
			tt.mutate(spec)
			require.NoError(t, fac.Set("a", spec))

			client, err := fac.S3(t.Context(), "a")
			require.NoError(t, err)

			httpClient, ok := client.Options().HTTPClient.(*http.Client)
			require.True(t, ok)

			transport, ok := httpClient.Transport.(*http.Transport)
			require.True(t, ok)
			assert.Nil(t, transport.Proxy)
			assert.Equal(t, tt.wantHeaderLimit, transport.ResponseHeaderTimeout)

			_, err = client.HeadObject(t.Context(), headInput())
			require.NoError(t, err)
			assert.Equal(t, int32(1), targetHits.Load())
			assert.Equal(t, int32(0), proxyHits.Load())
		})
	}
}

func headInput() *s3.HeadObjectInput {
	return &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}
}
