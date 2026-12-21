package mongodial_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/mongodial"
)

func TestKind_Plan_LookupBound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		extra string
		want  time.Duration
	}{
		{name: "the default of every kind", want: 100 * time.Millisecond},
		{name: "the setting of the connection", extra: "    lookupTimeout: 250ms\n", want: 250 * time.Millisecond},
		{name: "not tied to the request timeout", extra: "    timeouts: {request: 7s}\n", want: 100 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn, opts := connection(t, tt.extra)

			plan := mongodial.New().Plan(conn, &segmentstore.Env{Secrets: opts})

			assert.Equal(t, tt.want, plan.LookupBound)
		})
	}
}

// A server that never answers: the call of a segment waits for the first connection no longer than lookupTimeout, and
// then fails as not connected, which is the state Unknown of the segment. The wait is the timer that the test ends; the
// connect timeout, far above it, is not what ends the call.
func TestConnections_HungServerEndsTheCallAtTheLookupBound(t *testing.T) {
	t.Parallel()

	// a server that accepts the connection and never says a word
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	entered := make(chan struct{}, 1)

	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close() })

			select {
			case entered <- struct{}{}:
			default:
			}
		}
	}()

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = lis.Close() })

	doc := "version: 2\nconnections:\n  db:\n    type: mongodb\n    database: " + database + "\n" +
		"    uri: {fromEnv: " + uriEnv + "}\n    lookupTimeout: 10ms\n    timeouts: {request: 10m}\n"
	secrets := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		if name == uriEnv {
			return "mongodb://" + lis.Addr().String(), true
		}

		return "", false
	}}

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	waits := make(chan chan time.Time, 1)
	durations := make(chan time.Duration, 1)

	kinds, err := segmentstore.NewKinds(mongodial.New())
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: kinds, Secrets: secrets,
		Timer: func(d time.Duration) <-chan time.Time {
			tick := make(chan time.Time, 1)

			durations <- d

			waits <- tick

			return tick
		},
	})

	binding, err := conns.Bind("db", []segmentruntime.BoundDefinition{{Name: segBeta}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	<-entered

	result := make(chan error, 1)

	go func() {
		for _, err := range binding.Source.Members(t.Context(), segBeta) {
			result <- err

			return
		}

		result <- nil
	}()

	assert.Equal(t, 10*time.Millisecond, <-durations)

	(<-waits) <- time.Time{}

	require.ErrorIs(t, <-result, segmentstore.ErrNotConnected)
}
