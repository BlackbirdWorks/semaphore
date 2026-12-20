//go:build docker

package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/testproxy"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// An endpoint that moves to another server (a Global Datastore or ElastiCache failover: the address stays, the primary
// behind it changes) does not need a restart of the relay, and no lookup is ever answered wrongly on the way. The
// primary and a replica run in containers (REPLICAOF), the endpoint is a TCP proxy. A member that is in both servers
// stays a member in every answer; a user that is in neither is never a member; a lookup that fails is typed and
// Unknown. After the flip the provider reads again, within a bounded wait (a loop, not a sleep).
func TestE2E_TheEndpointMovesToThePromotedReplica(t *testing.T) {
	t.Parallel()

	const (
		recoverBound = 60 * time.Second
		bob          = "bob"
		nobody       = "nobody"
	)

	ctx := t.Context()

	primary, err := redis.Run(ctx, valkeyImage)
	testcontainers.CleanupContainer(t, primary)
	require.NoError(t, err)

	replica, err := redis.Run(ctx, valkeyImage)
	testcontainers.CleanupContainer(t, replica)
	require.NoError(t, err)

	primaryAddr, err := primary.Endpoint(ctx, "")
	require.NoError(t, err)

	replicaAddr, err := replica.Endpoint(ctx, "")
	require.NoError(t, err)

	primaryIP, err := primary.ContainerIP(ctx)
	require.NoError(t, err)

	admin := func(addr string) valkey.Client {
		client, clientErr := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{addr}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
		require.NoError(t, clientErr)
		t.Cleanup(client.Close)

		return client
	}

	onPrimary, onReplica := admin(primaryAddr), admin(replicaAddr)

	require.NoError(t, onReplica.Do(ctx, onReplica.B().Replicaof().Host(primaryIP).Port(6379).Build()).Error())
	load(t, onPrimary, keyBeta, idAlice)

	require.Eventually(t, func() bool {
		ok, memberErr := onReplica.Do(ctx, onReplica.B().Sismember().Key(keyBeta).Member(idAlice).Build()).AsBool()

		return memberErr == nil && ok
	}, recoverBound, 50*time.Millisecond, "the replica follows the primary")

	proxy, err := testproxy.Start(primaryAddr)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	opt := &valkey.ClientOption{
		InitAddress: []string{proxy.Addr()}, DisableCache: true, ForceSingleClient: true, ConnWriteTimeout: time.Second,
		DialCtxFn: func(ctx context.Context, addr string, dialer *net.Dialer, _ *tls.Config) (net.Conn, error) {
			return plainDial(ctx, addr, dialer)
		},
	}

	prov := e2eProvider(t, opt, &valkeysegment.Options{
		MissingKey: valkeysegment.MissingUnknown, Timeout: time.Second, Pipelining: valkeysegment.PipeliningAuto,
		Segments: nil,
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
	require.NoError(t, prov.Init(ctx))

	ask := func() ([]segment.State, error) {
		lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, nobody), lk(segBeta, bob)}
		lookupErr := prov.Contains(ctx, lookups)

		return states(lookups), lookupErr
	}

	got, err := ask()
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.NotMember}, got)

	// the flip: the replica is promoted, bob joins on the new primary, the old primary is gone, the endpoint moves
	require.NoError(t, onReplica.Do(ctx, onReplica.B().Replicaof().No().One().Build()).Error())
	load(t, onReplica, keyBeta, bob)
	require.NoError(t, primary.Stop(ctx, nil))
	proxy.SetTarget(replicaAddr)
	proxy.Cut()

	begun := time.Now()

	var answered int

	for time.Since(begun) < recoverBound && answered < 3 {
		got, err = ask()
		if err != nil {
			assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown, segment.Unknown}, got,
				"a failed lookup is never an answer")

			continue
		}

		answered++

		assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.Member}, got,
			"an answer after the flip comes from the new primary")
	}

	require.GreaterOrEqual(t, answered, 3, "the provider reads again without a restart")
	t.Logf("the first answer after the flip came %s after it", time.Since(begun))
}
