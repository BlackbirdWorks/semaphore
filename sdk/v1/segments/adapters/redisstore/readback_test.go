package redisstore_test

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// runRedisReadBack runs the read-back rows: the writer is redisstore, the relay side is the resolver in front of
// redissegment, both on a client that newClient makes for each row.
func runRedisReadBack(t *testing.T, newClient func(t *testing.T) *redis.Client) {
	t.Helper()

	caps := redissegment.Capabilities()

	segmentstest.RunReadBack(t, func(t *testing.T) (store.Store, segmentstest.RelaySide) {
		t.Helper()

		client := newClient(t)

		backend, err := redisstore.New(client)
		require.NoError(t, err)

		return backend, func(spec segmentstest.ReadBackSpec) segmentstest.ReadBack {
			def := &spec.Definition

			layout := redissegment.LayoutSet
			if def.Layout == segments.LayoutKeys {
				layout = redissegment.LayoutKeys
			}

			prov, provErr := redissegment.New(client, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments: map[string]redissegment.SegmentOptions{
					def.Name: {Key: def.Key, Layout: layout, VersionKey: def.VersionKey},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			})
			require.NoError(t, provErr)

			res, resErr := resolver.New(prov, &resolver.Options{
				MaxIDBytes: spec.MaxIDBytes,
				Default:    resolver.SegmentOptions{Normalize: spec.Normalize, NoCache: true, NoBreaker: true},
			})
			require.NoError(t, resErr)

			t.Cleanup(func() { assert.NoError(t, res.Shutdown(context.WithoutCancel(t.Context()))) })

			return segmentstest.NewRelayReadBack(res, prov.Members, def.Name, def.Layout)
		}
	}, segmentstest.WithReadBackCapabilities(&caps))
}

// The writer SDK writes through go-redis, the relay reads back through the resolver and the Redis provider: for each
// mode and layout, on the in-process server.
func TestStore_readBack(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	runRedisReadBack(t, func(t *testing.T) *redis.Client {
		t.Helper()

		return clientOf(t, srv.Addr())
	})
}
