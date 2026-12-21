//go:build docker && bench

package valkeysegment_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// containsProvider is a provider of BenchmarkContains with the name of its rows.
type containsProvider struct {
	prov segment.Provider
	name string
}

// BenchmarkContains compares the go-redis provider (type redis) and the valkey-go provider (type valkey) on one
// Valkey node, for 1, 10 and 100 ids of a set segment in one call, one caller and many concurrent callers, with
// the two pipelining modes of the valkey provider. Run it with -cpu 1,4,8 for the scaling of the parallel runs.
func BenchmarkContains(b *testing.B) {
	srv := startServerImage(b, valkeyImage)
	opt := srv.defaultOption() // both providers use their default connection and pool settings
	client := seed(b, opt)

	members := make([]string, 0, 50)
	for i := 0; i < 100; i += 2 {
		members = append(members, "id"+strconv.Itoa(i))
	}

	load(b, client, keyBeta, members...)

	providers := containsProviders(b, srv, opt)

	for _, size := range []int{1, 10, 100} {
		for _, each := range providers {
			b.Run(each.name+"/ids="+strconv.Itoa(size), func(b *testing.B) {
				benchContainsSerial(b, each.prov, size)
			})

			b.Run(each.name+"/ids="+strconv.Itoa(size)+"/parallel", func(b *testing.B) {
				benchContainsParallel(b, each.prov, size)
			})
		}
	}
}

// containsProviders dials the valkey provider in both pipelining modes and the redis provider on the same node.
func containsProviders(b *testing.B, srv *e2eServer, opt *valkey.ClientOption) []containsProvider {
	b.Helper()

	providers := make([]containsProvider, 0, 3)

	modes := []valkeysegment.Pipelining{
		valkeysegment.PipeliningAlways,
		valkeysegment.PipeliningAuto,
	}

	for _, mode := range modes {
		providers = append(providers, containsProvider{
			e2eProvider(b, opt, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{
					segBeta: {Key: keyBeta},
				},
				Timeout:    e2eTimeout,
				Pipelining: mode,
			}),
			"valkey-" + string(mode),
		})
	}

	redisProv, dialErr := redissegment.Dial(
		&redis.UniversalOptions{Addrs: []string{srv.address}},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			Segments:   map[string]redissegment.SegmentOptions{segBeta: {Key: keyBeta}}, Timeout: e2eTimeout,
		},
	)
	require.NoError(b, dialErr)
	//nolint:errcheck // best-effort cleanup in test teardown
	b.Cleanup(func() { _ = redisProv.Close() })

	return append(providers, containsProvider{redisProv, "redis"})
}

func benchContainsSerial(b *testing.B, prov segment.Provider, size int) {
	b.Helper()

	lookups := make([]segment.Lookup, size)
	for i := range lookups {
		lookups[i] = lk(segBeta, "id"+strconv.Itoa(i))
	}

	ctx := context.Background()

	require.NoError(b, prov.Contains(ctx, lookups)) // warm the connection

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		require.NoError(b, prov.Contains(ctx, lookups))
	}
}

func benchContainsParallel(b *testing.B, prov segment.Provider, size int) {
	b.Helper()

	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		lookups := make([]segment.Lookup, size)
		for i := range lookups {
			lookups[i] = lk(segBeta, "id"+strconv.Itoa(i))
		}

		for pb.Next() {
			if !assert.NoError(b, prov.Contains(ctx, lookups)) {
				return
			}
		}
	})
}

// BenchmarkContainsAtomic compares the atomic existence check (MULTI, EXISTS, SMISMEMBER, EXEC: four commands for a
// set) with the plain pair (EXISTS, SMISMEMBER) on one Valkey node, with MissingKey unknown.
func BenchmarkContainsAtomic(b *testing.B) {
	srv := startServerImage(b, valkeyImage)
	opt := srv.defaultOption()
	client := seed(b, opt)

	load(b, client, keyBeta, "id0", "id2", "id4")

	for _, mode := range []struct {
		name    string
		disable bool
	}{{name: "atomic"}, {name: "plain", disable: true}} {
		prov := e2eProvider(b, opt, &valkeysegment.Options{
			MissingKey: valkeysegment.MissingUnknown, Timeout: e2eTimeout, Atomic: new(!mode.disable),
			Segments: map[string]valkeysegment.SegmentOptions{segBeta: {Key: keyBeta}},
		})

		for _, size := range []int{1, 10, 100} {
			b.Run(mode.name+"/ids="+strconv.Itoa(size), func(b *testing.B) {
				lookups := make([]segment.Lookup, size)
				for i := range lookups {
					lookups[i] = lk(segBeta, "id"+strconv.Itoa(i))
				}

				ctx := context.Background()

				require.NoError(b, prov.Contains(ctx, lookups)) // warm the connection

				b.ReportAllocs()
				b.ResetTimer()

				for range b.N {
					require.NoError(b, prov.Contains(ctx, lookups))
				}
			})
		}
	}
}
