//go:build bench

package valkeysegment_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// BenchmarkEvaluationLookups is one evaluation of a flag that names ten lookup segments, sets and member keys mixed:
// cold (no cache, one round trip to the store) and warm (every answer cached, none). It reports; nothing is asserted.
func BenchmarkEvaluationLookups(b *testing.B) {
	for _, cached := range []bool{false, true} {
		name := "cold"
		if cached {
			name = "warm"
		}

		b.Run(name, func(b *testing.B) {
			srv := newStubServer(b)
			segs := map[string]valkeysegment.SegmentOptions{}
			lookups := make([]segment.Lookup, 10)

			for i := range lookups {
				seg := "seg" + strconv.Itoa(i)
				lookups[i] = lk(seg, idAlice)

				if i%2 == 0 {
					segs[seg] = valkeysegment.SegmentOptions{Key: "s:{" + seg + "}"}
					srv.setMembers("s:{"+seg+"}", idAlice)
				} else {
					segs[seg] = valkeysegment.SegmentOptions{Layout: valkeysegment.LayoutKeys, Key: "k:" + seg + ":"}
					srv.setKey("k:" + seg + ":" + idAlice)
				}
			}

			prov := newProvider(
				b,
				srv,
				&valkeysegment.Options{
					Timeout:  callTimeout,
					Segments: segs,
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
					MissingKey:       "",
					Pipelining:       "",
					MaxIDBytes:       0,
					BlockingPipeline: 0,
					ConnWriteTimeout: 0,
					ConnectTimeout:   0,
					Retry:            false,
				},
			)
			res, err := resolver.New(
				prov,
				&resolver.Options{
					Now:     (&lruClock{now: clocktest.Instant()}).Now,
					Default: resolver.SegmentOptions{NoCache: !cached},
				},
			)
			require.NoError(b, err)

			b.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
				defer cancel()

				require.NoError(b, res.Shutdown(ctx))
			})

			require.NoError(b, res.Contains(context.Background(), lookups)) // warms the cache of the warm row

			b.ReportAllocs()

			for b.Loop() {
				require.NoError(b, res.Contains(context.Background(), lookups))
			}
		})
	}
}

// BenchmarkEvaluationOneLookup is one evaluation of a flag that names one lookup segment, a set or a member key, with
// no cache: one round trip to the store. It reports; nothing is asserted.
func BenchmarkEvaluationOneLookup(b *testing.B) {
	for _, layout := range []valkeysegment.Layout{valkeysegment.LayoutSet, valkeysegment.LayoutKeys} {
		b.Run(string(layout), func(b *testing.B) {
			srv := newStubServer(b)
			segs := map[string]valkeysegment.SegmentOptions{}
			lookups := []segment.Lookup{lk("seg", idAlice)}

			if layout == valkeysegment.LayoutKeys {
				segs["seg"] = valkeysegment.SegmentOptions{Layout: layout, Key: "k:seg:"}

				srv.setKey("k:seg:" + idAlice)
			} else {
				segs["seg"] = valkeysegment.SegmentOptions{Key: "s:{seg}"}

				srv.setMembers("s:{seg}", idAlice)
			}

			prov := newProvider(
				b,
				srv,
				&valkeysegment.Options{
					Timeout:  callTimeout,
					Segments: segs,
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
					MissingKey:       "",
					Pipelining:       "",
					MaxIDBytes:       0,
					BlockingPipeline: 0,
					ConnWriteTimeout: 0,
					ConnectTimeout:   0,
					Retry:            false,
				},
			)
			res, err := resolver.New(
				prov,
				&resolver.Options{
					Now:     (&lruClock{now: clocktest.Instant()}).Now,
					Default: resolver.SegmentOptions{NoCache: true},
				},
			)
			require.NoError(b, err)

			b.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
				defer cancel()

				require.NoError(b, res.Shutdown(ctx))
			})

			b.ReportAllocs()

			for b.Loop() {
				require.NoError(b, res.Contains(context.Background(), lookups))
			}
		})
	}
}

// BenchmarkContainsCluster is one call of one set lookup on a cluster client: one transaction, so one group. The
// recorder in front of the client counts what it sends and is the same before and after any change.
func BenchmarkContainsCluster(b *testing.B) {
	srv := loaded(b)

	client, err := valkey.NewClient(*srv.clientOption())
	require.NoError(b, err)
	b.Cleanup(client.Close)

	prov, err := valkeysegment.New(&recorder{Client: client, mode: valkey.ClientModeCluster}, atomicOptions(nil))
	require.NoError(b, err)

	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	ctx := context.Background()

	b.ReportAllocs()

	for b.Loop() {
		require.NoError(b, prov.Contains(ctx, lookups))
	}
}
