package resolver_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// answerAll answers every lookup NotMember and keeps no record of the calls, so that the cost of a benchmark does
// not grow with its own history.
type answerAll struct{ segment.NoCapabilities }

func benchLookups(count int) []segment.Lookup {
	lookups := make([]segment.Lookup, count)
	for i := range lookups {
		lookups[i] = lk(segBeta, "id"+strconv.Itoa(i))
	}

	return lookups
}

func BenchmarkResolverHit(b *testing.B) {
	res, err := resolver.New(betaStore(), &resolver.Options{})
	require.NoError(b, err)

	lookups := benchLookups(8)
	ctx := context.Background()

	require.NoError(b, res.Contains(ctx, lookups))
	b.ReportAllocs()

	for b.Loop() {
		//nolint:errcheck // benchmark measures steady-state call
		_ = res.Contains(ctx, lookups)
	}
}

func (answerAll) Contains(_ context.Context, lookups []segment.Lookup) error {
	for i := range lookups {
		lookups[i].State = segment.NotMember
	}

	return nil
}

func BenchmarkResolverMiss(b *testing.B) {
	for _, count := range []int{1, 8} {
		b.Run(strconv.Itoa(count)+"lookups", func(b *testing.B) {
			res, err := resolver.New(answerAll{}, &resolver.Options{Default: resolver.SegmentOptions{NoCache: true}})
			require.NoError(b, err)

			lookups := benchLookups(count)
			ctx := context.Background()

			b.ReportAllocs()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_ = res.Contains(ctx, lookups)
			}
		})
	}
}

// BenchmarkResolverHitParallel compares one lock with sixteen under contention: run with -cpu 1,4,8.
func BenchmarkResolverHitParallel(b *testing.B) {
	for _, shards := range []int{1, 16} {
		b.Run(strconv.Itoa(shards)+"shards", func(b *testing.B) {
			res, err := resolver.New(betaStore(), &resolver.Options{Default: resolver.SegmentOptions{Shards: shards}})
			require.NoError(b, err)

			ctx := context.Background()

			require.NoError(b, res.Contains(ctx, benchLookups(64)))
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				lookups := benchLookups(8)
				for pb.Next() {
					//nolint:errcheck // benchmark measures steady-state call
					_ = res.Contains(ctx, lookups)
				}
			})
		})
	}
}

func BenchmarkResolverBreakerOpen(b *testing.B) {
	store := &fakeStore{fail: errStore}
	res, err := resolver.New(
		store,
		&resolver.Options{Default: resolver.SegmentOptions{BreakerFailures: 1, NoCache: true}},
	)
	require.NoError(b, err)

	ctx := context.Background()
	lookups := benchLookups(1)

	//nolint:errcheck // benchmark measures steady-state call
	_ = res.Contains(ctx, lookups) // opens the breaker

	b.ReportAllocs()

	for b.Loop() {
		//nolint:errcheck // benchmark measures steady-state call
		_ = res.Contains(ctx, lookups)
	}
}

// BenchmarkCountersObserve is what the observer costs per call of the resolver and per segment: atomics, no allocation.
func BenchmarkCountersObserve(b *testing.B) {
	counters := &resolver.Counters{}
	call := resolver.CallObservation{Lookups: 2, Hits: 1, Misses: 1, Unknown: 1, Duration: time.Millisecond}
	seg := resolver.SegmentObservation{
		Segment: "audience",
		Lookups: 2,
		Hits:    1,
		Misses:  1,
		Unknown: 1,
		Failure: resolver.ReasonStore,
	}

	b.ReportAllocs()

	for b.Loop() {
		counters.ObserveCall(call)
		counters.ObserveSegment(seg)
	}
}
