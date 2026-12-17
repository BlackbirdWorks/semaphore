package lrucache_test

import (
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/lrucache"
)

func benchKeys(count int) []string {
	keys := make([]string, count)
	for i := range keys {
		keys[i] = "user-" + strconv.Itoa(i)
	}

	return keys
}

// BenchmarkPutEvict measures Put on a full cache with keys it does not hold: every Put evicts.
func BenchmarkPutEvict(b *testing.B) {
	cch := lrucache.New(lrucache.Config{MaxEntries: 1024, Shards: 16, TTL: testTTL, NegativeTTL: testNegativeTTL})
	keys := benchKeys(1 << 14)

	for _, key := range keys[:2048] {
		cch.Put(key, segment.Member, base())
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		cch.Put(keys[i&(len(keys)-1)], segment.Member, base())
	}
}

// BenchmarkGetParallel measures Get of cached keys from every core.
func BenchmarkGetParallel(b *testing.B) {
	cch := lrucache.New(lrucache.Config{MaxEntries: 1 << 14, Shards: 16, TTL: testTTL, NegativeTTL: testNegativeTTL})
	keys := benchKeys(1 << 12)

	for _, key := range keys {
		cch.Put(key, segment.Member, base())
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			cch.Get(keys[i&(len(keys)-1)], base())
			i++
		}
	})
}

// BenchmarkPutParallel measures Put with eviction from every core.
func BenchmarkPutParallel(b *testing.B) {
	cch := lrucache.New(lrucache.Config{MaxEntries: 1024, Shards: 16, TTL: testTTL, NegativeTTL: testNegativeTTL})
	keys := benchKeys(1 << 14)

	var seed atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := int(seed.Add(977))
		for pb.Next() {
			cch.Put(keys[i&(len(keys)-1)], segment.Member, base())
			i++
		}
	})
}
