package cache_test

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	flagFive = "flag-5"
)

func benchFlags(b *testing.B, n int) map[string]dto.DTO {
	b.Helper()

	return benchFlagsMap(b, n)
}

func benchFlagsMap(tb testing.TB, n int) map[string]dto.DTO {
	tb.Helper()

	buf := make([]byte, 0, n*128)
	for i := range n {
		buf = append(buf, fmt.Sprintf(`flag-%d:
  variations: {A: true, B: false}
  targeting:
    - query: key eq "user-%d"
      variation: A
  defaultRule:
    percentage: {A: 50, B: 50}
`, i, i)...)
	}

	var flags map[string]dto.DTO
	require.NoError(tb, yaml.Unmarshal(buf, &flags))

	return flags
}

// BenchmarkGetFlag measures the flag lookup done on every evaluation.
func BenchmarkGetFlag(b *testing.B) {
	for _, numFlags := range []int{10, 1000} {
		flags := benchFlags(b, numFlags)
		b.Run(fmt.Sprintf("flags=%d/serial", numFlags), func(b *testing.B) { benchGetFlagSerial(b, flags) })
		b.Run(fmt.Sprintf("flags=%d/parallel", numFlags), func(b *testing.B) { benchGetFlagParallel(b, flags) })
		b.Run(fmt.Sprintf("flags=%d/parallel-with-updates", numFlags), func(b *testing.B) {
			benchGetFlagParallelWithUpdates(b, flags)
		})
	}
}

// benchGetFlagSerial looks the flag up again and again on one goroutine.
func benchGetFlagSerial(b *testing.B, flags map[string]dto.DTO) {
	b.Helper()

	cacheMgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	cacheMgr.UpdateCache(b.Context(), flags, false)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		_, err := cacheMgr.GetFlag(flagFive)
		if err != nil {
			require.NoError(b, err)
		}
	}
}

// benchGetFlagParallel looks the flag up from all the cores.
func benchGetFlagParallel(b *testing.B, flags map[string]dto.DTO) {
	b.Helper()

	cacheMgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	cacheMgr.UpdateCache(b.Context(), flags, false)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := cacheMgr.GetFlag(flagFive)
			if err != nil {
				assert.NoError(b, err)

				return
			}
		}
	})
}

// benchGetFlagParallelWithUpdates looks the flag up from all the cores while another goroutine replaces the cache.
func benchGetFlagParallelWithUpdates(b *testing.B, flags map[string]dto.DTO) {
	b.Helper()

	cacheMgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	cacheMgr.UpdateCache(b.Context(), flags, false)

	var (
		stop atomic.Bool
		wg   sync.WaitGroup
	)
	wg.Go(func() {
		for !stop.Load() {
			cacheMgr.UpdateCache(b.Context(), flags, false)
		}
	})
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var cachedFlag flagdef.Flag

		for pb.Next() {
			var err error

			cachedFlag, err = cacheMgr.GetFlag(flagFive)
			if err != nil {
				assert.NoError(b, err)

				return
			}
		}

		_ = cachedFlag
	})
	b.StopTimer()
	stop.Store(true)
	wg.Wait()
}

// BenchmarkUpdateCache measures a reload that nobody is told about and that is not persisted.
func BenchmarkUpdateCache(b *testing.B) {
	flags := benchFlags(b, 1000)
	cacheMgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	cacheMgr.UpdateCache(b.Context(), flags, false)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		cacheMgr.UpdateCache(b.Context(), flags, false)
	}
}
