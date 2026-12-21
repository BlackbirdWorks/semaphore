//go:build docker && bench

package valkeyexporter_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// BenchmarkExporter_Export_TenThousandFlagsRealServer reports the time of one flush of 10,000 flags against a real
// server, and the longest answer time of a PING loop of another client during the benchmark: what a lookup that waits
// behind the flush would see. Report only.
func BenchmarkExporter_Export_TenThousandFlagsRealServer(b *testing.B) {
	srv := segmenttest.StartServer(b, segmenttest.ValkeyImage)

	exp := &valkeyexporter.Exporter{
		Dial:      func() (valkey.Client, error) { return valkey.NewClient(srv.ValkeyOption()) },
		KeyPrefix: "u", HourlyRetention: hourlyDefault, DailyRetention: hourlyDefault, Now: now,
	}

	//nolint:errcheck // benchmark measures steady-state call
	b.Cleanup(func() { _ = exp.Close() })

	pinger, err := valkey.NewClient(srv.ValkeyOption())
	require.NoError(b, err)

	b.Cleanup(pinger.Close)

	events := tenThousand(now().Add(-time.Minute), 0, 10_000)
	stop := make(chan struct{})

	var (
		wg      sync.WaitGroup
		longest time.Duration
	)

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}

			begun := clock.Start()

			if pinger.Do(b.Context(), pinger.B().Ping().Build()).Error() != nil {
				return
			}

			longest = max(longest, clock.Since(begun))
		}
	})

	b.ResetTimer()

	for range b.N {
		require.NoError(b, exp.Export(b.Context(), events))
	}

	b.StopTimer()
	close(stop)
	wg.Wait()

	b.ReportMetric(float64(longest.Microseconds()), "ping-max-us")
}
