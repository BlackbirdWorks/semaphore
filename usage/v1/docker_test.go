//go:build docker

package usage_test

import (
	"testing"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// realMaker gives each test its own prefix on a shared real server.
func realMaker(option func() valkey.ClientOption) envMaker {
	return func(t *testing.T) env {
		t.Helper()

		return env{
			dial:   func() (valkey.Client, error) { return valkey.NewClient(option()) },
			prefix: prefixOf(t),
		}
	}
}

// runAll runs every scenario of the reader against a real server: the keys the real exporter wrote are read back.
func runAll(t *testing.T, maker envMaker) {
	t.Helper()

	t.Run("Total", func(t *testing.T) {
		t.Parallel()
		runTotal(t, maker)
	})
	t.Run("Totals", func(t *testing.T) {
		t.Parallel()
		runTotals(t, maker)
	})
	t.Run("Series", func(t *testing.T) {
		t.Parallel()
		runSeries(t, maker)
	})
	t.Run("Last", func(t *testing.T) {
		t.Parallel()
		runLast(t, maker)
	})
	t.Run("Odd", func(t *testing.T) {
		t.Parallel()
		runOdd(t, maker)
	})
	t.Run("Big", func(t *testing.T) {
		t.Parallel()
		runBig(t, maker, 5000)
	})
}

func TestReader_RealValkey(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)
	runAll(t, realMaker(srv.ValkeyOption))
}

func TestReader_RealCluster(t *testing.T) {
	t.Parallel()

	srv := segmenttest.StartCluster(t)
	runAll(t, realMaker(srv.ValkeyOption))
}
