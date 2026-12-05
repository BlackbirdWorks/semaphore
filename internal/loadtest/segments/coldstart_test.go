//go:build docker

package segments_test

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestColdStart_FirstRequestsOnAHealthyStore starts a relay with the default connection settings (lookup timeout of
// the provider: 100 ms) against a healthy store, waits for /readyz (what a load balancer does) and sends a burst of
// first requests at once.
//
// The relay promises that a ready relay has had the outcome of the first dial of its stores, so a healthy store is
// connected at that point and no request answers STORE_ERROR because the connection is missing (a connection that is
// dialled at the next retry tick is covered by the segmentstore test of the loop). It does not promise that a store
// call ends within the lookup timeout when the machine is starved: a call that is overdue answers STORE_ERROR, and
// the relay counts it as a failed store call. The test therefore asserts that every STORE_ERROR of the burst is
// accounted for by a failed store call, and logs how many there were.
func TestColdStart_FirstRequestsOnAHealthyStore(t *testing.T) {
	t.Setenv(serialMarker, "1")

	backend := startStore(t)
	backend.add(t, "aud", "alice")
	backend.add(t, "snap", "alice")

	started := time.Now()
	r := startRig(t, &rigOptions{
		address: backend.address, settings: "forceSingleClient: true", resolver: chaosResolver(5),
		flags: chaosFlags, segments: chaosSegmentsEvery(versionEvery),
	})

	require.Eventually(t, func() bool {
		code, _ := r.get(t, "/readyz")

		return code == http.StatusOK
	}, waitFor, tick, "the relay becomes ready")

	_, state := r.storeErrors(t)
	require.Equal(t, "connected", state, "a ready relay with a healthy store has its connection up")

	failedBefore, _ := r.metric(t, "semaphore_segment_store_failed_calls_total", nil)

	const burst = 100

	var (
		wg        sync.WaitGroup
		storeErrs atomic.Int64
		failed    atomic.Int64
	)

	for range burst {
		wg.Go(func() {
			got, err := r.eval(lookupFlag, "alice")
			if err != nil {
				failed.Add(1)

				return
			}

			if isStoreErr(got) {
				storeErrs.Add(1)
			}
		})
	}

	wg.Wait()
	t.Logf("burst of %d first requests %s after the relay started: %d STORE_ERROR, %d failed", burst,
		time.Since(started).Round(time.Millisecond), storeErrs.Load(), failed.Load())

	failedAfter, _ := r.metric(t, "semaphore_segment_store_failed_calls_total", nil)

	require.Eventually(t, func() bool {
		got, err := r.eval(lookupFlag, "alice")

		return err == nil && isMember(got)
	}, waitFor, tick, "a healthy store answers")

	assert.Zero(t, failed.Load(), "no request failed")

	if storeErrs.Load() > 0 {
		assert.Greater(t, failedAfter, failedBefore,
			"a STORE_ERROR of a healthy, connected store is a store call that ended overdue, not a missing connection")
	}
}
