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

const unknownMetric = "semaphore_segment_unknown_total"

// TestColdStart_FirstRequestsOnAHealthyStore starts a relay with the default connection settings (lookup timeout of
// the provider: 100 ms) against a healthy store, waits for /readyz (what a load balancer does) and sends a burst of
// first requests at once.
//
// The relay promises that a ready relay has had the outcome of the first dial of its stores, so a healthy store is
// connected at that point and no request answers STORE_ERROR because the connection is missing (a connection that is
// dialled at the next retry tick is covered by the segmentstore test of the loop). It does not promise that a store
// call ends within the lookup timeout when the machine is starved: a request whose wait for the store ended first
// answers STORE_ERROR with the reason "waiting" or "timeout" of semaphore_segment_unknown_total, and the call it
// waited for may still end well, so no failed call is counted. The test therefore asserts that every STORE_ERROR of
// the burst is an unknown lookup, and that one with any other reason (the store failed, the breaker, a missing
// connection) comes with a failed store call. It logs how many there were.
func TestColdStart_FirstRequestsOnAHealthyStore(t *testing.T) {
	t.Setenv(serialMarker, "1")

	backend := startStore(t)
	backend.add(t, "aud", "alice")
	backend.add(t, "snap", "alice")

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	started := time.Now()
	r := startRig(t, &rigOptions{
		address: backend.address, settings: "forceSingleClient: true", resolver: chaosResolver(5),
		flags: chaosFlags, segments: chaosSegments,
	})

	require.Eventually(t, func() bool {
		code, _ := r.get(t, "/readyz")

		return code == http.StatusOK
	}, waitFor, tick, "the relay becomes ready")

	_, state := r.storeErrors(t)
	require.Equal(t, "connected", state, "a ready relay with a healthy store has its connection up")

	failedBefore, _ := r.metric(t, "semaphore_segment_store_failed_calls_total", nil)
	unknownBefore, _ := r.metric(t, unknownMetric, nil)
	waitEndedBefore := r.waitEndedUnknown(t)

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
	unknownAfter, _ := r.metric(t, unknownMetric, nil)
	waitEndedAfter := r.waitEndedUnknown(t)

	require.Eventually(t, func() bool {
		got, err := r.eval(lookupFlag, "alice")

		return err == nil && isMember(got)
	}, waitFor, tick, "a healthy store answers")

	assert.Zero(t, failed.Load(), "no request failed")

	assert.GreaterOrEqual(t, unknownAfter-unknownBefore, float64(storeErrs.Load()),
		"every STORE_ERROR is a lookup that stayed unknown, with a reason")

	// the caller left (waiting) or the shared call ran past its bound (timeout) without a failed call of the store: a
	// loaded machine. Any other reason is the store, the breaker or a missing connection, and a call failed for it.
	if unknownAfter-unknownBefore-(waitEndedAfter-waitEndedBefore) > 0 {
		assert.Greater(t, failedAfter, failedBefore,
			"an unknown lookup of a healthy, connected store, apart from a wait that ended, is a failed store call")
	}
}

// waitEndedUnknown is the number of lookups that stayed unknown because a wait ended: the caller left or the call of
// the store was not back in time.
func (r *rig) waitEndedUnknown(tb testing.TB) float64 {
	tb.Helper()

	return r.unknownBy(tb, "waiting") + r.unknownBy(tb, "timeout")
}

// unknownBy is the number of lookups that stayed unknown for one reason.
func (r *rig) unknownBy(tb testing.TB, reason string) float64 {
	tb.Helper()

	n, _ := r.metric(tb, unknownMetric, map[string]string{"reason": reason})

	return n
}
