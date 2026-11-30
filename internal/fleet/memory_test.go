package fleet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	// memSwaps and memRequests are the swaps and the requests of the small run; the full run does fewer swaps, each is
	// slower.
	memSwaps     = 24
	memSwapsFull = 6
	memRequests  = 2000
	// memWarm is the number of swaps that bring the relay to its steady state before the reference is taken: the first
	// swap allocates caches and pools that a later one reuses.
	memWarm = 2
	// memMarginPercent is the growth that the heap may show after the reference, as a share of the heap of one
	// generation. A leak of retired generations grows by 100% of it with each swap, so the bound fails at the first one
	// or two swaps beyond it.
	memMarginPercent = 25
	percent          = 100
	// memRefreshPercent is the heap that a refresh may hold above the one after a request, as a share of the heap of one
	// generation: the retired generation was about a sixth of it.
	memRefreshPercent = 5
)

// heapNow is the heap that is live after a full collection. The collection runs twice: the first one may queue
// finalizers whose objects the second one frees.
func heapNow() uint64 {
	runtime.GC()
	runtime.GC()

	var ms runtime.MemStats

	runtime.ReadMemStats(&ms)

	return ms.HeapAlloc
}

// bulkAll sends one OFREP bulk request for the first context of every flag set and reads the answer.
func bulkAll(ctx context.Context, client *http.Client, base string, flt *fleet.Fleet) error {
	for _, set := range flt.Sets {
		evc := &set.Contexts[0]

		data, err := json.Marshal(map[string]any{
			bodyContext: ofrepContext(evc),
		})
		if err != nil {
			return fmt.Errorf("encode: %w", err)
		}

		req, err := http.NewRequestWithContext(
			ctx,
			http.MethodPost,
			base+"/ofrep/v1/evaluate/flags",
			bytes.NewReader(data),
		)
		if err != nil {
			return fmt.Errorf("request: %w", err)
		}

		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Api-Key", set.APIKey)

		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("send: %w", err)
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return &statusError{Code: resp.StatusCode}
		}
	}

	return nil
}

// TestFleet_Memory measures the heap of the relay on the fleet and checks that it stays bounded: it does not grow with
// the number of requests or with the number of generation swaps (a retired generation is released). The heap is read
// after a forced collection at checkpoints, and the bound comes from the measured size of one generation.
//
// The test is not parallel on purpose: the heap that it reads is the one of the process, so no other test may run in
// it meanwhile (a parallel test would wait for this one). Nothing is asserted about time.
func TestFleet_Memory(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the heap of the process is the measure

	size := sizeFromEnv(t)
	swaps := memSwaps

	if size.Name == fleet.NameFull {
		swaps = memSwapsFull
	}

	flt, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: size, Seed: seed})
	require.NoError(t, err)

	store := openFile(t)
	pub, err := s3publish.New(
		store.api,
		&s3publish.Config{Bucket: store.bucket, Channel: channel, Connection: connection},
	)
	require.NoError(t, err)

	_, err = publish(t.Context(), pub, flt, fleet.First)
	require.NoError(t, err)

	before := heapNow() // the generator and the documents of the test are in it: they are not the relay

	rel, err := relay.StartDocument(fleet.Bootstrap(store.connection, pub.ManifestKey(), channel), nil,
		&relay.Options{Listen: true, ReadySeconds: readySeconds})
	require.NoError(t, err)

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
	defer func() {
		client.CloseIdleConnections()
		rel.Close()
	}()

	require.NoError(t, bulkAll(t.Context(), client, rel.BaseURL, flt))

	afterFirst := heapNow()
	require.Greater(t, afterFirst, before, "the relay holds its first generation")

	generation := afterFirst - before
	t.Logf("relay with %d flag sets, %d flags: %d bytes (%.0f per flag set, %.0f per flag)", size.FlagSets, flt.Flags(),
		generation, float64(generation)/float64(size.FlagSets), float64(generation)/float64(flt.Flags()))

	margin := generation * memMarginPercent / percent

	swap := func(n int) {
		gen := fleet.First
		if n%2 == 1 {
			gen = fleet.Reload
		}

		_, pubErr := publish(t.Context(), pub, flt, gen)
		require.NoError(t, pubErr)

		_, refErr := rel.Refresh(t.Context())
		require.NoError(t, refErr)
	}

	for n := range memWarm {
		swap(n)
		require.NoError(t, bulkAll(t.Context(), client, rel.BaseURL, flt))
	}

	reference := heapNow()
	peak := reference

	for n := memWarm; n < swaps; n++ {
		swap(n)
		require.NoError(t, bulkAll(t.Context(), client, rel.BaseURL, flt))

		peak = max(peak, heapNow())
	}

	t.Logf("heap after %d swaps: reference %d, peak %d, growth %.0f (bound %d)", swaps, reference, peak,
		float64(peak)-float64(reference), margin)

	assert.LessOrEqual(t, peak, reference+margin, "the heap grew with the swaps: retired generations are not released")

	// requests: many more of them on the same generation do not grow the heap
	for range memRequests / len(flt.Sets) {
		require.NoError(t, bulkAll(t.Context(), client, rel.BaseURL, flt))
	}

	afterRequests := heapNow()
	t.Logf("heap after the requests: %d (reference %d)", afterRequests, reference)

	assert.LessOrEqual(t, afterRequests, reference+margin, "the heap grew with the requests")

	// right after a refresh, before any request meets the new generation: the generation that was retired is already
	// released (the adapter makes its views when the runtime is stored), so the heap is the one of a relay that was asked
	// since, not one retired generation higher
	swap(swaps)

	afterRefresh := heapNow()

	require.NoError(t, bulkAll(t.Context(), client, rel.BaseURL, flt))

	afterAsked := heapNow()
	t.Logf("heap right after a refresh: %d, after a request to every flag set: %d", afterRefresh, afterAsked)

	assert.LessOrEqual(t, afterRefresh, afterAsked+generation*memRefreshPercent/percent,
		"the retired generation is still held until a request meets the new one")

	// the generator is part of the reference: it must stay live up to here, or its release would hide a growth
	runtime.KeepAlive(flt)
}
