//go:build docker

package valkeysegment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// A small set of a real Valkey is held whole: the size check and the scan are the only commands that the server sees
// for it, the lookups after them add none, and a change of one member for another of the same size is seen one period
// later.
func TestE2EHeldSet(t *testing.T) {
	t.Parallel()

	srv := startServerImage(t, valkeyImage)
	opt := srv.option(plainDial)
	client := seed(t, opt)

	load(t, client, keyBeta, "id1", "id2", "id3")

	prov := e2eProvider(
		t,
		opt,
		&valkeysegment.Options{
			MissingKey: valkeysegment.MissingNotMember,
			Timeout:    e2eTimeout,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.NoError(t, prov.Init(context.Background()))

	clk := &lruClock{now: clocktest.Instant()}

	res, err := resolver.New(prov, &resolver.Options{
		Now:      clk.Now,
		Segments: map[string]resolver.SegmentOptions{segBeta: {Hold: true, MaxEntries: 3}},
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, res.Shutdown(context.Background())) })

	beforeSMIs := calls(t, client, "smismember")
	beforeCard := calls(t, client, "scard")

	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), prov, prov))
	assert.Equal(t, 1, calls(t, client, "scard")-beforeCard, "one size check")

	ask := func() []segment.State {
		lookups := []segment.Lookup{lk(segBeta, "id1"), lk(segBeta, "id4")}
		require.NoError(t, res.Contains(context.Background(), lookups))

		return states(lookups)
	}

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, ask())
	assert.Equal(t, beforeSMIs, calls(t, client, "smismember"), "no lookup reached the server")

	// one member out and one in: the size is the same
	require.NoError(t, client.Do(t.Context(), client.B().Srem().Key(keyBeta).Member("id1").Build()).Error())
	load(t, client, keyBeta, "id4")

	clk.Advance(resolver.DefaultNegativeTTL)
	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), prov, prov))
	assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, ask())
	assert.Equal(t, beforeSMIs, calls(t, client, "smismember"), "still no lookup reached the server")

	// a set that grows past the capacity is looked up again
	load(t, client, keyBeta, "id5")
	clk.Advance(resolver.DefaultNegativeTTL)
	require.NoError(t, res.RefreshHeld(t.Context(), clk.Now(), prov, prov))
	assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, ask())
	assert.Equal(t, beforeSMIs+1, calls(t, client, "smismember"), "one lookup call for the two ids")
}
