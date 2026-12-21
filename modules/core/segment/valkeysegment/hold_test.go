package valkeysegment_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	holdSetKey  = "s:{small}"
	holdSegName = "small"
	holdKeysSeg = "bykey"
	holdPeriod  = 5 * time.Second // the negative TTL of the default: the shorter of the two lifetimes
)

// holdRig is a resolver that may hold the set of one segment, over a provider over the stub server.
type holdRig struct {
	srv  *stubServer
	prov *valkeysegment.Provider
	res  *resolver.Resolver
	clk  *lruClock
}

func newHoldRig(t *testing.T, maxEntries int, missing valkeysegment.MissingKey, ids ...string) *holdRig {
	t.Helper()

	rig := &holdRig{srv: newStubServer(t), clk: &lruClock{now: clocktest.Instant()}}

	if len(ids) > 0 {
		rig.srv.setMembers(holdSetKey, ids...)
	}

	rig.prov = newProvider(t, rig.srv, &valkeysegment.Options{
		MissingKey: missing, Timeout: callTimeout,
		Segments: map[string]valkeysegment.SegmentOptions{
			holdSegName: {Layout: valkeysegment.LayoutSet, Key: holdSetKey},
			holdKeysSeg: {Layout: valkeysegment.LayoutKeys, Key: "k:bykey:"},
		},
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
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})

	res, err := resolver.New(rig.prov, &resolver.Options{
		Now: rig.clk.Now,
		Segments: map[string]resolver.SegmentOptions{
			holdSegName: {Hold: true, MaxEntries: maxEntries, Missing: missing},
		},
	})
	require.NoError(t, err)

	rig.res = res

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		require.NoError(t, res.Shutdown(ctx))
	})

	return rig
}

// lookupTrips is what reached the server for lookups: the membership commands, one for each call that asked (the
// existence check that can follow a lookup of a missing set runs after the answer, so it is not counted).
func (r *holdRig) lookupTrips() int { return r.srv.count("smismember") }

func (r *holdRig) ask(t *testing.T, ids ...string) []segment.State {
	t.Helper()

	lookups := make([]segment.Lookup, len(ids))
	for i, id := range ids {
		lookups[i] = segment.Lookup{Segment: holdSegName, ID: id}
	}

	require.NoError(t, r.res.Contains(context.Background(), lookups))

	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

func TestHeldSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		missing     valkeysegment.MissingKey
		members     []string
		wantStates  []segment.State
		maxEntries  int
		wantTrips   int
		wantScans   int
		wantMembers int
		wantHeld    bool
	}{
		{
			name: "a small set is read and then answers with no round trip", members: []string{idAlice, idCarol},
			maxEntries: 2, wantStates: []segment.State{segment.Member, segment.NotMember}, wantHeld: true,
			wantScans: 1, wantMembers: 2,
		},
		{
			name: "a set over the capacity keeps one round trip per lookup", members: []string{idAlice, idCarol},
			maxEntries: 1, wantStates: []segment.State{segment.Member, segment.NotMember}, wantTrips: 1,
		},
		{
			name: "a missing set is held empty when it means no member", maxEntries: 2,
			wantStates: []segment.State{segment.NotMember, segment.NotMember}, wantHeld: true,
		},
		{
			name: "a missing set that means unknown is asked", maxEntries: 2,
			missing:    valkeysegment.MissingUnknown,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantTrips:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHoldRig(t, tt.maxEntries, tt.missing, tt.members...)

			require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clk.Now(), rig.prov, rig.prov))
			assert.Equal(t, 1, rig.srv.count("scard"), "one size check")
			assert.Equal(t, tt.wantScans, rig.srv.count("sscan"), "pages read")

			assert.Equal(t, tt.wantStates, rig.ask(t, idAlice, idZed))
			assert.Equal(t, tt.wantTrips, rig.lookupTrips(), "the lookups that reached the server")

			status := rig.res.Status().Segments[holdSegName]
			assert.Equal(t, tt.wantHeld, status.Held)
			assert.Equal(t, tt.wantMembers, status.HeldMembers)
		})
	}
}

// A member that is added and one that is removed in one step leave the size as it was: the set is read again every
// period, so the change is seen after one period and not before.
func TestHeldSet_EqualSizeChangeIsSeenAfterOnePeriod(t *testing.T) {
	t.Parallel()

	rig := newHoldRig(t, 3, "", idAlice, idCarol)
	require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clk.Now(), rig.prov, rig.prov))

	rig.srv.removeMember(holdSetKey, idCarol)
	rig.srv.addMember(holdSetKey, idZed)

	rig.clk.Advance(holdPeriod - 1)
	require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clk.Now(), rig.prov, rig.prov))
	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.NotMember},
		rig.ask(t, idAlice, idCarol, idZed), "not read again yet")

	rig.clk.Advance(1)
	require.NoError(t, rig.res.RefreshHeld(t.Context(), rig.clk.Now(), rig.prov, rig.prov))
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.Member},
		rig.ask(t, idAlice, idCarol, idZed))
	assert.Zero(t, rig.lookupTrips(), "every answer came from the set")

	heldAt := rig.res.Status().Segments[holdSegName].HeldAt
	assert.False(t, heldAt.IsZero())
	assert.Equal(t, time.UTC, heldAt.Location(), "UTC")
}

func TestProvider_Size(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		prepare  func(*stubServer)
		name     string
		segment  string
		wantSize int
	}{
		{name: "a set", segment: holdSegName, wantSize: 2},
		{
			name: "a set that does not exist", segment: holdSegName, wantSize: 0,
			prepare: func(s *stubServer) { s.removeSet(holdSetKey) },
		},
		{name: "the keys layout has no count", segment: holdKeysSeg, wantErr: valkeysegment.ErrSnapshotLayout},
		{name: "a segment that is not configured", segment: "nope", wantErr: segment.ErrSegmentMissing},
		{
			name: "a key of another type", segment: holdSegName, wantErr: valkeysegment.ErrServer,
			prepare: func(s *stubServer) { s.FailSegment("small") },
		},
		{
			name: "a reply that is not a count", segment: holdSegName, wantErr: valkeysegment.ErrProtocol,
			prepare: func(s *stubServer) { s.answerOnly("SCARD", "+OK\r\n") },
		},
		{
			name: "a negative count", segment: holdSegName, wantErr: valkeysegment.ErrProtocol,
			prepare: func(s *stubServer) { s.answerOnly("SCARD", ":-1\r\n") },
		},
		{
			name: "a store that fails", segment: holdSegName, prepare: func(s *stubServer) { s.Fail() },
			wantErr: io.EOF,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHoldRig(t, 3, "", idAlice, idCarol)
			if tt.prepare != nil {
				tt.prepare(rig.srv)
			}

			size, err := rig.prov.Size(t.Context(), tt.segment)
			if tt.wantErr != nil {
				require.Error(t, err)
				assert.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantSize, size)
		})
	}
}

func TestCapabilities_SizerIsStated(t *testing.T) {
	t.Parallel()

	var sizer segment.Sizer = (*valkeysegment.Provider)(nil)

	assert.Equal(t, sizer, valkeysegment.Capabilities().Sizer)
}
