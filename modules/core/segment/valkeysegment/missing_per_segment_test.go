package valkeysegment_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// keyState is what the store holds for a segment of one lookup.
type keyState string

const (
	holdsMember    keyState = "member"     // the set holds the id (the member key exists)
	holdsOther     keyState = "non-member" // the set exists and holds other ids
	holdsNothing   keyState = "absent"     // the key does not exist
	missingDefault          = valkeysegment.MissingKey("")
)

// wantState is the answer that a segment owes for what the store holds: the one place of the model.
func wantState(layout valkeysegment.Layout, missing valkeysegment.MissingKey, held keyState) segment.State {
	switch {
	case held == holdsMember:
		return segment.Member
	case layout == valkeysegment.LayoutKeys, held == holdsOther:
		return segment.NotMember
	case missing == valkeysegment.MissingUnknown:
		return segment.Unknown
	}

	return segment.NotMember
}

type modelSegment struct {
	name    string
	key     string
	layout  valkeysegment.Layout
	missing valkeysegment.MissingKey
	held    keyState
}

// seed writes what the segment holds to the store and returns its options.
func (m *modelSegment) seed(srv *stubServer) valkeysegment.SegmentOptions {
	switch {
	case m.layout == valkeysegment.LayoutKeys:
		if m.held == holdsMember {
			srv.setKey(m.key + idAlice)
		}
	case m.held == holdsMember:
		srv.setMembers(m.key, idAlice, idZed)
	case m.held == holdsOther:
		srv.setMembers(m.key, idZed)
	}

	return valkeysegment.SegmentOptions{Layout: m.layout, Key: m.key, MissingKey: m.missing}
}

// wantCommands are the commands that the provider owes for the segments: an EXISTS for each key check of a set that
// says unknown and for each key of the keys layout, an SMISMEMBER for each set.
func wantCommands(segs []modelSegment) (sets, exists int) {
	for i := range segs {
		switch {
		case segs[i].layout == valkeysegment.LayoutKeys:
			exists++
		case segs[i].missing == valkeysegment.MissingUnknown:
			sets++
			exists++
		default:
			sets++
		}
	}

	return sets, exists
}

func lookupsOf(segs []modelSegment) ([]segment.Lookup, []segment.State) {
	lookups := make([]segment.Lookup, len(segs))
	want := make([]segment.State, len(segs))

	for i := range segs {
		lookups[i] = lk(segs[i].name, idAlice)
		want[i] = wantState(segs[i].layout, segs[i].missing, segs[i].held)
	}

	return lookups, want
}

// Segments of one provider that read a missing key differently are one call: one round trip (one transaction), the
// key check only for the sets that say unknown, and each segment gets the answer of its own rule, for every layout,
// rule and state of the store.
func TestSegmentsThatDifferInMissingKeyAreOneRoundTrip(t *testing.T) {
	t.Parallel()

	var every []modelSegment

	for _, layout := range []valkeysegment.Layout{valkeysegment.LayoutSet, valkeysegment.LayoutKeys} {
		for _, missing := range []valkeysegment.MissingKey{
			missingDefault, valkeysegment.MissingNotMember, valkeysegment.MissingUnknown,
		} {
			for _, held := range []keyState{holdsMember, holdsOther, holdsNothing} {
				if layout == valkeysegment.LayoutKeys && held == holdsOther {
					continue
				}

				i := len(every)
				every = append(every, modelSegment{
					name: fmt.Sprintf("seg%d", i), key: fmt.Sprintf("m:{seg%d}", i), layout: layout, missing: missing, held: held,
				})

				if layout == valkeysegment.LayoutKeys {
					every[i].key = fmt.Sprintf("k:seg%d:", i)
				}
			}
		}
	}

	tests := []struct {
		name   string
		atomic *bool
		pick   func(segs []modelSegment) []modelSegment
	}{
		{name: "every combination, transaction", pick: func(s []modelSegment) []modelSegment { return s }},
		{
			name: "every combination, no transaction", atomic: new(false),
			pick: func(s []modelSegment) []modelSegment { return s },
		},
		{
			name: "two sets, notMember and unknown", pick: func(s []modelSegment) []modelSegment {
				return []modelSegment{s[2], s[8]} // a set notMember-by-default and a set unknown, both absent
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			segs := tt.pick(every)
			srv := newStubServer(t)
			opts := map[string]valkeysegment.SegmentOptions{}

			for i := range segs {
				opts[segs[i].name] = segs[i].seed(srv)
			}

			counters := &valkeysegment.Counters{}
			prov := newProvider(t, srv, &valkeysegment.Options{
				Timeout: callTimeout, Observer: counters, Segments: opts, Atomic: tt.atomic,
			})
			require.NoError(t, prov.Init(context.Background()))

			trips, multis := counters.Snapshot().RoundTrips, srv.count("multi")
			smis, exists := srv.count("smismember"), srv.count("exists")
			lookups, want := lookupsOf(segs)

			require.NoError(t, prov.Contains(context.Background(), lookups))

			wantSets, wantExists := wantCommands(segs)
			wantMulti := 1

			if tt.atomic != nil && !*tt.atomic {
				wantMulti = 0
			}

			assert.Equal(t, want, states(lookups))
			assert.Equal(t, uint64(1), counters.Snapshot().RoundTrips-trips, "round trips")
			assert.Equal(t, wantMulti, srv.count("multi")-multis, "transactions")
			assert.Equal(t, wantSets, srv.count("smismember")-smis, "SMISMEMBER")
			assert.Equal(t, wantExists, srv.count("exists")-exists, "EXISTS")
		})
	}
}

// Two segments that share a store key and read a missing key differently are answered by one command each, each by its
// own rule.
func TestSegmentsOfOneKeyEachReadAMissingKeyTheirWay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		held keyState
		want []segment.State
	}{
		{name: "absent", held: holdsNothing, want: []segment.State{segment.NotMember, segment.Unknown}},
		{name: "a set without the id", held: holdsOther, want: []segment.State{segment.NotMember, segment.NotMember}},
		{name: "a set with the id", held: holdsMember, want: []segment.State{segment.Member, segment.Member}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			shared := modelSegment{key: "shared:{set}", layout: valkeysegment.LayoutSet, held: tt.held}
			shared.seed(srv)

			counters := &valkeysegment.Counters{}
			prov := newProvider(t, srv, &valkeysegment.Options{
				Timeout: callTimeout, Observer: counters, Segments: map[string]valkeysegment.SegmentOptions{
					"lenient": {Key: shared.key, MissingKey: valkeysegment.MissingNotMember},
					"strict":  {Key: shared.key, MissingKey: valkeysegment.MissingUnknown},
				},
			})
			require.NoError(t, prov.Init(context.Background()))

			trips := counters.Snapshot().RoundTrips
			lookups := []segment.Lookup{lk("lenient", idAlice), lk("strict", idAlice)}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, tt.want, states(lookups))
			assert.Equal(t, uint64(1), counters.Snapshot().RoundTrips-trips, "round trips")
		})
	}
}

// A store that fails answers every segment Unknown whatever it says about a missing key.
func TestSegmentsThatDifferInMissingKeyFailTogether(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	prov := newProvider(t, srv, &valkeysegment.Options{
		Timeout: callTimeout, Segments: map[string]valkeysegment.SegmentOptions{
			"lenient": {Key: "l:{a}", MissingKey: valkeysegment.MissingNotMember},
			"strict":  {Key: "s:{b}", MissingKey: valkeysegment.MissingUnknown},
		},
	})
	require.NoError(t, prov.Init(context.Background()))

	srv.Fail()

	lookups := []segment.Lookup{lk("lenient", idAlice), lk("strict", idAlice)}

	require.Error(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups))
}

// 2,000 random configurations of one provider (one to six segments of either layout, each with a missing key rule of its
// own or the default of the options, a random state of the store) answer as the model says, in one round trip each.
func TestRandomSegmentsDifferentialAgainstTheModel(t *testing.T) {
	t.Parallel()

	const (
		workers   = 20
		perWorker = 100
	)

	layouts := []valkeysegment.Layout{valkeysegment.LayoutSet, valkeysegment.LayoutKeys}
	rules := []valkeysegment.MissingKey{missingDefault, valkeysegment.MissingNotMember, valkeysegment.MissingUnknown}
	states3 := []keyState{holdsMember, holdsOther, holdsNothing}

	for worker := range workers {
		t.Run(fmt.Sprintf("worker %d", worker), func(t *testing.T) {
			t.Parallel()

			rng := rand.New(rand.NewPCG(uint64(worker), 2000))
			srv := newStubServer(t)

			for cfg := range perWorker {
				count := 1 + rng.IntN(6)
				segs := make([]modelSegment, count)
				opts := map[string]valkeysegment.SegmentOptions{}
				optionRule := rules[rng.IntN(len(rules))] // the default of the options for a segment that says nothing

				for i := range segs {
					segs[i] = modelSegment{
						name: fmt.Sprintf("w%dc%ds%d", worker, cfg, i), layout: layouts[rng.IntN(len(layouts))],
						missing: rules[rng.IntN(len(rules))], held: states3[rng.IntN(len(states3))],
					}
					segs[i].key = fmt.Sprintf("d:%d:%d:{%d}", worker, cfg, i)

					if segs[i].layout == valkeysegment.LayoutKeys {
						segs[i].key = fmt.Sprintf("d:%d:%d:%d:", worker, cfg, i)

						if segs[i].held == holdsOther {
							segs[i].held = holdsNothing
						}
					}

					opts[segs[i].name] = segs[i].seed(srv)

					if segs[i].missing == missingDefault && optionRule != missingDefault {
						segs[i].missing = optionRule
					}
				}

				counters := &valkeysegment.Counters{}
				prov := newProvider(t, srv, &valkeysegment.Options{
					Timeout: callTimeout, Observer: counters, Segments: opts, MissingKey: optionRule,
					Atomic: new(rng.IntN(2) == 0),
				})
				lookups, want := lookupsOf(segs)

				require.NoError(t, prov.Contains(context.Background(), lookups), "configuration %d", cfg)
				require.Equal(t, want, states(lookups), "configuration %d: %+v", cfg, segs)
				require.Equal(t, uint64(1), counters.Snapshot().RoundTrips, "configuration %d: round trips", cfg)
			}
		})
	}
}
