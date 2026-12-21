package redissegment_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

// What a segment holds in the store, for the rows below.
const (
	heldMember  = "member"
	heldOther   = "non-member"
	heldNothing = "absent"
)

type mixSegment struct {
	name    string
	key     string
	held    string
	layout  redissegment.Layout
	missing redissegment.MissingKey
}

// mixCounts are the commands that the segments owe: the sets, the sets that check their key, the keys segments.
type mixCounts struct{ sets, checked, keys int }

// mixRig is the store, the options, the lookups and the answers of seedMix.
type mixRig struct {
	store   *fakeStore
	segs    map[string]redissegment.SegmentOptions
	lookups []segment.Lookup
	want    []segment.State
}

// want is the answer that the segment owes for what the store holds.
func (m *mixSegment) want() segment.State {
	switch {
	case m.held == heldMember:
		return segment.Member
	case m.layout == redissegment.LayoutKeys, m.held == heldOther:
		return segment.NotMember
	case m.missing == redissegment.MissingUnknown:
		return segment.Unknown
	}

	return segment.NotMember
}

// everyMix is one segment for each layout, rule and state of the store (a keys segment has no non-member state).
func everyMix() []mixSegment {
	var every []mixSegment

	for _, layout := range []redissegment.Layout{redissegment.LayoutSet, redissegment.LayoutKeys} {
		for _, missing := range []redissegment.MissingKey{
			"", redissegment.MissingNotMember, redissegment.MissingUnknown,
		} {
			for _, held := range []string{heldMember, heldOther, heldNothing} {
				if layout == redissegment.LayoutKeys && held == heldOther {
					continue
				}

				name := fmt.Sprintf("seg%d", len(every))
				seg := mixSegment{name: name, key: "m:{" + name + "}", layout: layout, missing: missing, held: held}

				if layout == redissegment.LayoutKeys {
					seg.key = "k:" + name + ":"
				}

				every = append(every, seg)
			}
		}
	}

	return every
}

func countMix(every []mixSegment) mixCounts {
	var counts mixCounts

	for i := range every {
		switch {
		case every[i].layout == redissegment.LayoutKeys:
			counts.keys++
		case every[i].missing == redissegment.MissingUnknown:
			counts.sets++
			counts.checked++
		default:
			counts.sets++
		}
	}

	return counts
}

// seedMix is the store that holds the segments, their options, one lookup of each and the answers they owe.
func seedMix(
	every []mixSegment,
) mixRig {
	store := &fakeStore{
		sets:    map[string]map[string]bool{},
		keys:    map[string]bool{},
		scripts: map[string]bool{redissegment.ScriptSHA: true},
	}
	segs := map[string]redissegment.SegmentOptions{}
	lookups := make([]segment.Lookup, len(every))
	want := make([]segment.State, len(every))

	for i := range every {
		seg := &every[i]
		segs[seg.name] = redissegment.SegmentOptions{Layout: seg.layout, Key: seg.key, MissingKey: seg.missing}
		lookups[i] = segment.Lookup{Segment: seg.name, ID: idAlice}
		want[i] = seg.want()

		switch {
		case seg.layout == redissegment.LayoutKeys && seg.held == heldMember:
			store.keys[seg.key+idAlice] = true
		case seg.layout == redissegment.LayoutKeys:
		case seg.held == heldMember:
			store.sets[seg.key] = map[string]bool{idAlice: true}
		case seg.held == heldOther:
			store.sets[seg.key] = map[string]bool{lateStranger: true}
		}
	}

	return mixRig{store: store, segs: segs, lookups: lookups, want: want}
}

// Segments of one provider that read a missing key differently are one pipeline (one transaction, or one script
// each for the sets that say unknown), the key check is sent for those sets only, and each segment gets the answer of
// its own rule.
func TestSegmentsThatDifferInMissingKeyAreOnePipeline(t *testing.T) {
	t.Parallel()

	every := everyMix()

	tests := []struct {
		name       string
		opts       redissegment.Options
		wantTx     int
		wantScript bool
	}{
		{name: "transaction", wantTx: 1},
		{
			name: "no transaction",
			opts: redissegment.Options{
				Atomic:     new(false),
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
				Deployment: 0,
			},
		},
		{
			name: "script",
			opts: redissegment.Options{
				Script:     true,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Deployment: 0,
			},
			wantScript: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := seedMix(every)
			store, lookups := rig.store, rig.lookups
			counts := countMix(every)

			opts := tt.opts
			opts.Deployment = redissegment.DeploymentStandalone
			opts.Segments = rig.segs

			prov, err := redissegment.New(store, &opts)
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, rig.want, states(lookups))
			require.Len(t, store.commands(), 1, "one pipeline")
			assert.Equal(t, tt.wantTx, store.txs, "transactions")

			names := map[string]int{}
			for _, cmd := range store.commands()[0] {
				names[strings.Fields(cmd)[0]]++
			}

			if tt.wantScript {
				assert.Equal(t, counts.checked, names["evalsha"]+names["evalsha_ro"], "scripts")
				assert.Equal(t, counts.sets-counts.checked, names["smismember"], "SMISMEMBER")
				assert.Equal(t, counts.keys, names["exists"], "EXISTS")

				return
			}

			assert.Equal(t, counts.sets, names["smismember"], "SMISMEMBER")
			assert.Equal(t, counts.checked+counts.keys, names["exists"], "EXISTS")
		})
	}
}
