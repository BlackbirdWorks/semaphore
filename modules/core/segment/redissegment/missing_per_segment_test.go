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

// Segments of one provider that read a missing key differently are one pipeline (one transaction, or one script
// each for the sets that say unknown), the key check is sent for those sets only, and each segment gets the answer of
// its own rule.
func TestSegmentsThatDifferInMissingKeyAreOnePipeline(t *testing.T) {
	t.Parallel()

	var every []mixSegment

	for _, layout := range []redissegment.Layout{redissegment.LayoutSet, redissegment.LayoutKeys} {
		for _, missing := range []redissegment.MissingKey{
			"", redissegment.MissingNotMember, redissegment.MissingUnknown,
		} {
			for _, held := range []string{heldMember, heldOther, heldNothing} {
				if layout == redissegment.LayoutKeys && held == heldOther {
					continue
				}

				i := len(every)
				every = append(every, mixSegment{
					name: fmt.Sprintf("seg%d", i), key: fmt.Sprintf("m:{seg%d}", i), layout: layout, missing: missing, held: held,
				})

				if layout == redissegment.LayoutKeys {
					every[i].key = fmt.Sprintf("k:seg%d:", i)
				}
			}
		}
	}

	tests := []struct {
		name       string
		opts       redissegment.Options
		wantTx     int
		wantScript bool
	}{
		{name: "transaction", wantTx: 1},
		{name: "no transaction", opts: redissegment.Options{Atomic: new(false)}},
		{name: "script", opts: redissegment.Options{Script: true}, wantScript: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{
				sets: map[string]map[string]bool{}, keys: map[string]bool{}, scripts: map[string]bool{redissegment.ScriptSHA: true},
			}
			segs := map[string]redissegment.SegmentOptions{}
			lookups := make([]segment.Lookup, len(every))
			want := make([]segment.State, len(every))

			var sets, checked, probes int

			for i := range every {
				seg := &every[i]
				segs[seg.name] = redissegment.SegmentOptions{Layout: seg.layout, Key: seg.key, MissingKey: seg.missing}
				lookups[i] = segment.Lookup{Segment: seg.name, ID: idAlice}
				want[i] = seg.want()

				switch {
				case seg.layout == redissegment.LayoutKeys:
					probes++

					if seg.held == heldMember {
						store.keys[seg.key+idAlice] = true
					}
				case seg.held == heldMember:
					store.sets[seg.key] = map[string]bool{idAlice: true}
				case seg.held == heldOther:
					store.sets[seg.key] = map[string]bool{lateStranger: true}
				}

				if seg.layout == redissegment.LayoutSet {
					sets++

					if seg.missing == redissegment.MissingUnknown {
						checked++
					}
				}
			}

			opts := tt.opts
			opts.Segments = segs

			prov, err := redissegment.New(store, &opts)
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, want, states(lookups))
			require.Len(t, store.commands(), 1, "one pipeline")
			assert.Equal(t, tt.wantTx, store.txs, "transactions")

			names := map[string]int{}
			for _, cmd := range store.commands()[0] {
				names[strings.Fields(cmd)[0]]++
			}

			if tt.wantScript {
				assert.Equal(t, checked, names["evalsha"]+names["evalsha_ro"], "scripts")
				assert.Equal(t, sets-checked, names["smismember"], "SMISMEMBER")
				assert.Equal(t, probes, names["exists"], "EXISTS")

				return
			}

			assert.Equal(t, sets, names["smismember"], "SMISMEMBER")
			assert.Equal(t, checked+probes, names["exists"], "EXISTS")
		})
	}
}
