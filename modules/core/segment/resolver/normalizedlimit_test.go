package resolver_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// TestResolver_LimitCountsTheNormalisedID: the length that counts against maxIdBytes is the length of the key after
// the normalisation, the one rule that the writers apply too (resolver.KeyWithin). An id padded with blanks that the
// writer stores is a member for the reader; a key over the limit never reaches the store.
func TestResolver_LimitCountsTheNormalisedID(t *testing.T) {
	t.Parallel()

	const limit = 8

	pad := strings.Repeat(" ", 5*limit)
	kelvin := "K" // lowers to "k": 3 bytes become 1

	tests := []struct {
		name           string
		normalize      resolver.Normalization
		stored         string
		id             string
		wantState      segment.State
		wantStoreCalls uint64
		wantOversized  uint64
	}{
		{
			name: "trimLower, padded id at the limit", normalize: resolver.NormalizeTrimLower,
			stored: "abcdefgh", id: pad + "AbcdefgH" + pad, wantState: segment.Member, wantStoreCalls: 1,
		},
		{
			name: "none, the same padded id counts raw", normalize: resolver.NormalizeNone,
			stored: "abcdefgh", id: pad + "abcdefgh" + pad, wantState: segment.NotMember, wantOversized: 1,
		},
		{
			name: "trimLower, multi-byte id at the limit", normalize: resolver.NormalizeTrimLower,
			stored: "éééé", id: pad + "ÉÉÉÉ" + pad, wantState: segment.Member, wantStoreCalls: 1,
		},
		{
			name: "trimLower, multi-byte id one rune over", normalize: resolver.NormalizeTrimLower,
			stored: "éééé", id: pad + "ÉÉÉÉÉ" + pad, wantState: segment.NotMember, wantOversized: 1,
		},
		{
			name: "trimLower, one byte over", normalize: resolver.NormalizeTrimLower,
			stored: "abcdefgh", id: pad + "abcdefghi" + pad, wantState: segment.NotMember, wantOversized: 1,
		},
		{
			name: "trimLower, lowering shrinks the id to the limit", normalize: resolver.NormalizeTrimLower,
			stored: "kkkkkkkk", id: strings.Repeat(kelvin, limit), wantState: segment.Member, wantStoreCalls: 1,
		},
		{
			name: "trimLower, lowering grows the id over the limit", normalize: resolver.NormalizeTrimLower,
			stored: "abcdefgh", id: strings.Repeat("Ⱥ", 3), wantState: segment.NotMember, wantOversized: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{data: members(map[string][]string{segBeta: {tt.stored}})}
			rec := &segRecorder{}
			res := newResolver(t, store, &resolver.Options{
				Observer: rec, MaxIDBytes: limit,
				Segments: map[string]resolver.SegmentOptions{segBeta: {Normalize: tt.normalize}},
			})

			lookups := []segment.Lookup{lk(segBeta, tt.id)}

			require.NoError(t, res.Contains(t.Context(), lookups))
			assert.Equal(t, tt.wantState, lookups[0].State)

			stats := rec.Snapshot()
			assert.Equal(t, tt.wantOversized, stats.Oversized)
			assert.Equal(t, tt.wantStoreCalls, stats.StoreCalls)
			assert.Len(t, store.callList(), int(tt.wantStoreCalls))
		})
	}
}

// TestKeyWithin: the writers and the reader share the rule, so a key that the writer stores is one the reader asks.
func TestKeyWithin(t *testing.T) {
	t.Parallel()

	pad := strings.Repeat(" ", 40)

	tests := []struct {
		name        string
		normalize   resolver.Normalization
		id          string
		maxID       int
		wantKey     string
		wantOK      bool
		wantTooLong bool
	}{
		{name: "padded, trimLower", normalize: resolver.NormalizeTrimLower, id: pad + "Abc" + pad, maxID: 3, wantKey: "abc", wantOK: true},
		{name: "padded, none", normalize: resolver.NormalizeNone, id: pad + "abc" + pad, maxID: 3, wantOK: true, wantTooLong: true},
		{name: "padded over the limit", normalize: resolver.NormalizeTrimLower, id: pad + "abcd" + pad, maxID: 3, wantOK: true, wantTooLong: true},
		{name: "no limit", normalize: resolver.NormalizeTrimLower, id: pad + "Abcd" + pad, wantKey: "abcd", wantOK: true},
		{name: "invalid UTF-8", normalize: resolver.NormalizeTrimLower, id: "\xff", maxID: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key, ok, tooLong := resolver.KeyWithin(tt.normalize, tt.id, tt.maxID)

			assert.Equal(t, tt.wantKey, key)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantTooLong, tooLong)
		})
	}
}
