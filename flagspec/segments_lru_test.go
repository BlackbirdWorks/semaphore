package flagspec_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	lruHead   = segmentsHead + "  - {name: a, connection: audiences, mode: lookup, lru: "
	lruWords  = "expected off, on, true, false or a mapping"
	textFalse = "false"
)

func TestUnmarshalSegments_LRU(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantLRU     *flagspec.SegmentLRU
		name        string
		doc         string
		wantErrText string
	}{
		{name: "left out", doc: segmentsHead + "  - {name: a, connection: audiences, mode: lookup}\n"},
		{name: "lru off", doc: lruHead + "off}\n", wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "lru quoted off", doc: lruHead + "\"off\"}\n", wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "lru false", doc: lruHead + textFalse + "}\n", wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "lru on", doc: lruHead + "on}\n", wantLRU: &flagspec.SegmentLRU{}},
		{name: "lru true", doc: lruHead + textTrue + "}\n", wantLRU: &flagspec.SegmentLRU{}},
		{
			name:    "a partial mapping",
			doc:     lruHead + "{ttl: 5m, maxEntries: 500}}\n",
			wantLRU: &flagspec.SegmentLRU{TTL: "5m", MaxEntries: 500},
		},
		{
			name:    "every key",
			doc:     lruHead + "{ttl: 5m, negativeTtl: 2s, maxEntries: 500, shards: 4}}\n",
			wantLRU: &flagspec.SegmentLRU{TTL: "5m", NegativeTTL: "2s", MaxEntries: 500, Shards: 4},
		},
		{name: "a word", doc: lruHead + "maybe}\n", wantErrText: lruWords},
		{name: "a number", doc: lruHead + "3}\n", wantErrText: lruWords},
		{name: "a list", doc: lruHead + "[a]}\n", wantErrText: "expected a mapping"},
		{name: "a key that is a word", doc: lruHead + "{maxEntries: lots}}\n", wantErrText: "integer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, info, err := flagspec.UnmarshalSegments([]byte(tt.doc))
			if tt.wantErrText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrText)

				return
			}

			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, tt.wantLRU, doc.Segments[0].LRU)
		})
	}
}

func TestUnmarshalSegments_LRUJSON(t *testing.T) {
	t.Parallel()

	head := `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","connection":"audiences",` +
		`"mode":"lookup","lru":`

	tests := []struct {
		wantLRU *flagspec.SegmentLRU
		name    string
		lru     string
		wantErr bool
	}{
		{name: "lru off", lru: `"off"`, wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "lru false", lru: textFalse, wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "lru true", lru: textTrue, wantLRU: &flagspec.SegmentLRU{}},
		{name: "lru on", lru: `"on"`, wantLRU: &flagspec.SegmentLRU{}},
		{name: "a mapping", lru: `{"ttl":"5m","shards":2}`, wantLRU: &flagspec.SegmentLRU{TTL: "5m", Shards: 2}},
		{name: "a number", lru: `1`, wantErr: true},
		{name: "another word", lru: `"never"`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, _, err := flagspec.UnmarshalSegments([]byte(head + tt.lru + "}]}"))
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantLRU, doc.Segments[0].LRU)

			out, err := jsonv2.Marshal(doc.Segments[0].LRU, jsonkit.Wire())
			require.NoError(t, err)

			again, _, err := flagspec.UnmarshalSegments([]byte(head + string(out) + "}]}"))
			require.NoError(t, err)
			assert.Equal(t, tt.wantLRU, again.Segments[0].LRU, "what is written reads back the same")
		})
	}
}

func TestSegmentLRU_Overrides(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lru  *flagspec.SegmentLRU
		name string
		want bool
	}{
		{name: "nil"},
		{name: "lru is off", lru: &flagspec.SegmentLRU{Off: true}},
		{name: "empty", lru: &flagspec.SegmentLRU{}},
		{name: "ttl", lru: &flagspec.SegmentLRU{TTL: "1s"}, want: true},
		{name: "negative ttl", lru: &flagspec.SegmentLRU{NegativeTTL: "1s"}, want: true},
		{name: "entries", lru: &flagspec.SegmentLRU{MaxEntries: 1}, want: true},
		{name: "shards", lru: &flagspec.SegmentLRU{Shards: 1}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.lru.Overrides())
		})
	}
}

func TestValidateSegments_LRU(t *testing.T) {
	t.Parallel()

	lookup := func(lru *flagspec.SegmentLRU) flagspec.SegmentDefinition {
		return dynamic(func(s *flagspec.SegmentDefinition) { s.Mode, s.LRU = segLookup, lru })
	}

	tests := []struct {
		segment  flagspec.SegmentDefinition
		name     string
		wantPath string
		wantText string
	}{
		{name: "off is valid", segment: lookup(&flagspec.SegmentLRU{Off: true})},
		{name: "a full mapping is valid", segment: lookup(&flagspec.SegmentLRU{
			TTL: "1h", NegativeTTL: "1s", MaxEntries: 5, Shards: 1000,
		})},
		{
			name: "a negative ttl below zero", segment: lookup(&flagspec.SegmentLRU{NegativeTTL: "-5s"}),
			wantPath: "segments[0].lru.negativeTtl", wantText: "must be above 0",
		},
		{
			name: "shards below one", segment: lookup(&flagspec.SegmentLRU{Shards: -1}),
			wantPath: "segments[0].lru.shards", wantText: "must be at least 1",
		},
		{
			name: "an lru on a snapshot segment",
			segment: dynamic(func(s *flagspec.SegmentDefinition) {
				s.LRU = &flagspec.SegmentLRU{Off: true}
			}),
			wantPath: "segments[0].lru", wantText: "applies to lookup mode only",
		},
		{
			name: "an lru on a static segment",
			segment: flagspec.SegmentDefinition{
				Name: segStaticName, Members: []string{"a"}, LRU: &flagspec.SegmentLRU{Off: true},
			},
			wantPath: "segments[0].lru", wantText: "is for a dynamic segment",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := &flagspec.SegmentsDocument{Segments: []flagspec.SegmentDefinition{tt.segment}}

			err := flagspec.ValidateSegments(doc)
			if tt.wantPath == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, flagspec.ErrInvalid)
			assert.Contains(t, err.Error(), tt.wantPath+": ")
			assert.Contains(t, err.Error(), tt.wantText)
		})
	}
}
