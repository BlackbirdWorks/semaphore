package flagspec_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const lruHead = segmentsHead + "  - {name: a, connection: audiences, mode: lookup, lru: "

func TestUnmarshalSegments_LRU(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantLRU     *flagspec.SegmentLRU
		name        string
		doc         string
		wantErrText string
		wantPath    string
	}{
		{name: "left out", doc: segmentsHead + "  - {name: a, connection: audiences, mode: lookup}\n"},
		{name: "an empty mapping", doc: lruHead + "{}}\n", wantLRU: &flagspec.SegmentLRU{}},
		{
			name: "disabled", doc: lruHead + "{enabled: false}}\n",
			wantLRU: &flagspec.SegmentLRU{Enabled: new(false)},
		},
		{
			name: "enabled", doc: lruHead + "{enabled: true}}\n",
			wantLRU: &flagspec.SegmentLRU{Enabled: new(true)},
		},
		{
			name: "a partial mapping", doc: lruHead + "{ttl: 5m, maxEntries: 500}}\n",
			wantLRU: &flagspec.SegmentLRU{LRUSettings: flagspec.LRUSettings{TTL: "5m", MaxEntries: new(500)}},
		},
		{
			name: "every key", doc: lruHead + "{ttl: 5m, negativeTtl: 2s, maxEntries: 500, shards: 4, enabled: true}}\n",
			wantLRU: &flagspec.SegmentLRU{
				LRUSettings: flagspec.LRUSettings{TTL: "5m", NegativeTTL: "2s", MaxEntries: new(500), Shards: new(4)},
				Enabled:     new(true),
			},
		},
		{name: "a word is a type error", doc: lruHead + "off}\n", wantErrText: "expected a mapping", wantPath: "segments[0].lru"},
		{name: "false is a type error", doc: lruHead + "false}\n", wantErrText: "expected a mapping"},
		{name: "a list", doc: lruHead + "[a]}\n", wantErrText: "expected a mapping"},
		{name: "a key that is a word", doc: lruHead + "{maxEntries: lots}}\n", wantErrText: "integer"},
		{
			name: "an unknown key is an error", doc: lruHead + "{ttl: 5m, bogus: 1}}\n",
			wantErrText: "unknown key", wantPath: "segments[0].lru.bogus",
		},
		{
			name: "the old cache key is not an lru key", doc: lruHead + "{cache: {maxEntries: 5}}}\n",
			wantErrText: "unknown key", wantPath: "segments[0].lru.cache",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, info, err := flagspec.UnmarshalSegments([]byte(tt.doc))
			if tt.wantErrText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrText)
				assert.Contains(t, err.Error(), tt.wantPath)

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
		{name: "disabled", lru: `{"enabled":false}`, wantLRU: &flagspec.SegmentLRU{Enabled: new(false)}},
		{
			name: "a mapping", lru: `{"ttl":"5m","shards":2}`,
			wantLRU: &flagspec.SegmentLRU{LRUSettings: flagspec.LRUSettings{TTL: "5m", Shards: new(2)}},
		},
		{name: "a word", lru: `"off"`, wantErr: true},
		{name: "a boolean", lru: `false`, wantErr: true},
		{name: "a number", lru: `1`, wantErr: true},
		{name: "an unknown key", lru: `{"ttl":"5m","bogus":1}`, wantErr: true},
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

func TestSegmentLRU_Disabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lru  *flagspec.SegmentLRU
		name string
		want bool
	}{
		{name: "nil"},
		{name: "empty", lru: &flagspec.SegmentLRU{}},
		{name: "enabled", lru: &flagspec.SegmentLRU{Enabled: new(true)}},
		{name: "disabled", lru: &flagspec.SegmentLRU{Enabled: new(false)}, want: true},
		{
			name: "disabled with other keys",
			lru:  &flagspec.SegmentLRU{Enabled: new(false), LRUSettings: flagspec.LRUSettings{TTL: "1s"}}, want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.lru.Disabled())
		})
	}
}

func TestLRUSettings_Problems(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		settings     flagspec.LRUSettings
		wantProblems []flagspec.LRUProblem
	}{
		{name: "nothing written"},
		{
			name: "any size is allowed",
			settings: flagspec.LRUSettings{
				TTL: "9000h", NegativeTTL: "1ns", MaxEntries: new(1 << 40), Shards: new(1 << 30),
			},
		},
		{
			name:     "a ttl of zero",
			settings: flagspec.LRUSettings{TTL: "0s"},
			wantProblems: []flagspec.LRUProblem{
				{Key: flagspec.LRUKeyTTL, Reason: "must be above 0"},
			},
		},
		{
			name:     "a negative ttl that is no duration",
			settings: flagspec.LRUSettings{NegativeTTL: "soon"},
			wantProblems: []flagspec.LRUProblem{
				{Key: flagspec.LRUKeyNegativeTTL, Reason: "is not a duration such as 30s"},
			},
		},
		{
			name:     "entries and shards of zero are errors, not unset",
			settings: flagspec.LRUSettings{MaxEntries: new(0), Shards: new(-1)},
			wantProblems: []flagspec.LRUProblem{
				{Key: flagspec.LRUKeyMaxEntries, Reason: "must be at least 1"},
				{Key: flagspec.LRUKeyShards, Reason: "must be at least 1"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantProblems, tt.settings.Problems())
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
		{name: "disabled is valid", segment: lookup(&flagspec.SegmentLRU{Enabled: new(false)})},
		{name: "a full mapping is valid", segment: lookup(&flagspec.SegmentLRU{
			LRUSettings: flagspec.LRUSettings{TTL: "1h", NegativeTTL: "1s", MaxEntries: new(5), Shards: new(1000)},
		})},
		{
			name: "a negative ttl below zero", segment: lookup(&flagspec.SegmentLRU{
				LRUSettings: flagspec.LRUSettings{NegativeTTL: "-5s"},
			}),
			wantPath: "segments[0].lru.negativeTtl", wantText: "must be above 0",
		},
		{
			name: "shards below one", segment: lookup(&flagspec.SegmentLRU{
				LRUSettings: flagspec.LRUSettings{Shards: new(0)},
			}),
			wantPath: "segments[0].lru.shards", wantText: "must be at least 1",
		},
		{
			name: "an lru on a snapshot segment",
			segment: dynamic(func(s *flagspec.SegmentDefinition) {
				s.LRU = &flagspec.SegmentLRU{Enabled: new(false)}
			}),
			wantPath: "segments[0].lru", wantText: "applies to lookup mode only",
		},
		{
			name: "an lru on a static segment",
			segment: flagspec.SegmentDefinition{
				Name: segStaticName, Members: []string{"a"}, LRU: &flagspec.SegmentLRU{},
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
