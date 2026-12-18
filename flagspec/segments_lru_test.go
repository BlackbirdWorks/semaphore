package flagspec_test

import (
	jsonv2 "encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	lruPath        = "segments[0].lru"
	wantMapping    = "expected a mapping"
	wantAtLeast1   = "must be at least 1"
	wantAbove0     = "must be above 0"
	wantUnknownKey = "unknown key"
	wantDuration   = "positive duration"
	pathLRUTTL     = "segments[0].lru.ttl"
	wantDisabled   = "disabled"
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
			wantLRU: &flagspec.SegmentLRU{TTL: new(flagspec.Duration(5 * time.Minute)), MaxEntries: new(500)},
		},
		{
			name: "every key",
			doc:  lruHead + "{ttl: 5m, negativeTtl: 2s, maxEntries: 500, shards: 4, enabled: true}}\n",
			wantLRU: &flagspec.SegmentLRU{
				TTL: new(
					flagspec.Duration(5 * time.Minute),
				),
				NegativeTTL: new(flagspec.Duration(2 * time.Second)),
				MaxEntries:  new(500),
				Shards:      new(4),
				Enabled:     new(true),
			},
		},
		{
			name:        "a word is a type error",
			doc:         lruHead + "off}\n",
			wantErrText: wantMapping,
			wantPath:    lruPath,
		},
		{name: "false is a type error", doc: lruHead + "false}\n", wantErrText: wantMapping},
		{name: "a list", doc: lruHead + "[a]}\n", wantErrText: wantMapping},
		{name: "a key that is a word", doc: lruHead + "{maxEntries: lots}}\n", wantErrText: "integer"},
		{
			name: "a ttl that is no duration is a type error", doc: lruHead + "{ttl: long}}\n",
			wantErrText: wantDuration, wantPath: pathLRUTTL,
		},
		{
			name: "a ttl that is a number", doc: lruHead + "{ttl: 30}}\n",
			wantErrText: wantDuration, wantPath: pathLRUTTL,
		},
		{
			name: "a negative ttl", doc: lruHead + "{negativeTtl: -5s}}\n",
			wantErrText: wantDuration, wantPath: "segments[0].lru.negativeTtl",
		},
		{
			name: "enabled: false does not excuse an invalid value", doc: lruHead + "{enabled: false, ttl: long}}\n",
			wantErrText: wantDuration, wantPath: pathLRUTTL,
		},
		{
			name: "enabled: false does not excuse an unknown key", doc: lruHead + "{enabled: false, bogus: 1}}\n",
			wantErrText: wantUnknownKey, wantPath: "segments[0].lru.bogus",
		},
		{name: "null is no settings at all", doc: lruHead + "null}\n"},
		{
			name: "an unknown key is an error", doc: lruHead + "{ttl: 5m, bogus: 1}}\n",
			wantErrText: wantUnknownKey, wantPath: "segments[0].lru.bogus",
		},
		{
			name: "the old cache key is not an lru key", doc: lruHead + "{cache: {maxEntries: 5}}}\n",
			wantErrText: wantUnknownKey, wantPath: "segments[0].lru.cache",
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
		{name: wantDisabled, lru: `{"enabled":false}`, wantLRU: &flagspec.SegmentLRU{Enabled: new(false)}},
		{
			name: "a mapping", lru: `{"ttl":"5m","shards":2}`,
			wantLRU: &flagspec.SegmentLRU{TTL: new(flagspec.Duration(5 * time.Minute)), Shards: new(2)},
		},
		{name: "a word", lru: `"off"`, wantErr: true},
		{name: "a boolean", lru: `false`, wantErr: true},
		{name: nameANumber, lru: `1`, wantErr: true},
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
		{name: nameEmpty, lru: &flagspec.SegmentLRU{}},
		{name: "enabled", lru: &flagspec.SegmentLRU{Enabled: new(true)}},
		{name: wantDisabled, lru: &flagspec.SegmentLRU{Enabled: new(false)}, want: true},
		{
			name: "disabled with other keys",
			lru:  &flagspec.SegmentLRU{Enabled: new(false), TTL: new(flagspec.Duration(1 * time.Second))}, want: true,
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
				TTL: new(
					flagspec.Duration(9000 * time.Hour),
				),
				NegativeTTL: new(flagspec.Duration(1 * time.Nanosecond)),
				MaxEntries:  new(1 << 40),
				Shards:      new(1 << 30),
			},
		},
		{
			name:     "a ttl of zero",
			settings: flagspec.LRUSettings{TTL: new(flagspec.Duration(0))},
			wantProblems: []flagspec.LRUProblem{
				{Key: flagspec.LRUKeyTTL, Reason: wantAbove0},
			},
		},
		{
			name:     "entries and shards of zero are errors, not unset",
			settings: flagspec.LRUSettings{MaxEntries: new(0), Shards: new(-1)},
			wantProblems: []flagspec.LRUProblem{
				{Key: flagspec.LRUKeyMaxEntries, Reason: wantAtLeast1},
				{Key: flagspec.LRUKeyShards, Reason: wantAtLeast1},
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
			TTL: new(
				flagspec.Duration(1 * time.Hour),
			),
			NegativeTTL: new(flagspec.Duration(1 * time.Second)),
			MaxEntries:  new(5),
			Shards:      new(1000),
		})},
		{
			name: "a negative ttl below zero", segment: lookup(&flagspec.SegmentLRU{
				NegativeTTL: new(flagspec.Duration(-5 * time.Second)),
			}),
			wantPath: "segments[0].lru.negativeTtl", wantText: wantAbove0,
		},
		{
			name: "shards below one", segment: lookup(&flagspec.SegmentLRU{
				Shards: new(0),
			}),
			wantPath: "segments[0].lru.shards", wantText: wantAtLeast1,
		},
		{
			name: "an lru on a snapshot segment",
			segment: dynamic(func(s *flagspec.SegmentDefinition) {
				s.LRU = &flagspec.SegmentLRU{Enabled: new(false)}
			}),
			wantPath: lruPath, wantText: "applies to lookup mode only",
		},
		{
			name: "an lru on a static segment",
			segment: flagspec.SegmentDefinition{
				Name: segStaticName, Members: []string{"a"}, LRU: &flagspec.SegmentLRU{},
			},
			wantPath: lruPath, wantText: "is for a dynamic segment",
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
