package flagspec_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

const (
	segLookup      = "lookup"
	segmentsHead   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"
	segConnection  = "audiences"
	segKeys        = "keys"
	segObjectA     = "segs-a"
	segBig         = "big"
	pathInterval   = "segments[0].version.interval"
	pathMaxEntries = "segments[0].lru.maxEntries"
	pathMembers    = "segments[0].members"
)

func dynamic(mutate func(*flagspec.SegmentDefinition)) flagspec.SegmentDefinition {
	seg := flagspec.SegmentDefinition{Name: "churned", Connection: segConnection}
	if mutate != nil {
		mutate(&seg)
	}

	return seg
}

func static(members ...string) flagspec.SegmentDefinition {
	return flagspec.SegmentDefinition{Name: "beta", Members: append([]string{}, members...)}
}

func TestValidateSegments(t *testing.T) {
	t.Parallel()

	tooMany := make([]string, flagspec.MaxSegmentMembers+1)
	for i := range tooMany {
		tooMany[i] = "m" + strings.Repeat(
			"x",
			2,
		) + string(
			rune('a'+i%26),
		) + strings.Repeat(
			"y",
			i/26%50,
		) + string(
			rune('0'+i%10),
		)
	}

	tests := []struct {
		name     string
		wantPath string
		wantText string
		segments []flagspec.SegmentDefinition
	}{
		{name: "a static segment", segments: []flagspec.SegmentDefinition{static("alice", "bob")}},
		{name: "a static segment with no member", segments: []flagspec.SegmentDefinition{static()}},
		{name: "a dynamic segment", segments: []flagspec.SegmentDefinition{dynamic(nil)}},
		{
			name: "a lookup segment with everything",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Mode, s.Layout, s.Key, s.MissingKey, s.OnError = segLookup, segKeys, "staff:", "unknown", "notMember"
				s.Version = &flagspec.SegmentVersion{Key: "staff:version", Interval: "1s"}
				s.LRU = &flagspec.SegmentLRU{MaxEntries: 100, TTL: "30s"}
			})},
		},
		{
			name: "an invalid name", segments: []flagspec.SegmentDefinition{{Name: "Beta!", Members: []string{}}},
			wantPath: "segments[0].name", wantText: "is not 1 to 64 characters",
		},
		{
			name:     "a name that is too long",
			segments: []flagspec.SegmentDefinition{{Name: strings.Repeat("a", 65), Members: []string{}}},
			wantPath: "segments[0].name",
			wantText: "is not 1 to 64 characters",
		},
		{
			name: "both connection and members",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.Members = []string{"a"} }),
			},
			wantPath: "segments[0]",
			wantText: "has both a connection",
		},
		{
			name: "neither", segments: []flagspec.SegmentDefinition{{Name: "x"}},
			wantPath: "segments[0]", wantText: "needs a connection (dynamic segment) or members (static segment)",
		},
		{
			name: "a connection that is not a name",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.Connection = "Not A Name" }),
			},
			wantPath: "segments[0].connection",
			wantText: "does not match",
		},
		{
			name: "a bad mode",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.Mode = "stream" }),
			},
			wantPath: "segments[0].mode",
			wantText: "is not snapshot or lookup",
		},
		{
			name: "the keys layout with the default mode",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.Layout = segKeys }),
			},
			wantPath: "segments[0].layout",
			wantText: `segment "churned": layout "keys" with mode "snapshot": the keys layout is lookup-only`,
		},
		{
			name: "a bad layout",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.Layout = "tree" }),
			},
			wantPath: "segments[0].layout",
			wantText: "is not set or keys",
		},
		{
			name: "a bad missingKey",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.MissingKey = "empty" }),
			},
			wantPath: "segments[0].missingKey",
			wantText: "is not notMember or unknown",
		},
		{
			name: "a bad onError",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.OnError = "maybe" }),
			},
			wantPath: "segments[0].onError",
			wantText: "is not unknown, notMember or member",
		},
		{
			name: "an interval without a key",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Version = &flagspec.SegmentVersion{Value: "v1", Interval: "5s"}
			})},
			wantPath: pathInterval,
			wantText: "needs a key",
		},
		{
			name: "an interval that is not a duration",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Version = &flagspec.SegmentVersion{Key: "k", Interval: "soon"}
			})},
			wantPath: pathInterval,
			wantText: "is not a duration",
		},
		{
			name: "an interval that is too short",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Version = &flagspec.SegmentVersion{Key: "k", Interval: "1ms"}
			})},
			wantPath: pathInterval,
			wantText: "must be between",
		},
		{
			name: "an interval that is too long",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Version = &flagspec.SegmentVersion{Key: "k", Interval: "25h"}
			})},
			wantPath: pathInterval,
			wantText: "must be between",
		},
		{
			name: "a version key that is too long",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Version = &flagspec.SegmentVersion{Key: strings.Repeat("k", 513)}
			})},
			wantPath: "segments[0].version",
			wantText: "is longer than 512",
		},
		{
			name: "a store key that is too long",
			segments: []flagspec.SegmentDefinition{
				dynamic(func(s *flagspec.SegmentDefinition) { s.Key = strings.Repeat("k", 513) }),
			},
			wantPath: "segments[0].key",
			wantText: "is longer than 512",
		},
		{
			name: "a ttl that is not a duration",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Mode, s.LRU = segLookup, &flagspec.SegmentLRU{TTL: "long"}
			})},
			wantPath: "segments[0].lru.ttl",
			wantText: "is not a duration",
		},
		{
			name: "a ttl above the bound",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Mode, s.LRU = segLookup, &flagspec.SegmentLRU{TTL: "48h"}
			})},
			wantPath: "segments[0].lru.ttl",
			wantText: "must be above 0",
		},
		{
			name: "a negative ttl below zero",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Mode, s.LRU = segLookup, &flagspec.SegmentLRU{NegativeTTL: "-5s"}
			})},
			wantPath: "segments[0].lru.negativeTtl",
			wantText: "must be above 0",
		},
		{
			name: "shards below one",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Mode, s.LRU = segLookup, &flagspec.SegmentLRU{Shards: -1}
			})},
			wantPath: "segments[0].lru.shards",
			wantText: "must be at least 1",
		},
		{
			name: "an lru on a snapshot segment",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.LRU = &flagspec.SegmentLRU{Off: true}
			})},
			wantPath: "segments[0].lru",
			wantText: "applies to lookup mode only",
		},
		{
			name: "an lru on a static segment",
			segments: []flagspec.SegmentDefinition{{
				Name: "beta", Members: []string{"a"}, LRU: &flagspec.SegmentLRU{Off: true},
			}},
			wantPath: "segments[0].lru",
			wantText: "is for a dynamic segment",
		},
		{
			name: "cache entries above the bound",
			segments: []flagspec.SegmentDefinition{dynamic(func(s *flagspec.SegmentDefinition) {
				s.Mode, s.LRU = segLookup, &flagspec.SegmentLRU{MaxEntries: flagspec.MaxCacheEntries + 1}
			})},
			wantPath: pathMaxEntries,
			wantText: "must be between 1 and",
		},
		{
			name: "a dynamic field on a static segment", segments: []flagspec.SegmentDefinition{{
				Name: "beta", Members: []string{"a"}, Mode: segLookup,
			}},
			wantPath: "segments[0].mode", wantText: "is for a dynamic segment",
		},
		{
			name: "an empty member", segments: []flagspec.SegmentDefinition{static("a", "")},
			wantPath: "segments[0].members[1]", wantText: "is empty",
		},
		{
			name:     "a member that is too long",
			segments: []flagspec.SegmentDefinition{static(strings.Repeat("m", 4097))},
			wantPath: "segments[0].members[0]",
			wantText: "is longer than 4096",
		},
		{
			name: "too many members", segments: []flagspec.SegmentDefinition{{Name: segBig, Members: tooMany}},
			wantPath: pathMembers, wantText: "more than 100000",
		},
		{
			name: "members that are too many bytes", segments: []flagspec.SegmentDefinition{{
				Name: segBig, Members: bigMembers(),
			}},
			wantPath: pathMembers, wantText: "bytes, more than 4194304",
		},
		{
			name: "a duplicate name", segments: []flagspec.SegmentDefinition{static("a"), static("b")},
			wantPath: "segments[1].name", wantText: `duplicate name "beta", first used at segments[0].name`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := flagspec.ValidateSegments(&flagspec.SegmentsDocument{Segments: tt.segments})
			if tt.wantPath == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, flagspec.ErrInvalid)

			var verr *flagspec.ValidationError

			require.ErrorAs(t, err, &verr)

			var got []string
			for _, problem := range verr.Problems {
				got = append(got, problem.Path+": "+problem.Reason)
			}

			assert.Contains(t, strings.Join(got, "\n"), tt.wantPath+": ")
			assert.Contains(t, strings.Join(got, "\n"), tt.wantText)
		})
	}
}

// bigMembers is a list of members that is within the count bound and over the byte bound.
func bigMembers() []string {
	members := make([]string, 0, 2000)

	for i := range 2000 {
		members = append(members, strings.Repeat("m", 2100)+string(rune('a'+i%26))+strings.Repeat("0", i/26+1))
	}

	return members
}

func TestValidateSegmentsHeaderAndNil(t *testing.T) {
	t.Parallel()

	require.ErrorIs(t, flagspec.ValidateSegments(nil), flagspec.ErrNilDocument)
	require.ErrorIs(
		t,
		flagspec.ValidateSegments(&flagspec.SegmentsDocument{Kind: frozenKindManifest}),
		flagspec.ErrWrongKind,
	)
	require.ErrorIs(
		t,
		flagspec.ValidateSegments(&flagspec.SegmentsDocument{APIVersion: "semaphore/v9"}),
		flagspec.ErrUnsupportedAPIVersion,
	)
}

func TestUnmarshalSegmentsKeepsAnEmptyListApart(t *testing.T) {
	t.Parallel()

	text := `apiVersion: semaphore/v1
kind: Segments
segments:
  - name: beta
    members: []
  - name: churned
    connection: audiences
    key: semaphore:segment:{churned}
`

	back, info, err := flagspec.UnmarshalSegments([]byte(text))
	require.NoError(t, err)
	assert.Empty(t, info.UnknownFields)
	assert.NotNil(t, back.Segments[0].Members, "an empty list stays a static segment with no member")
	assert.Nil(t, back.Segments[1].Members)
	assert.Empty(t, back.Segments[1].Mode)
}

func TestUnmarshalSegmentsStrictErrorsNameThePath(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		text     string
		wantPath string
	}{
		{
			"members that are not a list",
			"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: a\n    members: alice\n",
			pathMembers,
		},
		{
			"an lru entries that is not a number",
			segmentsHead + "  - name: a\n    connection: c\n    lru:\n      maxEntries: many\n",
			pathMaxEntries,
		},
		{
			"a fraction in an integer",
			segmentsHead + "  - name: a\n    connection: c\n    lru:\n      maxEntries: 1.5\n",
			pathMaxEntries,
		},
		{
			"a version that is not a mapping",
			"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: a\n    connection: c\n    version: v1\n",
			"segments[0].version",
		},
		{"the wrong kind", "apiVersion: semaphore/v1\nkind: FlagSet\nsegments: []\n", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalSegments([]byte(tt.text))
			require.Error(t, err)

			if tt.wantPath == "" {
				require.ErrorIs(t, err, flagspec.ErrWrongKind)

				return
			}

			require.ErrorIs(t, err, flagspec.ErrDecode)
			assert.Contains(t, err.Error(), tt.wantPath)
		})
	}
}

func TestFlagSetSegmentSourcesResolveInTheDocument(t *testing.T) {
	t.Parallel()

	document := &flagspec.Document{
		Channel: "stable", Generation: 1,
		Objects: []flagspec.Object{
			object("flags-a", flagspec.KindFlags), object(segObjectA, flagspec.KindSegments),
			object("segs-b", flagspec.KindSegments),
		},
	}

	tests := []struct {
		name     string
		wantPath string
		wantText string
		sources  []string
	}{
		{name: "two segment objects", sources: []string{segObjectA, "segs-b"}},
		{name: "none", sources: nil},
		{
			name:     "an unknown name",
			sources:  []string{"nope"},
			wantPath: "flagSets[0].segmentSources[0]",
			wantText: "is not an object of kind segments",
		},
		{
			name:     "a flags object",
			sources:  []string{"flags-a"},
			wantPath: "flagSets[0].segmentSources[0]",
			wantText: "is not an object of kind segments",
		},
		{
			name:     "listed twice",
			sources:  []string{segObjectA, segObjectA},
			wantPath: "flagSets[0].segmentSources[1]",
			wantText: "is listed twice",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := &flagspec.FlagSetFile{FlagSets: []flagspec.FlagSet{
				{Name: frozenSetCheckout, Sources: []string{"flags-a"}, SegmentSources: tt.sources},
			}}

			err := flagspec.ValidateFlagSet(doc, document)
			if tt.wantPath == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, flagspec.ErrInvalid)
			require.ErrorContains(t, err, tt.wantPath+": ")
			assert.ErrorContains(t, err, tt.wantText)
		})
	}

	// without a document nothing is resolved
	require.NoError(t, flagspec.ValidateFlagSet(&flagspec.FlagSetFile{FlagSets: []flagspec.FlagSet{
		{Name: frozenSetCheckout, Sources: []string{"x"}, SegmentSources: []string{"anything"}},
	}}, nil))
}

func object(name, kind string) flagspec.Object {
	return flagspec.Object{
		Name:       name,
		Kind:       kind,
		Connection: "control",
		Key:        "objects/" + name + ".yaml",
		Format:     flagspec.FormatYAML,
		Checksum: flagspec.Checksum{
			Algorithm: flagspec.AlgorithmSHA256,
			Value:     strings.Repeat("a", 64),
		},
		Size: 10,
	}
}

// The member keys of the keys layout are <prefix><name>:<id>: no name holds the separator, so the keys of two segments
// cannot collide.
func TestValidateSegmentsNamesHoldNoKeySeparator(t *testing.T) {
	t.Parallel()

	doc := &flagspec.SegmentsDocument{
		APIVersion: flagspec.APIVersion, Kind: flagspec.DocumentKindSegments,
		Segments: []flagspec.SegmentDefinition{{
			Name: "a:b", Connection: "audiences", Mode: segLookup, Layout: segKeys,
		}},
	}

	err := flagspec.ValidateSegments(doc)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "segments[0].name")
	assert.Contains(t, err.Error(), "is not 1 to 64 characters")
}
