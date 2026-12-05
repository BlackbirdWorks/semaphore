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
		name        string
		doc         string
		wantErrText string
		wantLRU     *flagspec.SegmentLRU
	}{
		{name: "left out", doc: segmentsHead + "  - {name: a, connection: audiences, mode: lookup}\n"},
		{name: "off", doc: lruHead + "off}\n", wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "quoted off", doc: lruHead + "\"off\"}\n", wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "false", doc: lruHead + "false}\n", wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "on", doc: lruHead + "on}\n", wantLRU: &flagspec.SegmentLRU{}},
		{name: "true", doc: lruHead + "true}\n", wantLRU: &flagspec.SegmentLRU{}},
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
		{name: "a word", doc: lruHead + "maybe}\n", wantErrText: "expected off, on, true, false or a mapping"},
		{name: "a number", doc: lruHead + "3}\n", wantErrText: "expected off, on, true, false or a mapping"},
		{name: "a list", doc: lruHead + "[a]}\n", wantErrText: "expected a mapping"},
		{name: "a key that is a word", doc: lruHead + "{maxEntries: lots}}\n", wantErrText: "decode"},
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
		name    string
		lru     string
		wantErr bool
		wantLRU *flagspec.SegmentLRU
	}{
		{name: "off", lru: `"off"`, wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "false", lru: `false`, wantLRU: &flagspec.SegmentLRU{Off: true}},
		{name: "true", lru: `true`, wantLRU: &flagspec.SegmentLRU{}},
		{name: "on", lru: `"on"`, wantLRU: &flagspec.SegmentLRU{}},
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
		name string
		lru  *flagspec.SegmentLRU
		want bool
	}{
		{name: "nil", lru: nil},
		{name: "off", lru: &flagspec.SegmentLRU{Off: true}},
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
