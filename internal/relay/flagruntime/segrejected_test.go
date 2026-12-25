package flagruntime_test

import (
	"cmp"
	"encoding/json/v2"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// A rejection is told once for a content and a reason: a skipped definition that becomes loaded and cannot be served is
// told, and the reason names each entry by its position in the file.
func TestEngine_SkippedBadDefinitionIsToldWhenLoaded(t *testing.T) {
	t.Parallel()

	const (
		bad      = segHeader + "  - name: beta\n    connection: nowhere\n  - name: gamma\n    connection: nowhere\n"
		prefix   = "the dynamic definitions that the connections cannot serve are rejected, the others are applied: "
		problem  = `.connection: "nowhere" is not a connection of the bootstrap file`
		onlyLast = prefix + "segments[1]" + problem
		both     = prefix + "segments[0]" + problem + "; segments[1]" + problem
	)

	tests := []struct {
		name        string
		later       string   // the document of the later file, bad when empty
		earlier     []string // the documents of the earlier file, round by round
		wantReasons []string
	}{
		{
			name: "a name that the file defines twice before the entry is counted twice",
			later: segHeader + "  - name: beta\n    connection: nowhere\n  - name: beta\n    connection: nowhere\n" +
				"  - name: gamma\n    connection: nowhere\n",
			earlier:     []string{docOtherDave},
			wantReasons: []string{prefix + "segments[0]" + problem + "; segments[2]" + problem},
		},
		{
			name:        "the first entry is skipped",
			earlier:     []string{docBetaAlice, docBetaBob},
			wantReasons: []string{onlyLast},
		},
		{
			name:        "the skipped entry is loaded later",
			earlier:     []string{docBetaAlice, docOtherDave},
			wantReasons: []string{onlyLast, both},
		},
		{
			name:        "an entry that was told is skipped for a while",
			earlier:     []string{docOtherDave, docBetaTwice, docOtherDave},
			wantReasons: []string{both},
		},
		{
			name:        "the same definitions in every round",
			earlier:     []string{docOtherDave, docOtherDave},
			wantReasons: []string{both},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &lockedLog{}
			stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
			harness := newRigLogger(t, slog.New(slog.NewJSONHandler(logs, nil)), flagruntime.Hooks{},
				flagruntime.WithSegmentStores(stores))
			harness.start()

			for gen, doc := range tt.earlier {
				harness.feed(content(uint64(gen)+1, objs{
					"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
					segObject: segObj(doc),
					segTwo:    segObj(cmp.Or(tt.later, bad)),
					setsName: setsObj(t, flagspec.FlagSet{
						Name: "a", Sources: src("f1"), SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA},
					}),
				}))
			}

			var reasons []string

			for record := range strings.Lines(logs.String()) {
				var line struct {
					Msg    string `json:"msg"`
					Reason string `json:"reason"`
				}

				require.NoError(t, json.Unmarshal([]byte(record), &line, jsonkit.Lenient()))

				if strings.HasPrefix(line.Msg, "dynamic segment definitions rejected") {
					reasons = append(reasons, line.Reason)
				}
			}

			assert.Equal(t, tt.wantReasons, reasons)
		})
	}
}
