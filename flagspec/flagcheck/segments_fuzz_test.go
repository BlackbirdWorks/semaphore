package flagcheck_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const segmentsFuzzMaxInput = 1 << 16

// FuzzSegmentsDocument holds a segments file to the properties the relay relies on once the file has been read:
//   - a document that reads and validates is written as JSON and read again to an equal document that validates
//     again (the same segments from either format);
//   - a document that validates is one the engine builds a catalog of, segment by segment, without an error: the
//     validation of the file never lets through a definition that the runtime refuses;
//   - the poll interval of a version key that validates is inside the documented bounds, so a duration that the
//     runtime parses is never negative, zero or past a day.
func FuzzSegmentsDocument(f *testing.F) {
	files, err := filepath.Glob("../testdata/v1/*/segments-*")
	require.NoError(f, err)

	for _, file := range files {
		content, readErr := os.ReadFile(file)
		require.NoError(f, readErr)
		f.Add(content)
	}

	const head = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"

	for _, body := range []string{
		"  - {name: a, members: [x, y]}\n",
		"  - {name: a, members: []}\n",
		"  - {name: a, connection: c, version: {key: k, interval: 100ms}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: 24h0m0s}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: 24h0m0.000000001s}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: 9223372036854775807ns}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: -5s}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: +5s}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: 1e3s}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: \"\\uff15s\"}}\n",
		"  - {name: a, connection: c, version: {key: k, interval: \" 5s\"}}\n",
		"  - {name: a, connection: c, mode: lookup, layout: keys, missingKey: unknown, onError: member}\n",
		"  - {name: a, connection: c, mode: lookup, lru: {enabled: false}}\n",
		"  - {name: a, connection: c, members: [x]}\n",
		"  - {name: a, members: [x, x]}\n",
		"  - &s {name: a, members: [x]}\n  - *s\n",
		"  - {name: a, members: [\"\"]}\n",
		"  - {name: a, members: [~]}\n",
		"  - {<<: {name: a}, members: [x]}\n",
		"  - {name: a, connection: c, version: {value: !!binary " + strings.Repeat("/", 228) + "}}\n",
		"  - {name: a, members: [&m x" + strings.Repeat(", *m", 2000) + "]}\n",
		"  - {name: a, members: " + strings.Repeat("[", 60) + "x" + strings.Repeat("]", 60) + "}\n",
	} {
		f.Add([]byte(head + body))
	}

	f.Add([]byte(`{"kind":"Segments","segments":[{"name":"a","members":["x"]}]}`))
	f.Add(
		[]byte(`{"kind":"Segments","segments":[{"name":"a","connection":"c","version":{"key":"k","interval":"1s"}}]}`),
	)

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > segmentsFuzzMaxInput {
			t.Skip()
		}

		doc, _, readErr := flagspec.UnmarshalSegments(data)
		if readErr != nil || flagspec.ValidateSegments(doc) != nil || !jsonText(doc) {
			return
		}

		asJSON, marshalErr := jsonkit.Marshal(doc)
		require.NoError(t, marshalErr)

		again, _, againErr := flagspec.UnmarshalSegments(asJSON)
		require.NoError(t, againErr, "a document that validates is written as JSON that the reader refuses: %s", asJSON)
		require.NoError(t, flagspec.ValidateSegments(again), "the document read back no longer validates: %s", asJSON)

		againJSON, marshalAgainErr := jsonkit.Marshal(again)
		require.NoError(t, marshalAgainErr)
		assert.JSONEq(t, string(asJSON), string(againJSON), "the JSON round trip changes the document")

		for i := range doc.Segments {
			seg := &doc.Segments[i]

			def, ok := definition(seg)
			require.True(t, ok, "segment %q validates with an interval that does not parse", seg.Name)

			_, buildErr := segment.NewCatalog(def)
			require.NoError(t, buildErr, "segment %q validates but the engine refuses its definition", seg.Name)

			if seg.Version != nil && seg.Version.Interval != "" {
				interval, parseErr := time.ParseDuration(seg.Version.Interval)
				require.NoError(t, parseErr)
				assert.GreaterOrEqual(t, interval, flagspec.MinVersionInterval)
				assert.LessOrEqual(t, interval, flagspec.MaxSegmentDuration)
			}
		}
	})
}

// jsonText reports whether every string of the document is valid UTF-8: a YAML binary scalar can hold other bytes, and
// JSON cannot carry them (the writer replaces each with U+FFFD), so such a document has no JSON round trip.
func jsonText(doc *flagspec.SegmentsDocument) bool {
	for i := range doc.Segments {
		seg := &doc.Segments[i]
		texts := append([]string{seg.Name, seg.Connection, seg.Mode, seg.Key, seg.Layout, seg.MissingKey, seg.OnError},
			seg.Members...)

		if seg.Version != nil {
			texts = append(texts, seg.Version.Value, seg.Version.Key, seg.Version.Interval)
		}

		for _, text := range texts {
			if !utf8.ValidString(text) {
				return false
			}
		}
	}

	return true
}
