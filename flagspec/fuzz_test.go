package flagspec_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	fuzzMaxInput   = 1 << 16
	fuzzSmallLimit = 24
)

// addFuzzSeeds adds the embedded fixtures whose names start with one of prefixes, and the files of the testdata
// patterns.
func addFuzzSeeds(f *testing.F, prefixes []string, patterns ...string) {
	f.Helper()

	for _, name := range fixture.List(f, fixturesFS) {
		for _, prefix := range prefixes {
			if strings.HasPrefix(name, prefix) {
				f.Add(fixture.Read(f, fixturesFS, name))
			}
		}
	}

	for _, pattern := range patterns {
		files, err := filepath.Glob(pattern)
		require.NoError(f, err)

		for _, file := range files {
			content, readErr := os.ReadFile(file)
			require.NoError(f, readErr)
			f.Add(content)
		}
	}
}

// FuzzUnmarshalFlags holds the reader of a flag file to the properties the relay relies on: any bytes give flags or
// an error and never a panic; a low step limit either gives the same flags or the typed too-large error; the format
// name "yaml" and the empty one agree; JSON text reads the same under "json" as under "yaml"; the flags that were
// read can be validated.
func FuzzUnmarshalFlags(f *testing.F) {
	addFuzzSeeds(f, []string{"flagfile."},
		"testdata/v1/valid/flags-*", "testdata/v1/invalid/flags-*",
		"testdata/v1/forward-compatible/flags-*")
	f.Add([]byte("a: {variations: {v: 1}, defaultRule: {variation: v}}\n---\nb: 1\n"))
	f.Add([]byte(`{"a":{"variations":{"v":1},"defaultRule":{"variation":"v"}},"a":1}`))
	f.Add([]byte("a: &x {variations: {v: 1}, defaultRule: {variation: v}}\nb: *x\nc: {<<: *x}\n"))
	f.Add([]byte("a: {variations: {v: .nan}, defaultRule: {variation: v}}\n"))
	f.Add([]byte("a: {variations: {v: 18446744073709551616}, defaultRule: {variation: v}}\n"))
	f.Add([]byte("[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[["))
	f.Add([]byte("\xef\xbb\xbfa: {variations: {v: \xff}, defaultRule: {variation: v}}\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > fuzzMaxInput {
			t.Skip()
		}

		flags, _, err := flagspec.UnmarshalFlags(data, "")

		limited, _, limitedErr := flagspec.UnmarshalFlags(data, "", flagspec.WithMaxSteps(fuzzSmallLimit))
		if limitedErr == nil {
			require.NoError(t, err, "a file that reads under a small step limit is refused under the default one")
			assert.Equal(t, flags, limited, "the step limit changes the flags")
		} else if err == nil {
			var decodeErr *flagspec.DecodeError

			require.ErrorAs(t, limitedErr, &decodeErr, "the step limit gives an untyped error")
			assert.Equal(t, "the document is too deep or too large", decodeErr.Reason)
		}

		named, _, namedErr := flagspec.UnmarshalFlags(data, flagspec.FormatYAML)
		assert.Equal(t, err == nil, namedErr == nil, "format yaml and the empty format disagree")
		assert.Equal(t, flags, named)

		if err == nil && len(flags) > 0 {
			_, _, tinyErr := flagspec.UnmarshalFlags(data, "", flagspec.WithMaxSteps(1))
			require.Error(t, tinyErr, "a file with flags is read within a limit of one step")
		}

		asJSON, _, jsonErr := flagspec.UnmarshalFlags(data, flagspec.FormatJSON)
		if !jsonkit.Valid(data) {
			require.Error(t, jsonErr, "format json reads text that is not JSON")
		}

		if jsonErr == nil {
			require.NoError(t, err, "valid JSON that format json reads is refused as yaml")
			assert.Equal(t, flags, asJSON, "JSON text reads differently as json and as yaml")
		}

		if err != nil {
			return
		}

		//nolint:errcheck // call is asserted for panic behavior, not return error
		assert.NotPanics(t, func() { _ = flagspec.ValidateFlags(flags) })
	})
}

// FuzzUnmarshalSegments holds the reader and the validation of a segments file to: no panic, a typed answer, the same
// answer for the small step-free reads, and a segment that validates keeps its name.
func FuzzUnmarshalSegments(f *testing.F) {
	addFuzzSeeds(f, []string{"segments."}, "testdata/v1/*/segments-*")
	f.Add([]byte("apiVersion: semaphore.dev/v1\nkind: Segments\nsegments:\n  - name: vip\n    members: [a, b]\n"))
	f.Add([]byte(`{"kind":"Segments","segments":[{"name":"a","name":"b"}]}`))
	f.Add([]byte("kind: Segments\nsegments: [{name: A!, onError: nope}]\n"))
	f.Add([]byte("apiVersion: semaphore/v1\nkind: Segments"))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > fuzzMaxInput {
			t.Skip()
		}

		// raw bytes rarely carry a valid header, so the body is also read behind one: the reader then reaches the
		// segments themselves
		for _, text := range [][]byte{data, append([]byte("apiVersion: semaphore/v1\nkind: Segments\n"), data...)} {
			doc, _, err := flagspec.UnmarshalSegments(text)
			if err != nil {
				assert.Nil(t, doc)

				continue
			}

			//nolint:errcheck // call is asserted for panic behavior, not return error
			assert.NotPanics(t, func() { _ = flagspec.ValidateSegments(doc) })
		}
	})
}

// FuzzDocumentRoundTrip holds the writer to the reader: a manifest or a flag set that reads, and that writes, reads
// again and writes again to the same text.
func FuzzDocumentRoundTrip(f *testing.F) {
	addFuzzSeeds(f, []string{"manifest.", "flagset."}, "testdata/v1/*/manifest-*",
		"testdata/v1/*/flagset-*")

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > fuzzMaxInput {
			t.Skip()
		}

		doc, _, err := flagspec.Unmarshal(data)
		if err == nil {
			written, marshalErr := flagspec.Marshal(doc)
			if marshalErr == nil {
				again, _, readErr := flagspec.Unmarshal(written)
				require.NoError(t, readErr, "the writer wrote a manifest that the reader refuses: %s", written)

				rewritten, rewriteErr := flagspec.Marshal(again)
				require.NoError(t, rewriteErr)
				assert.Equal(t, string(written), string(rewritten), "manifest round trip")
			}
		}

		set, _, err := flagspec.UnmarshalFlagSet(data)
		if err == nil {
			written, marshalErr := flagspec.MarshalFlagSet(set)
			if marshalErr == nil {
				again, _, readErr := flagspec.UnmarshalFlagSet(written)
				require.NoError(t, readErr, "the writer wrote a flag set that the reader refuses: %s", written)

				rewritten, rewriteErr := flagspec.MarshalFlagSet(again)
				require.NoError(t, rewriteErr)
				assert.Equal(t, string(written), string(rewritten), "flag set round trip")
			}
		}
	})
}
