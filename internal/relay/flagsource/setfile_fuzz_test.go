package flagsource_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const marker = "zqxjvk"

// FuzzDecodeSetFile holds the reader of a flag set file (a file of the bucket, so untrusted) to: no panic, no hang;
// an error is a *ProblemError that holds no text of the file (the marker that the seeds carry never comes back); a
// file that reads is written as JSON, and that JSON reads to the same file.
func FuzzDecodeSetFile(f *testing.F) {
	for _, seed := range []string{
		"name: shop\napiKeys: [k1, k2]\nflags:\n  - {key: f.yaml}\n  - {prefix: dir/, connection: other}\n" +
			"segments:\n  - {key: s.json}\n",
		"flags:\n  - {key: ../../etc/passwd}\n  - {key: /abs.yaml}\n  - {key: \"a\\\\b.yaml\"}\n" +
			"  - {key: \"a\\u0000b.yaml\"}\n",
		"flags:\n  - {prefix: \"a//b/\"}\n  - {key: a/./b.yaml}\n  - {key: a/../b.yaml}\n",
		"flagz: [" + marker + "]\n",
		"apiKeys: " + marker + "\n",
		"name: a\n---\nname: " + marker + "\n",
		"a: &a [*a, *a]\nflags: *a\n",
		"flags: &f [{key: x.yaml}]\nsegments: *f\n",
		"\xef\xbb\xbfname: shop\n",
		"{\"name\": \"shop\", \"flags\": [{\"key\": \"f.json\"}]}",
		"flags: [{key: f.yaml, key: g.yaml}]\n",
		"flags: [" + marker + "\n",
		"{<<,000,{}}",
		"name: n\nflags: [{<<,000,{}}]\n",
		"apiKeys: [~]\n",
		"apiKeys:\n  -\n",
		"apiKeys: [\"\"]\n",
		"public: true\nflags:\n  - {key: f.yaml}\n",
		"a: &a [*a]\napiKeys: *a\n",
		"a: &n ~\napiKeys: [*n]\n",
		"",
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			t.Skip()
		}

		file, err := flagsource.DecodeSetFile(data)
		if err != nil {
			assert.Nil(t, file)

			var problem *flagsource.ProblemError

			require.ErrorAs(t, err, &problem)

			if strings.Contains(string(data), marker) {
				assert.NotContains(t, err.Error(), marker, "an error holds text of the file")
			}

			return
		}

		written, err := jsonkit.Marshal(file)
		require.NoError(t, err)

		// the JSON encoder leaves DEL, the C1 controls and the two last non-characters as they are, and the
		// YAML reader refuses them there: the bootstrap flag set escapes them (see the polling package)
		if strings.ContainsFunc(string(written), unreadable) {
			return
		}

		again, err := flagsource.DecodeSetFile(written)
		require.NoError(t, err, "a file that was read is written as JSON that is refused: %s", written)

		// an empty list and a missing one are the same file: the JSON of both is what is compared
		againWritten, err := jsonkit.Marshal(again)
		require.NoError(t, err)
		assert.JSONEq(t, string(written), string(againWritten))
	})
}

func unreadable(char rune) bool {
	return char == 0x7f || (char >= 0x80 && char <= 0x9f) || char == 0xfffe || char == 0xffff
}
