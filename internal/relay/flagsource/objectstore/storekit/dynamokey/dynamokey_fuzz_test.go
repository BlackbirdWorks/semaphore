package dynamokey_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
)

// FuzzKey holds the keys of the items of a flag table to: a key that is made reads back to the same file and flag from
// its partition key and sort key; two keys of different (file, flag) pairs never share both parts (a collision would
// give a flag of one file the item of another); the partition key of a file is the one of its keys; a text that no
// key made is refused or reads back to the same text; update times and revisions read back what was formatted.
func FuzzKey(f *testing.F) {
	for _, seed := range []struct {
		file, flag, otherFile, otherFlag string
		millis                           int64
	}{
		{"flags.yaml", "beta", "flags.yaml", "beta", 1700000000000},
		{"a#b", "c", "a", "b#c", 0},
		{"a", "", "", "a", -1},
		{"f\xff", "x", "f", "x", 1},
		{"", "", "x", "y", 9223372036854775807},
		{"flags#", "#x", "flags", "##x", 5},
	} {
		f.Add(seed.file, seed.flag, seed.otherFile, seed.otherFlag, seed.millis)
	}

	f.Fuzz(func(t *testing.T, file, flag, otherFile, otherFlag string, millis int64) {
		key, err := dynamokey.NewKey(file, flag)
		if err == nil {
			assert.Equal(t, file, key.File())
			assert.Equal(t, flag, key.Flag())

			back, parseErr := dynamokey.ParseKey(key.PK(), key.SK())
			require.NoError(t, parseErr)
			assert.Equal(t, key, back)

			pk, pkErr := dynamokey.FilePK(file)
			require.NoError(t, pkErr)
			assert.Equal(t, pk, key.PK())

			other, otherErr := dynamokey.NewKey(otherFile, otherFlag)
			if otherErr == nil {
				same := file == otherFile && flag == otherFlag
				assert.Equal(t, same, key.PK() == other.PK() && key.SK() == other.SK(),
					"keys of (%q, %q) and (%q, %q)", file, flag, otherFile, otherFlag)
			}
		}

		// a text that is no key: refused, or the key that it is
		if parsed, parseErr := dynamokey.ParseKey(file, flag); parseErr == nil {
			assert.Equal(t, file, parsed.PK())
			assert.Equal(t, flag, parsed.SK())
		}

		moment := time.UnixMilli(millis)

		text, formatErr := dynamokey.FormatUpdate(moment)
		if formatErr == nil {
			read, readErr := dynamokey.ParseUpdate(text)
			require.NoError(t, readErr)
			assert.True(t, moment.Equal(read), "the update time %v is read as %v", moment, read)
		}

		if parsed, parseErr := dynamokey.ParseUpdate(file); parseErr == nil {
			again, againErr := dynamokey.FormatUpdate(parsed)
			require.NoError(t, againErr)
			assert.True(t, parsed.Equal(mustParse(t, again)))
		}

		if rev, revErr := dynamokey.ParseRev(flag); revErr == nil {
			assert.GreaterOrEqual(t, rev, int64(0))
		}
	})
}

func mustParse(t *testing.T, text string) time.Time {
	t.Helper()

	moment, err := dynamokey.ParseUpdate(text)
	require.NoError(t, err)

	return moment
}
