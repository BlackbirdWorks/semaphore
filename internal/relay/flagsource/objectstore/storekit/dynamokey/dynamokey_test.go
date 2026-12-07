package dynamokey_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
)

// filePK is the partition key of the file f.
const filePK = "v1#f"

func TestFilePK(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		file    string
		wantPK  string
	}{
		{name: "plain", file: "checkout", wantPK: "v1#checkout"},
		{name: "separator and percent stay as they are", file: "a#b%23c", wantPK: "v1#a#b%23c"},
		{name: "unicode", file: "größe", wantPK: "v1#größe"},
		{
			name:   "the longest",
			file:   strings.Repeat("a", dynamokey.MaxFileBytes),
			wantPK: "v1#" + strings.Repeat("a", dynamokey.MaxFileBytes),
		},
		{name: "one byte too long", file: strings.Repeat("a", dynamokey.MaxFileBytes+1), wantErr: dynamokey.ErrTooLong},
		{name: "an empty file", file: "", wantErr: dynamokey.ErrEmpty},
		{name: "not UTF-8", file: "a\xffb", wantErr: dynamokey.ErrNotUTF8},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamokey.FilePK(tt.file)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantPK, got)

			if tt.wantErr == nil {
				file, parseErr := dynamokey.ParseFile(got)
				require.NoError(t, parseErr)
				assert.Equal(t, tt.file, file)
			}
		})
	}
}

func TestParseFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		pk       string
		wantFile string
	}{
		{name: "a file", pk: "v1#x", wantFile: "x"},
		{name: "another version", pk: "v2#x", wantErr: dynamokey.ErrNotKey},
		{name: "no prefix", pk: "x", wantErr: dynamokey.ErrNotKey},
		{name: "only the prefix", pk: "v1#", wantErr: dynamokey.ErrEmpty},
		{name: "too long", pk: "v1#" + strings.Repeat("a", dynamokey.MaxFileBytes+1), wantErr: dynamokey.ErrTooLong},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamokey.ParseFile(tt.pk)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantFile, got)
		})
	}
}

func TestNewKey_RoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		file    string
		flag    string
		wantSK  string
	}{
		{name: "plain", file: "checkout", flag: "new-ui", wantSK: "flag#new-ui"},
		{name: "separators in both", file: "a#b", flag: "x#y#z", wantSK: "flag#x#y#z"},
		{name: "percent", file: "100%", flag: "%23", wantSK: "flag#%23"},
		{name: "a flag that looks like a prefix", file: "f", flag: "flag#flag#", wantSK: "flag#flag#flag#"},
		{name: "the longest flag", file: "f", flag: strings.Repeat("é", dynamokey.MaxFlagBytes/2),
			wantSK: "flag#" + strings.Repeat("é", dynamokey.MaxFlagBytes/2)},
		{name: "flag at the byte limit", file: "f", flag: strings.Repeat("a", dynamokey.MaxFlagBytes),
			wantSK: "flag#" + strings.Repeat("a", dynamokey.MaxFlagBytes)},
		{name: "flag one byte too long", file: "f", flag: strings.Repeat("a", dynamokey.MaxFlagBytes+1),
			wantErr: dynamokey.ErrTooLong},
		{name: "empty flag", file: "f", flag: "", wantErr: dynamokey.ErrEmpty},
		{name: "no file", file: "", flag: "x", wantErr: dynamokey.ErrEmpty},
		{name: "flag not UTF-8", file: "f", flag: "\xc3", wantErr: dynamokey.ErrNotUTF8},
		{name: "file not UTF-8", file: "\xc3\x28", flag: "x", wantErr: dynamokey.ErrNotUTF8},
		{name: "file too long", file: strings.Repeat("a", dynamokey.MaxFileBytes+1), flag: "x",
			wantErr: dynamokey.ErrTooLong},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key, err := dynamokey.NewKey(tt.file, tt.flag)
			require.ErrorIs(t, err, tt.wantErr)

			if tt.wantErr != nil {
				return
			}

			assert.Equal(t, "v1#"+tt.file, key.PK())
			assert.Equal(t, tt.wantSK, key.SK())
			assert.LessOrEqual(t, len(key.PK()), 2048)
			assert.LessOrEqual(t, len(key.SK()), 1024)

			back, err := dynamokey.ParseKey(key.PK(), key.SK())
			require.NoError(t, err)
			assert.Equal(t, key, back)
			assert.Equal(t, tt.file, back.File())
			assert.Equal(t, tt.flag, back.Flag())
		})
	}
}

func TestParseKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		pk      string
		sk      string
	}{
		{name: "the counter item is no flag", pk: filePK, sk: dynamokey.CounterSK, wantErr: dynamokey.ErrNotKey},
		{name: "another sort prefix", pk: filePK, sk: "other#x", wantErr: dynamokey.ErrNotKey},
		{name: "another partition prefix", pk: "u1#f", sk: "flag#x", wantErr: dynamokey.ErrNotKey},
		{name: "empty flag", pk: filePK, sk: "flag#", wantErr: dynamokey.ErrEmpty},
		{name: "empty keys", pk: "", sk: "", wantErr: dynamokey.ErrNotKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dynamokey.ParseKey(tt.pk, tt.sk)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestMaxBytes(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 2045, dynamokey.MaxFileBytes, "2,048 bytes less the three of v1#")
	assert.Equal(t, 1019, dynamokey.MaxFlagBytes, "1,024 bytes less the five of flag#")
}

func TestFormatUpdate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		at      time.Time
		wantErr error
		name    string
		want    string
	}{
		{name: "epoch", at: time.UnixMilli(0), want: "0"},
		{name: "milliseconds", at: time.Date(2026, 12, 6, 1, 2, 3, 456000000, time.UTC), want: "1796518923456"},
		{name: "a zone does not matter", at: time.Date(2026, 12, 6, 3, 2, 3, 456000000, time.FixedZone("x", 7200)),
			want: "1796518923456"},
		{name: "below a millisecond is cut", at: time.UnixMilli(5).Add(999 * time.Microsecond), want: "5"},
		{name: "before the epoch", at: time.UnixMilli(-1), wantErr: dynamokey.ErrTime},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamokey.FormatUpdate(tt.at)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseUpdate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		wantAt  time.Time
		name    string
		value   string
	}{
		{name: "zero", value: "0", wantAt: time.UnixMilli(0).UTC()},
		{name: "a time", value: "1796518923456", wantAt: time.Date(2026, 12, 6, 1, 2, 3, 456000000, time.UTC)},
		{name: "a fraction", value: "1.5", wantErr: dynamokey.ErrTime},
		{name: "an exponent", value: "1e3", wantErr: dynamokey.ErrTime},
		{name: "a sign", value: "+5", wantErr: dynamokey.ErrTime},
		{name: "a leading zero", value: "05", wantErr: dynamokey.ErrTime},
		{name: "negative", value: "-5", wantErr: dynamokey.ErrTime},
		{name: "empty", value: "", wantErr: dynamokey.ErrTime},
		{name: "text", value: "soon", wantErr: dynamokey.ErrTime},
		{name: "too big", value: "99999999999999999999", wantErr: dynamokey.ErrTime},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamokey.ParseUpdate(tt.value)
			require.ErrorIs(t, err, tt.wantErr)
			assert.True(t, tt.wantAt.Equal(got), "got %v want %v", got, tt.wantAt)
		})
	}
}

// TestUpdate_Order checks the ordering property: the values order as numbers (the order of the index) exactly as the
// times order, and a parse gives back the time cut to the millisecond.
func TestUpdate_Order(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	steps := []time.Duration{0, time.Millisecond, 9 * time.Millisecond, 10 * time.Millisecond, 999 * time.Millisecond,
		time.Second, 24 * time.Hour, 100000 * time.Hour}

	var previous time.Time

	for i, step := range steps {
		when := base.Add(step)

		text, err := dynamokey.FormatUpdate(when)
		require.NoError(t, err)

		back, err := dynamokey.ParseUpdate(text)
		require.NoError(t, err)
		assert.True(t, when.Equal(back))

		if i > 0 {
			assert.True(t, previous.Before(back), "step %d", i)
			assert.Greater(t, back.UnixMilli(), previous.UnixMilli())
		}

		previous = back
	}
}

func TestTombstoneTTL(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 6, 0, 0, 0, 500000000, time.UTC)

	assert.Equal(t, "1797120000", dynamokey.TombstoneTTL(at), "seven days after, in whole seconds")
	assert.Equal(t, 7*24*time.Hour, dynamokey.TombstoneRetention)
}

func TestNames(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "changed", dynamokey.IndexChanged)
	assert.Equal(t, "semaphore_flags", dynamokey.DefaultTable)
	assert.Equal(t, []string{"pk", "sk", "flag", "def", "upd", "rev", "del", "ttl", "count"}, []string{
		dynamokey.AttrPK, dynamokey.AttrSK, dynamokey.AttrFlag, dynamokey.AttrDef, dynamokey.AttrUpd, dynamokey.AttrRev,
		dynamokey.AttrDel, dynamokey.AttrTTL, dynamokey.AttrCount,
	})
}
