package dynamoschema_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
)

// hour is the hour of the keys of these tests.
func hourOf() time.Time { return time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC) }

// keysOf are the partition keys of a flag set: of an hour, of a day and of its last uses.
func keysOf(set string) []string {
	return []string{
		dynamoschema.HourPK(set, hourOf()), dynamoschema.DayPK(set, hourOf()), dynamoschema.LastPK(set),
		dynamoschema.LegacyHourPK(set, hourOf()), dynamoschema.LegacyDayPK(set, hourOf()),
	}
}

func TestKeys(t *testing.T) {
	t.Parallel()

	local := time.FixedZone("x", 3*3600)

	tests := []struct {
		name string
		got  string
		want string
	}{
		{name: "hour", got: dynamoschema.HourPK("web", hourOf()), want: "u2#h#2026-12-09T14#web"},
		{
			name: "hour in another zone is UTC",
			got:  dynamoschema.HourPK("web", hourOf().In(local)),
			want: "u2#h#2026-12-09T14#web",
		},
		{name: "day", got: dynamoschema.DayPK("web", hourOf()), want: "u2#d#2026-12-09#web"},
		{name: "legacy hour", got: dynamoschema.LegacyHourPK("web", hourOf()), want: "u1#h#2026-12-09T14#web"},
		{name: "legacy day", got: dynamoschema.LegacyDayPK("web", hourOf()), want: "u1#d#2026-12-09#web"},
		{name: "last", got: dynamoschema.LastPK("web"), want: "u1#last#web"},
		{name: "separator and percent escaped", got: dynamoschema.LastPK("a#b%c"), want: "u1#last#a%23b%25c"},
		{name: "empty set", got: dynamoschema.LastPK(""), want: "u1#last#"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.got)
		})
	}
}

func TestKeys_NeverCollide(t *testing.T) {
	t.Parallel()

	seen := map[string]string{}

	for _, set := range []string{
		"", "a", "a#", "#a", "a%23", "a#h", "%", "%25", "%2523", "##", "a#b", "a%23b", "h#2026-12-09T14#web", "last",
	} {
		for _, pk := range keysOf(set) {
			other, dup := seen[pk]
			assert.False(t, dup, "%q and %q make the key %q", set, other, pk)

			seen[pk] = set
		}
	}
}

func TestLastGSK(t *testing.T) {
	t.Parallel()

	got, ok := dynamoschema.LastGSK(1_765_000_000, "flag")
	require.True(t, ok)
	assert.Equal(t, "00000000001765000000#flag", got)

	_, ok = dynamoschema.LastGSK(-1, "flag")
	assert.False(t, ok)

	older, _ := dynamoschema.LastGSK(999, "z")
	newer, _ := dynamoschema.LastGSK(1000, "a")
	sameA, _ := dynamoschema.LastGSK(1000, "a")
	sameB, _ := dynamoschema.LastGSK(1000, "b")

	assert.Less(t, older, newer, "the order is the order of the times")
	assert.Less(t, sameA, sameB, "equal times order by flag")

	widest, _ := dynamoschema.LastGSK(1<<63-1, strings.Repeat("f", dynamoschema.MaxFlagBytes))
	assert.LessOrEqual(t, len(widest), 1024)
}

func TestHoldable(t *testing.T) {
	t.Parallel()

	flags := []struct {
		name string
		flag string
		want bool
	}{
		{name: "plain", flag: "f", want: true},
		{name: "unicode", flag: "\u65e5\u672c\u8a9e", want: true},
		{name: "empty flag", flag: "", want: false},
		{name: "at the bound", flag: strings.Repeat("f", dynamoschema.MaxFlagBytes), want: true},
		{name: "over the bound", flag: strings.Repeat("f", dynamoschema.MaxFlagBytes+1), want: false},
		{name: "invalid UTF-8", flag: "a\xffb", want: false},
	}

	for _, tt := range flags {
		t.Run("flag "+tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dynamoschema.HoldableFlag(tt.flag))
		})
	}

	sets := []struct {
		name string
		set  string
		want bool
	}{
		{name: "empty set", set: "", want: true},
		{name: "1024 bytes", set: strings.Repeat("s", 1024), want: true},
		{name: "every byte escaped fits no key", set: strings.Repeat("#", 1024), want: false},
		{name: "1025 bytes", set: strings.Repeat("s", 1025), want: false},
		{name: "invalid UTF-8", set: "a\xff", want: false},
	}

	for _, tt := range sets {
		t.Run("set "+tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dynamoschema.HoldableSet(tt.set))
		})
	}

	// the longest set that is held makes a key within the limit
	longest := strings.Repeat("#", 600)
	assert.True(t, dynamoschema.HoldableSet(longest))
	assert.LessOrEqual(t, len(dynamoschema.HourPK(longest, hourOf())), 2048)
}

const writerOf = "0123456789abcdef0123456789abcdef"

func TestCounterSK(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		sk         string
		wantFlag   string
		wantWriter string
		wantOK     bool
	}{
		{name: "plain", sk: dynamoschema.CounterSK("f", writerOf), wantFlag: "f", wantWriter: writerOf, wantOK: true},
		{
			name: "a flag with the separator", sk: dynamoschema.CounterSK("a#b#c", writerOf), wantFlag: "a#b#c",
			wantWriter: writerOf, wantOK: true,
		},
		{name: "no flag", sk: "#" + writerOf},
		{name: "legacy key", sk: "flag"},
		{name: "short writer", sk: "f#0123"},
		{name: "upper case writer", sk: "f#0123456789ABCDEF0123456789abcdef"},
		{name: "no separator", sk: "fx" + writerOf},
		{name: "empty sort key", sk: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag, writer, ok := dynamoschema.SplitCounterSK(tt.sk)

			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantFlag, flag)
			assert.Equal(t, tt.wantWriter, writer)
		})
	}
}

func TestCounterRange(t *testing.T) {
	t.Parallel()

	low, high := dynamoschema.CounterRange("f")

	assert.Equal(t, "f#"+strings.Repeat("0", dynamoschema.WriterWidth), low)
	assert.Equal(t, "f#"+strings.Repeat("f", dynamoschema.WriterWidth), high)
	assert.GreaterOrEqual(t, dynamoschema.CounterSK("f", writerOf), low)
	assert.LessOrEqual(t, dynamoschema.CounterSK("f", writerOf), high)
	assert.LessOrEqual(
		t, len(dynamoschema.CounterSK(strings.Repeat("f", dynamoschema.MaxFlagBytes), writerOf)), 1024,
	)
}
