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
	return []string{dynamoschema.HourPK(set, hourOf()), dynamoschema.DayPK(set, hourOf()), dynamoschema.LastPK(set)}
}

func TestKeys(t *testing.T) {
	t.Parallel()

	local := time.FixedZone("x", 3*3600)

	tests := []struct {
		name string
		got  string
		want string
	}{
		{name: "hour", got: dynamoschema.HourPK("web", hourOf()), want: "u1#h#2026-12-09T14#web"},
		{
			name: "hour in another zone is UTC",
			got:  dynamoschema.HourPK("web", hourOf().In(local)),
			want: "u1#h#2026-12-09T14#web",
		},
		{name: "day", got: dynamoschema.DayPK("web", hourOf()), want: "u1#d#2026-12-09#web"},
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

func TestSetOf_RoundTrip(t *testing.T) {
	t.Parallel()

	sets := []string{
		"",
		"web",
		"a#b",
		"%",
		"%23",
		"%2523",
		"##",
		"h#2026-12-09T14#web",
		"last",
		"\u65e5\u672c\u8a9e#\u2713",
		"a b/c",
	}

	for _, set := range sets {
		for _, pk := range keysOf(set) {
			got, ok := dynamoschema.SetOf(pk)
			require.True(t, ok, pk)
			assert.Equal(t, set, got, pk)
		}
	}
}

func TestKeys_NeverCollide(t *testing.T) {
	t.Parallel()

	seen := map[string]string{}

	for _, set := range []string{"a", "a#", "#a", "a%23", "a#h", "%", "%25", "a#b", "a%23b"} {
		for _, pk := range keysOf(set) {
			other, dup := seen[pk]
			assert.False(t, dup, "%q and %q make the key %q", set, other, pk)

			seen[pk] = set
		}
	}
}

func TestSetOf_ForeignKeys(t *testing.T) {
	t.Parallel()

	for _, pk := range []string{"", "x", "u1", "u1#h", "u1#h#2026-12-09T14", "u2#last#web", "u1#x#a#b"} {
		_, ok := dynamoschema.SetOf(pk)
		assert.False(t, ok, pk)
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
		{name: "empty", flag: "", want: false},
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
		{name: "empty", set: "", want: true},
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
