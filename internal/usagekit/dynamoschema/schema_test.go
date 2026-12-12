package dynamoschema_test

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// hour is the hour of the keys of these tests.
func hourOf() time.Time { return time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC) }

// keysOf are the partition keys of a flag set: of an hour, of a day and of its last uses.
func keysOf(set string) []string {
	return []string{
		dynamoschema.HourPK(set, hourOf(), "0a"), dynamoschema.DayPK(set, hourOf(), "0a"), dynamoschema.LastPK(set),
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
		{name: "hour", got: dynamoschema.HourPK("web", hourOf(), "0a"), want: "u3#h#2026-12-09T14#web#0a"},
		{
			name: "hour in another zone is UTC",
			got:  dynamoschema.HourPK("web", hourOf().In(local), "0a"),
			want: "u3#h#2026-12-09T14#web#0a",
		},
		{name: "day", got: dynamoschema.DayPK("web", hourOf(), "0a"), want: "u3#d#2026-12-09#web#0a"},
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
	assert.LessOrEqual(t, len(dynamoschema.HourPK(longest, hourOf(), "ff")), 2048)
}

func TestShard(t *testing.T) {
	t.Parallel()

	// the values are part of the stored format: a writer and a reader on different versions must agree on them
	tests := []struct {
		flag string
		want string
	}{
		{flag: "a", want: "2c"},
		{flag: "checkout", want: "39"},
		{flag: "new-ui", want: "8e"},
		{flag: "flag-0", want: "1a"},
		{flag: "flag-1", want: "ad"},
		{flag: "\u65e5\u672c\u8a9e", want: "e7"},
		{flag: "a#b", want: "6d"},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dynamoschema.Shard(tt.flag))
		})
	}
}

func TestShardNames(t *testing.T) {
	t.Parallel()

	names := dynamoschema.ShardNames()

	require.Len(t, names, dynamoschema.Shards)
	assert.Equal(t, "00", names[0])
	assert.Equal(t, "ff", names[len(names)-1])

	for _, flag := range []string{"a", "b", "c", "checkout", "x/y"} {
		assert.Contains(t, names, dynamoschema.Shard(flag))
	}
}

func TestCounterSK(t *testing.T) {
	t.Parallel()

	writer := "0123456789abcdef0123456789abcdef"

	assert.Equal(t, writer, dynamoschema.CounterSK(writer, 0))
	assert.Equal(t, writer+"#1", dynamoschema.CounterSK(writer, 1))
	assert.Equal(t, writer+"#12", dynamoschema.CounterSK(writer, 12))
}

func TestPassDue(t *testing.T) {
	t.Parallel()

	end := hourOf().Add(time.Hour)

	tests := []struct {
		at   time.Time
		name string
		want int
	}{
		{dynamoschema.FirstPassAt(end).Add(-time.Second), "before the first pass", 0},
		{dynamoschema.FirstPassAt(end), "the first pass", dynamoschema.PassFirst},
		{dynamoschema.SecondPassAt(end).Add(-time.Second), "between the first and the second", dynamoschema.PassFirst},
		{dynamoschema.SecondPassAt(end), "the second pass", dynamoschema.PassSecond},
		{dynamoschema.FinalPassAt(end), "the final pass", dynamoschema.PassFinal},
		{dynamoschema.ConfirmPassAt(end).Add(-time.Second), "before the confirm pass", dynamoschema.PassFinal},
		{dynamoschema.ConfirmPassAt(end), "the confirm pass", dynamoschema.PassConfirm},
		{dynamoschema.ConfirmPassAt(end).Add(1000 * time.Hour), "long after", dynamoschema.PassConfirm},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, row.want, dynamoschema.PassDue(end, row.at))
		})
	}

	assert.Equal(t, 6*time.Hour, dynamoschema.SecondPassAt(end).Sub(end))
	assert.Equal(t, dynamoschema.FirstPassAge, dynamoschema.FirstPassAt(end).Sub(end))
	assert.Equal(t, dynamoschema.ConfirmDelay, dynamoschema.ConfirmPassAt(end).Sub(dynamoschema.FinalPassAt(end)))
}

func TestAggregateKeys(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "u4#h#2026-12-09T14#web", dynamoschema.AggHourPK("web", hourOf()))
	assert.Equal(t, "u4#d#2026-12-09#web", dynamoschema.AggDayPK("web", hourOf()))
	assert.Equal(t, "u4#h#2026-12-09T14#a%23b", dynamoschema.AggHourPK("a#b", hourOf()))

	rows := []struct {
		name      string
		sortKey   string
		wantShard string
		wantPart  int
		wantOK    bool
	}{
		{name: "first part", sortKey: dynamoschema.AggShardSK("0a", 0), wantShard: "0a", wantPart: 0, wantOK: true},
		{name: "third part", sortKey: dynamoschema.AggShardSK("ff", 2), wantShard: "ff", wantPart: 2, wantOK: true},
		{name: "the marker is no shard", sortKey: dynamoschema.MarkerSK},
		{name: "the claim is no shard", sortKey: dynamoschema.ClaimSK},
		{name: "upper case", sortKey: "0A"},
		{name: "part zero spelled out", sortKey: "0a#0"},
		{name: "part with a sign", sortKey: "0a#+1"},
		{name: "no part number", sortKey: "0a#"},
		{name: "long shard", sortKey: "0a0"},
	}

	for _, row := range rows {
		shard, part, ok := dynamoschema.ParseAggShardSK(row.sortKey)
		assert.Equal(t, row.wantOK, ok, row.name)
		assert.Equal(t, row.wantShard, shard, row.name)
		assert.Equal(t, row.wantPart, part, row.name)
	}

	assert.Less(t, dynamoschema.ClaimSK, dynamoschema.AggShardSK("00", 0), "bookkeeping sorts first")
}

func TestSplitTotals(t *testing.T) {
	t.Parallel()

	small := map[string]int64{"b": 2, "a": 1}
	assert.Equal(t, []map[string]int64{small}, dynamoschema.SplitTotals(small))
	assert.Equal(t, []map[string]int64{{}}, dynamoschema.SplitTotals(nil))

	big := map[string]int64{}
	long := strings.Repeat("x", 900)

	for i := range 400 {
		big[fmt.Sprintf("%s%04d", long, i)] = int64(i)
	}

	parts := dynamoschema.SplitTotals(big)
	assert.Len(t, parts, 2)

	merged := map[string]int64{}

	for _, part := range parts {
		maps.Copy(merged, part)
	}

	assert.Equal(t, big, merged)
	assert.Equal(t, parts, dynamoschema.SplitTotals(big), "deterministic")
}
