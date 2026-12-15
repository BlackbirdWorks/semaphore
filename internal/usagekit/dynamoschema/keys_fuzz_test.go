package dynamoschema_test

import (
	"math"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// unescape reverses the percent form of a flag set in a partition key: the only escapes in it are those of "#" and "%".
func unescape(text string) string {
	out, err := url.PathUnescape(text)
	if err != nil {
		return "\x00 " + text // never a flag set that the escape made
	}

	return out
}

// everyKeyOf is every partition key that a flag set has.
func everyKeyOf(set string, at time.Time) map[string]string {
	return map[string]string{
		"hour":       dynamoschema.HourPK(set, at, "0a"),
		"day":        dynamoschema.DayPK(set, at, "0a"),
		"legacyHour": dynamoschema.LegacyHourPK(set, at),
		"legacyDay":  dynamoschema.LegacyDayPK(set, at),
		"lastUse":    dynamoschema.LastPK(set),
	}
}

// setOf is the part of a partition key that holds the flag set, found as a reader does: by the separators.
func setOf(kind, key string) string {
	parts := strings.Split(key, "#")
	if strings.HasPrefix(kind, "hour") || strings.HasPrefix(kind, "day") {
		return parts[len(parts)-2] // the shard follows the set
	}

	return parts[len(parts)-1]
}

// FuzzPartitionKeys: no two flag sets make the same partition key, whatever the kind of the key, and the flag set is
// found again in its key: a name with "#" or "%" cannot stand for another set or escape its partition.
func FuzzPartitionKeys(f *testing.F) {
	for _, seed := range [][2]string{
		{"a", "b"}, {"a#b", "a"}, {"a%23b", "a#b"}, {"a#", "a%23"}, {"%", "x%25"}, {"%2", "%"}, {"", "#"}, {"x#h#y", "x"},
		{"u3#h#2030-01-01T00#a#00", "a"}, {"a#00", "a"}, {strings.Repeat("#", 1024), strings.Repeat("%23", 1024)},
	} {
		f.Add(seed[0], seed[1])
	}

	at := time.Date(2030, time.January, 2, 3, 0, 0, 0, time.UTC)

	f.Fuzz(func(t *testing.T, one, other string) {
		first, second := everyKeyOf(one, at), everyKeyOf(other, at)

		for kind, key := range first {
			assert.Equal(t, one, unescape(setOf(kind, key)), "%s: the set is not found in %q", kind, key)

			for otherKind, otherKey := range second {
				if kind != otherKind || one != other {
					assert.NotEqual(t, key, otherKey, "%s and %s: one key for two sets or kinds", kind, otherKind)
				}
			}
		}

		if dynamoschema.HoldableSet(one) {
			assert.LessOrEqual(t, len(first["hour"]), 2048, "a set that is held makes a key that DynamoDB takes")
		}
	})
}

// FuzzLastGSK: the keys of the index of the last uses sort as (time, flag key): the order of the bytes of the keys is
// the order of the pairs, whatever the flag keys hold ("#" included), and a time before the epoch has no key.
func FuzzLastGSK(f *testing.F) {
	for _, seed := range []struct {
		one, other string
		first, sec int64
	}{
		{"a", "b", 1, 1}, {"a#", "a", 5, 5}, {"b", "a", 4, 5}, {"a", "a", 0, math.MaxInt64}, {"", "#", 9, 10},
		{"a", "a", -1, 3}, {"x", "y", math.MaxInt64, math.MaxInt64 - 1},
	} {
		f.Add(seed.one, seed.other, seed.first, seed.sec)
	}

	f.Fuzz(func(t *testing.T, one, other string, first, second int64) {
		left, leftOK := dynamoschema.LastGSK(first, one)
		right, rightOK := dynamoschema.LastGSK(second, other)

		assert.Equal(t, first >= 0, leftOK)
		assert.Equal(t, second >= 0, rightOK)

		if !leftOK || !rightOK {
			return
		}

		var want int

		switch {
		case first < second:
			want = -1
		case first > second:
			want = 1
		default:
			want = strings.Compare(one, other)
		}

		require.Equal(t, want, strings.Compare(left, right), "keys %q and %q", left, right)
	})
}
