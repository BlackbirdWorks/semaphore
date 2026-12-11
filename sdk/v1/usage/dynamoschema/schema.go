package dynamoschema

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// The attributes of the items. pk and sk are the key of the table; gpk and gsk are the key of the index [LastIndex],
// and only the items of last uses have them, so the index holds no counter.
const (
	AttrPK  = "pk"
	AttrSK  = "sk"
	AttrN   = "n"
	AttrAt  = "at"
	AttrExp = "exp"
	AttrGPK = "gpk"
	AttrGSK = "gsk"
)

// LastIndex is the name of the global secondary index on gpk and gsk.
const LastIndex = "last-index"

// DefaultTable is the table name that an empty one stands for.
const DefaultTable = "semaphore_usage"

// Limits of DynamoDB that the names must keep: a partition key of 2,048 bytes, and a sort key of 1,024 bytes, also
// the one of an index.
const (
	maxPartitionKey = 2048
	maxSortKey      = 1024
)

// gsKeyPad is the width of the time in a [LastGSK]: an int64 has at most 19 digits, and a spare one keeps the width a
// round number.
const gsKeyPad = 20

// WriterWidth is the width of the writer part of the sort key of a counter: 24 hexadecimal digits of the random
// identity of one exporter plus 8 digits of its generation (see [WriterKey]).
const WriterWidth = 32

// MaxFlagBytes is the longest flag key that is stored: the sort key of a counter is the flag key, a separator and the
// writer part ([WriterWidth]), and must fit the 1,024 bytes of a sort key (the sort key of the index is shorter).
const MaxFlagBytes = maxSortKey - 1 - WriterWidth

// MaxLegacyFlagBytes is the longest flag key that earlier versions stored: the sort key of the index of a last use is
// the time ([LastGSK]), a separator and the flag key. Counters of the shared layout and last uses of that length are
// still read ([LegacyHoldableFlag]); no counter of that length is written any more.
const MaxLegacyFlagBytes = maxSortKey - 1 - gsKeyPad

const (
	// legacyVersion is the version of the counters that all relays shared (written with ADD): still read, never written.
	legacyVersion = "u1"
	// version is the version of the counters of one writer each, and of the last uses, whose layout did not change.
	version     = "u2"
	lastVersion = "u1"
	sep         = "#"
	lastTag     = "last"
	hourTag     = "h"
	dayTag      = "d"
	hourForm    = "2006-01-02T15"
	dayForm     = "2006-01-02"
)

// longestPrefix is the longest part of a partition key that is not the flag set: the version, the resolution, the
// longest time (a five digit year, to be safe) and the separators.
const longestPrefix = len(version+sep+hourTag+sep) + len("12345-01-02T15") + len(sep)

// escape writes the characters that the key syntax uses in their percent form ("%" first, so that the "%" of an escape
// is not escaped again), so that two flag sets never make the same key.
func escape(name string) string {
	return strings.ReplaceAll(strings.ReplaceAll(name, "%", "%25"), "#", "%23")
}

// HourPK is the partition key of the counters of the hour that starts at start (UTC) in a flag set: one item for each
// flag and writer (see [CounterSK]). The flag set is escaped ("#" and "%"), so that no flag set can make the key of
// another.
func HourPK(flagSet string, start time.Time) string {
	return version + sep + hourTag + sep + start.UTC().Format(hourForm) + sep + escape(flagSet)
}

// DayPK is the partition key of the counters of the day that starts at start (UTC) in a flag set.
func DayPK(flagSet string, start time.Time) string {
	return version + sep + dayTag + sep + start.UTC().Format(dayForm) + sep + escape(flagSet)
}

// LegacyHourPK is the partition key of the counters of the hour that earlier versions wrote: one item for each flag,
// shared by all writers, the sort key is the flag key. It is read and never written.
func LegacyHourPK(flagSet string, start time.Time) string {
	return legacyVersion + sep + hourTag + sep + start.UTC().Format(hourForm) + sep + escape(flagSet)
}

// LegacyDayPK is the partition key of the counters of the day that earlier versions wrote; see [LegacyHourPK].
func LegacyDayPK(flagSet string, start time.Time) string {
	return legacyVersion + sep + dayTag + sep + start.UTC().Format(dayForm) + sep + escape(flagSet)
}

// ValidWriter reports whether writer is a writer part: exactly [WriterWidth] lowercase hexadecimal digits.
func ValidWriter(writer string) bool {
	if len(writer) != WriterWidth {
		return false
	}

	for i := range len(writer) {
		c := writer[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}

	return true
}

// CounterSK is the sort key of the counter of one flag written by one writer: the flag key, a separator and the
// writer part. The writer part has a fixed width, so [SplitCounterSK] finds the flag key from the end whatever
// characters it holds.
func CounterSK(flag, writer string) string { return flag + sep + writer }

// SplitCounterSK is the flag key and the writer of the sort key of a counter; false for a key that is not one.
func SplitCounterSK(sortKey string) (string, string, bool) {
	cut := len(sortKey) - WriterWidth - len(sep)
	if cut < 1 || sortKey[cut:cut+len(sep)] != sep {
		return "", "", false
	}

	writer := sortKey[cut+len(sep):]
	if !ValidWriter(writer) {
		return "", "", false
	}

	return sortKey[:cut], writer, true
}

// CounterRange is the lowest and the highest sort key that the counters of one flag can have: the sort keys of other
// flags that start with the same bytes can fall in it too, so a reader keeps the ones that [SplitCounterSK] gives the
// flag for.
func CounterRange(flag string) (string, string) {
	return flag + sep + strings.Repeat("0", WriterWidth), flag + sep + strings.Repeat("f", WriterWidth)
}

// LastPK is the partition key of the last uses of a flag set; the sort key is the flag key.
func LastPK(flagSet string) string {
	return lastVersion + sep + lastTag + sep + escape(flagSet)
}

// LastGSK is the sort key of the index for a last use: the time in Unix seconds, zero padded to a fixed width, a
// separator and the flag key, so that the bytewise order of the keys is the order of (time, flag key). It is false for
// a time before the epoch, which the fixed width cannot order.
func LastGSK(at int64, flag string) (string, bool) {
	if at < 0 {
		return "", false
	}

	return fmt.Sprintf("%0*d", gsKeyPad, at) + sep + flag, true
}

// HoldableFlag reports whether a flag key can be stored: not empty (a key of DynamoDB cannot be), valid UTF-8, and at
// most [MaxFlagBytes] bytes, so that both its sort key and the one of the index fit. The exporter leaves any other
// flag out, so none is ever stored.
func HoldableFlag(flag string) bool {
	return flag != "" && len(flag) <= MaxFlagBytes && utf8.ValidString(flag)
}

// LegacyHoldableFlag is [HoldableFlag] for what earlier versions stored: flags of up to [MaxLegacyFlagBytes] bytes. The
// reader accepts it for the shared counters and the last uses.
func LegacyHoldableFlag(flag string) bool {
	return flag != "" && len(flag) <= MaxLegacyFlagBytes && utf8.ValidString(flag)
}

// HoldableSet reports whether a flag set name can be stored: valid UTF-8, at most 1,024 bytes (the bound of the other
// usage stores), and a partition key made of it (escaped, after the longest prefix) of at most 2,048 bytes. An empty
// name is held: the key has its prefix.
func HoldableSet(flagSet string) bool {
	return len(flagSet) <= maxSortKey && utf8.ValidString(flagSet) &&
		len(escape(flagSet))+longestPrefix <= maxPartitionKey
}
