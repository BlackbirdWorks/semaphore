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

// MaxFlagBytes is the longest flag key that is stored: the sort key of the index is the padded time, a separator and
// the flag key, and must fit the 1,024 bytes of a sort key.
const MaxFlagBytes = maxSortKey - gsKeyPad - 1

const (
	version  = "u1"
	sep      = "#"
	lastTag  = "last"
	hourTag  = "h"
	dayTag   = "d"
	hourForm = "2006-01-02T15"
	dayForm  = "2006-01-02"
)

// longestPrefix is the longest part of a partition key that is not the flag set: the version, the resolution, the
// longest time (a five digit year, to be safe) and the separators.
const longestPrefix = len(version+sep+hourTag+sep) + len("12345-01-02T15") + len(sep)

// escaper turns the characters that the key syntax uses into their percent form; the replacer scans once, so a "%"
// that an escape made is not escaped again.
var (
	escaper   = strings.NewReplacer("%", "%25", "#", "%23")
	unescaper = strings.NewReplacer("%23", "#", "%25", "%")
)

// HourPK is the partition key of the counters of the hour that starts at start (UTC) in a flag set. The flag set is
// escaped ("#" and "%"), so that no flag set can make the key of another.
func HourPK(flagSet string, start time.Time) string {
	return version + sep + hourTag + sep + start.UTC().Format(hourForm) + sep + escaper.Replace(flagSet)
}

// DayPK is the partition key of the counters of the day that starts at start (UTC) in a flag set.
func DayPK(flagSet string, start time.Time) string {
	return version + sep + dayTag + sep + start.UTC().Format(dayForm) + sep + escaper.Replace(flagSet)
}

// LastPK is the partition key of the last uses of a flag set; the sort key is the flag key.
func LastPK(flagSet string) string {
	return version + sep + lastTag + sep + escaper.Replace(flagSet)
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

// SetOf is the flag set that a partition key made by [HourPK], [DayPK] or [LastPK] names; it is false for any other
// key.
func SetOf(pk string) (string, bool) {
	parts := strings.SplitN(pk, sep, 4)
	if len(parts) < 3 || parts[0] != version {
		return "", false
	}

	switch parts[1] {
	case lastTag:
		return unescaper.Replace(strings.SplitN(pk, sep, 3)[2]), true
	case hourTag, dayTag:
		if len(parts) == 4 {
			return unescaper.Replace(parts[3]), true
		}
	}

	return "", false
}

// HoldableFlag reports whether a flag key can be stored: not empty (a key of DynamoDB cannot be), valid UTF-8, and at
// most [MaxFlagBytes] bytes, so that both its sort key and the one of the index fit. The exporter leaves any other
// flag out, so none is ever stored.
func HoldableFlag(flag string) bool {
	return flag != "" && len(flag) <= MaxFlagBytes && utf8.ValidString(flag)
}

// HoldableSet reports whether a flag set name can be stored: valid UTF-8, at most 1,024 bytes (the bound of the other
// usage stores), and a partition key made of it (escaped, after the longest prefix) of at most 2,048 bytes. An empty
// name is held: the key has its prefix.
func HoldableSet(flagSet string) bool {
	return len(flagSet) <= maxSortKey && utf8.ValidString(flagSet) &&
		len(escaper.Replace(flagSet))+longestPrefix <= maxPartitionKey
}
