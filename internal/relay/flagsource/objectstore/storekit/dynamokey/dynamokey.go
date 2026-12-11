// Package dynamokey is the key schema of the single DynamoDB table that holds the flag files: the names of its
// attributes and of its index, and the partition and sort keys of an item. It is pure: it names no SDK type and reads
// no clock.
//
// An item of a flag has the partition key "v1#<file>" and the sort key "flag#<flag key>". The file is the key of the
// flag source without its ".json" (checkout.json is the file checkout; the caller strips it). Each part is the tail
// after a fixed prefix and each part has an attribute of its own, so no part needs escaping: any file and any flag
// key, "#" and "%" included, makes a key that only that pair makes and that a parse reads back. (The usage table
// escapes, because there the parts share one attribute and a separator inside a part would blur them.) A writer by
// hand (the AWS CLI) writes the names as they are.
//
// The relay ships no writer: the user's own tooling writes the items, and sets these attributes.
//
//   - [AttrPK], [AttrSK]: the keys above. [AttrFlag] is the flag key and [AttrDef] its definition, a map. One item is
//     at most 400 KB (DynamoDB), which bounds one flag definition.
//   - [AttrUpd]: the update time in Unix MILLISECONDS, UTC, as a DynamoDB number. It is the sort key of [IndexChanged].
//     A writer that gives seconds is not refused: the value reads as a time in January 1970, so the item looks very
//     old to the relay. An item without it is not in the index.
//   - [AttrRev]: optional, a whole number from 0 to 9223372036854775807 (inclusive; a larger value is refused when
//     read). Absent counts as 0. Versions are compared by [AttrUpd], then by [AttrRev]: the greater version
//     replaces the held item. Two versions with the same [AttrUpd] and [AttrRev] are a tie: a tombstone wins over a
//     live item, and of two live items with other content the later read replaces the earlier one. Advance [AttrUpd]
//     or [AttrRev] on every write so that no tie arises (the rule is that of the delta set of the store adapters).
//   - [AttrDel]: true on a tombstone, the item of a deleted flag. A tombstone keeps its key and its [AttrUpd] so that a
//     delta read through the index sees the delete.
//   - [AttrTTL] and [AttrExp]: the time to live of the item in Unix SECONDS (not milliseconds), the same number in
//     both. A table has one TTL attribute: [AttrTTL] is the one of a table that holds flags only, [AttrExp] the one
//     of a table that is shared with the usage counters (which expire on it). A writer sets both on a tombstone, so
//     that either choice removes it. The relay reads neither. A writer sets them on a tombstone only. A tombstone
//     without them lives for ever, which is harmless. The retention must exceed the longest time a relay can go
//     without a full read: the relay reads in full every reconcile period (default 10 minutes), so 7 days is far
//     above it.
package dynamokey

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The attributes of an item.
const (
	// AttrPK is the partition key: "v1#<file>".
	AttrPK = "pk"
	// AttrSK is the sort key: "flag#<flag key>".
	AttrSK = "sk"
	// AttrFlag is the flag key, a copy of the tail of the sort key.
	AttrFlag = "flag"
	// AttrDef is the definition of the flag, a map.
	AttrDef = "def"
	// AttrUpd is the update time in Unix milliseconds, a number set by the writer: the sort key of [IndexChanged].
	AttrUpd = "upd"
	// AttrRev is the optional revision, a non-negative whole number: the tie-break of two versions with one [AttrUpd].
	AttrRev = "rev"
	// AttrDel is true on a tombstone: the flag is deleted.
	AttrDel = "del"
	// AttrTTL is the time to live of a tombstone in Unix seconds: the TTL attribute of the table.
	AttrTTL = "ttl"
	// AttrExp is the same time as [AttrTTL] under the name that the usage counters use for the TTL attribute of the
	// table, so that one shared table can set its TTL on it.
	AttrExp = "exp"
)

const (
	// IndexChanged is the global secondary index on [AttrPK] and [AttrUpd], KEYS_ONLY. It is sparse: an item whose
	// writer forgot the time is not in it.
	IndexChanged = "changed"
	// DefaultTable is the name of the table when the connection names none (the bootstrap default comes from here).
	DefaultTable = "semaphore_flags"
)

// The limits of DynamoDB on keys, in bytes: a partition key may have 2,048, a sort key 1,024.
const (
	maxPartitionKey = 2048
	maxSortKey      = 1024

	version    = "v1"
	pkPrefix   = version + "#"
	skPrefix   = "flag#"
	timeBase   = 10
	timeBitLen = 64
)

// MaxFileBytes is the longest file name that fits the partition key.
const MaxFileBytes = maxPartitionKey - len(pkPrefix)

// MaxFlagBytes is the longest flag key that fits the sort key.
const MaxFlagBytes = maxSortKey - len(skPrefix)

// The errors of a name or a key. They are wrapped with the part they are about.
var (
	// ErrEmpty is the error for an empty file name or flag key: DynamoDB keeps no empty key.
	ErrEmpty = errors.New("dynamokey: empty")
	// ErrNotUTF8 is the error for a name that is not valid UTF-8: DynamoDB strings are UTF-8.
	ErrNotUTF8 = errors.New("dynamokey: not valid UTF-8")
	// ErrTooLong is the error for a name that makes a key longer than DynamoDB allows.
	ErrTooLong = errors.New("dynamokey: too long")
	// ErrNotKey is the error for a key that does not have the form of the table: another prefix.
	ErrNotKey = errors.New("dynamokey: not a key of a flag")
	// ErrTime is the error for an update time that is not a whole number of milliseconds since the epoch.
	ErrTime = errors.New("dynamokey: bad update time")
	// ErrRev is the error for a revision that is not a non-negative whole number.
	ErrRev = errors.New("dynamokey: bad revision")
)

// check validates one name against the limit of its key.
func check(part, name string, limit int) error {
	switch {
	case name == "":
		return fmt.Errorf("%s: %w", part, ErrEmpty)
	case !utf8.ValidString(name):
		return fmt.Errorf("%s: %w", part, ErrNotUTF8)
	case len(name) > limit:
		return fmt.Errorf("%s of %d bytes, at most %d: %w", part, len(name), limit, ErrTooLong)
	}

	return nil
}

// FilePK is the partition key of a file: the partition that a Query of the file names.
func FilePK(file string) (string, error) {
	err := check("file", file, MaxFileBytes)
	if err != nil {
		return "", err
	}

	return pkPrefix + file, nil
}

// parseFile is the file of a partition key.
func parseFile(pk string) (string, error) {
	file, found := strings.CutPrefix(pk, pkPrefix)
	if !found {
		return "", fmt.Errorf("partition key %q: %w", pk, ErrNotKey)
	}

	err := check("file", file, MaxFileBytes)
	if err != nil {
		return "", err
	}

	return file, nil
}

// Key is the key of the item of one flag in one file.
type Key struct {
	file string
	flag string
}

// NewKey is the key of a flag of a file, or the error for a name that makes no key.
func NewKey(file, flag string) (Key, error) {
	err := check("file", file, MaxFileBytes)
	if err != nil {
		return Key{}, err
	}

	err = check("flag", flag, MaxFlagBytes)
	if err != nil {
		return Key{}, err
	}

	return Key{file: file, flag: flag}, nil
}

// ParseKey is the key of an item from its partition key pk and its sort key.
func ParseKey(pk, sortKey string) (Key, error) {
	file, err := parseFile(pk)
	if err != nil {
		return Key{}, err
	}

	flag, found := strings.CutPrefix(sortKey, skPrefix)
	if !found {
		return Key{}, fmt.Errorf("sort key %q: %w", sortKey, ErrNotKey)
	}

	return NewKey(file, flag)
}

// File is the file of the key.
func (k Key) File() string { return k.file }

// Flag is the flag key.
func (k Key) Flag() string { return k.flag }

// PK is the partition key of the item.
func (k Key) PK() string { return pkPrefix + k.file }

// SK is the sort key of the item.
func (k Key) SK() string { return skPrefix + k.flag }

// FormatUpdate is the value of [AttrUpd] for a time: Unix milliseconds, a plain decimal number. DynamoDB orders a
// number by value, so the index orders the items by time. A time before the epoch, or after the largest instant in
// whole int64 milliseconds, has no value here.
func FormatUpdate(moment time.Time) (string, error) {
	// UnixMilli wraps for a time beyond the int64 milliseconds, so the bounds are checked on the instant first.
	if moment.Before(time.UnixMilli(0)) || moment.After(time.UnixMilli(math.MaxInt64)) {
		return "", fmt.Errorf("%s: %w", moment.UTC().Format(time.RFC3339Nano), ErrTime)
	}

	updateMs := moment.UnixMilli()

	return strconv.FormatInt(updateMs, timeBase), nil
}

// whole reads the number text of the table: a non-negative whole number in plain decimal form, with or without a zero
// fraction. DynamoDB stores a number normalised, so it returns "1700000000000" for what was written as 1.7E12 or
// 1700000000000.0 (the emulator of the tests does so too); a leading zero, a sign and an exponent never come back.
func whole(value string) (int64, bool) {
	digits, fraction, hasFraction := strings.Cut(value, ".")
	if hasFraction && (fraction == "" || strings.Trim(fraction, "0") != "") {
		return 0, false
	}

	n, err := strconv.ParseInt(digits, timeBase, timeBitLen)
	if err != nil || n < 0 || digits != strconv.FormatInt(n, timeBase) {
		return 0, false
	}

	return n, true
}

// ParseUpdate is the time (UTC, whole milliseconds) of a value of [AttrUpd]: a non-negative whole number, in plain
// form, with or without a zero fraction ("1700000000000.0"). A fraction other than zero, a sign, an exponent and a
// leading zero are errors: the store returns none of them for a whole number.
func ParseUpdate(value string) (time.Time, error) {
	millis, ok := whole(value)
	if !ok {
		return time.Time{}, fmt.Errorf("%q: %w", value, ErrTime)
	}

	return time.UnixMilli(millis).UTC(), nil
}

// ParseRev is the revision of a value of [AttrRev], with the strictness of [ParseUpdate]. The caller reads an absent
// attribute as 0.
func ParseRev(value string) (int64, error) {
	rev, ok := whole(value)
	if !ok {
		return 0, fmt.Errorf("%q: %w", value, ErrRev)
	}

	return rev, nil
}
