// Package dynamokey is the key schema of the single DynamoDB table that holds the flag files: the names of its
// attributes and of its index, the partition and sort keys of an item, the update time of the index, and the time to
// live of a tombstone. It is pure: it names no SDK type and reads no clock.
//
// An item of a flag has the partition key "v1#<file>" and the sort key "flag#<flag key>". The file is the key of the
// flag source without its ".json" (checkout.json is the file checkout). Each part is the tail after a fixed prefix, so
// no part needs escaping: any file and any flag key, "#" and "%" included, makes a key that only that pair makes and
// that a parse reads back. A writer by hand (the AWS CLI) writes the names as they are.
package dynamokey

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The attributes of an item.
const (
	// AttrPK is the partition key: "v1#<file>".
	AttrPK = "pk"
	// AttrSK is the sort key: "flag#<flag key>", or [CounterSK] for the counter item of the file.
	AttrSK = "sk"
	// AttrFlag is the flag key, a copy of the tail of the sort key.
	AttrFlag = "flag"
	// AttrDef is the definition of the flag, a map.
	AttrDef = "def"
	// AttrUpd is the update time in Unix milliseconds, a number set by the writer: the sort key of [IndexChanged].
	AttrUpd = "upd"
	// AttrRev is the revision, a number the writer raises with each write of the item (optional).
	AttrRev = "rev"
	// AttrDel is true on a tombstone: the flag is deleted.
	AttrDel = "del"
	// AttrTTL is the time to live of a tombstone in Unix seconds: the TTL attribute of the table.
	AttrTTL = "ttl"
	// AttrCount is the number of flag items of the file, on the counter item.
	AttrCount = "count"
)

const (
	// IndexChanged is the global secondary index on [AttrPK] and [AttrUpd], KEYS_ONLY. It is sparse: an item without
	// [AttrUpd] (the counter item, an item whose writer forgot the time) is not in it.
	IndexChanged = "changed"
	// DefaultTable is the name of the table when the connection names none.
	DefaultTable = "semaphore_flags"
	// CounterSK is the sort key of the counter item of a file.
	CounterSK = "meta#count"
	// TombstoneRetention is how long a tombstone lives: the writer sets [AttrTTL] to its update time plus this.
	TombstoneRetention = 7 * 24 * time.Hour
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
	// ErrNotKey is the error for a key that does not have the form of the table: another prefix, such as the counter.
	ErrNotKey = errors.New("dynamokey: not a key of a flag")
	// ErrTime is the error for an update time that is not a whole number of milliseconds since the epoch.
	ErrTime = errors.New("dynamokey: bad update time")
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

// ParseFile is the file of a partition key.
func ParseFile(pk string) (string, error) {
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
	file, err := ParseFile(pk)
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
// number by value, so the index orders the items by time. A time before the epoch has no value here.
func FormatUpdate(at time.Time) (string, error) {
	millis := at.UnixMilli()
	if millis < 0 {
		return "", fmt.Errorf("%s: %w", at.UTC().Format(time.RFC3339Nano), ErrTime)
	}

	return strconv.FormatInt(millis, timeBase), nil
}

// ParseUpdate is the time (UTC, whole milliseconds) of a value of [AttrUpd]. A fraction, a sign or an exponent is an
// error: the relay writes whole milliseconds, and so should a writer.
func ParseUpdate(value string) (time.Time, error) {
	millis, err := strconv.ParseInt(value, timeBase, timeBitLen)
	if err != nil || millis < 0 || value != strconv.FormatInt(millis, timeBase) {
		return time.Time{}, fmt.Errorf("%q: %w", value, ErrTime)
	}

	return time.UnixMilli(millis).UTC(), nil
}

// TombstoneTTL is the value of [AttrTTL] for a tombstone written at the time: Unix seconds, [TombstoneRetention] later.
func TombstoneTTL(at time.Time) string {
	return strconv.FormatInt(at.Add(TombstoneRetention).Unix(), timeBase)
}
