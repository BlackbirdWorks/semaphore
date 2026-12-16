// Package layout is the one definition of the keys that the valkey usage exporter writes and the valkey adapter
// reads. It is a compatibility contract of /v1.
//
// For a flag set `tenant` and the default prefix `semaphore:usage` the keys are, all in UTC:
//
//	semaphore:usage:v1:{tenant}:h:2026-12-09T14   hash flagKey -> count of that hour
//	semaphore:usage:v1:{tenant}:d:2026-12-09      hash flagKey -> count of that day
//	semaphore:usage:v1:{tenant}:last              sorted set flagKey -> last use (Unix seconds)
//	semaphore:usage:v1:{tenant}:m:<instance>      string: last transaction id of one exporter (TTL)
//	semaphore:usage:v1:retention                  string: JSON note of the retentions of the exporter (no hash tag)
//
// The flag set name is escaped inside the braces; the braces are a hash tag, so every key of one flag set lives in
// one cluster slot.
//
// Within v1 these never change: the prefix, the `v1` segment, the escaping of the flag set name (`%` as `%25`, `{` as
// `%7B`, `}` as `%7D`, an empty name as `%`), the segment names `h`, `d` and `last`, the hour and day instant formats
// (UTC, `2006-01-02T15` and `2006-01-02`), and the meaning of the values. A change of any of them is a new version
// segment, read and written under new keys. The segment `m` belongs to the Valkey exporter alone (it writes and reads
// it, the Redis exporter and every reader leave it alone) and is not part of that contract: a reader never depends on
// it. The same holds for the retentions note (`retention`, one key without a hash tag): a reader that finds none, or
// one it cannot read, assumes nothing.
package layout

import (
	"errors"
	"strings"
	"time"
)

// DefaultPrefix starts every key unless another prefix is set.
const DefaultPrefix = "semaphore:usage"

// Version is the layout version segment that follows the prefix in every key.
const Version = "v1"

// ErrInvalidKeyPrefix is returned for a key prefix that holds a brace: the braces of the hash tag would be ambiguous.
var ErrInvalidKeyPrefix = errors.New("usage: key prefix must not hold a brace")

const (
	hour = time.Hour
	day  = 24 * time.Hour

	hourLayout = "2006-01-02T15"
	dayLayout  = "2006-01-02"
)

// Layout builds the keys of the store.
type Layout struct {
	prefix string
}

// New returns the layout for a key prefix; empty takes [DefaultPrefix]. A prefix with a brace is [ErrInvalidKeyPrefix].
func New(prefix string) (Layout, error) {
	if prefix == "" {
		prefix = DefaultPrefix
	}

	if strings.ContainsAny(prefix, "{}") {
		return Layout{}, ErrInvalidKeyPrefix
	}

	return Layout{prefix: prefix}, nil
}

// Prefix is the key prefix of the layout.
func (l Layout) Prefix() string { return l.prefix }

// BucketKey is one counter hash: its key and the instants it covers.
type BucketKey struct {
	// Start is the first instant of the bucket (UTC); End the first instant after it.
	Start, End time.Time
	// Key is the hash key; its fields are flag keys.
	Key string
}

// HourBucket is the hourly bucket of the flag set that holds the instant (UTC).
func (l Layout) HourBucket(flagSet string, at time.Time) BucketKey {
	start := at.UTC().Truncate(hour)

	return BucketKey{Key: l.tag(flagSet) + "h:" + start.Format(hourLayout), Start: start, End: start.Add(hour)}
}

// DayBucket is the daily bucket of the flag set that holds the instant (UTC).
func (l Layout) DayBucket(flagSet string, at time.Time) BucketKey {
	start := at.UTC().Truncate(day)

	return BucketKey{Key: l.tag(flagSet) + "d:" + start.Format(dayLayout), Start: start, End: start.Add(day)}
}

// LastKey is the sorted set of last uses of the flag set.
func (l Layout) LastKey(flagSet string) string { return l.tag(flagSet) + "last" }

// MarkerKey is the key of the delivery marker of one exporter instance for a flag set: a short-lived string that each
// transaction of that instance writes (its own id) in the same slot as the other keys of the flag set, so that a writer
// whose answer was lost can ask whether its last transaction was applied. The instance name is chosen by the writer. A
// flag set that is written in several transactions has one key for each: the writer adds the number of the transaction
// to its instance name, and a key holds only the id of the last transaction written to it. Only the Valkey exporter
// writes and reads it; the readers of the usage never do, and no reader may scan the keys of a flag set.
func (l Layout) MarkerKey(flagSet, instance string) string { return l.tag(flagSet) + "m:" + instance }

// RetentionKey is the key of the retentions note: one string, not tied to a flag set (no hash tag), so the exporter
// writes it and a reader reads it with one single-key command on any server, cluster or Global Datastore.
func (l Layout) RetentionKey() string { return l.prefix + ":" + Version + ":retention" }

func (l Layout) tag(flagSet string) string {
	return l.prefix + ":" + Version + ":{" + escape(flagSet) + "}:"
}

// escape makes the flag set name safe inside a hash tag: no brace, never empty, one name for one string.
func escape(name string) string {
	if name == "" {
		return "%"
	}

	name = strings.ReplaceAll(name, "%", "%25")
	name = strings.ReplaceAll(name, "{", "%7B")

	return strings.ReplaceAll(name, "}", "%7D")
}
