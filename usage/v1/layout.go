package usage

import (
	"errors"
	"strings"
	"time"
)

// DefaultKeyPrefix starts every key unless another prefix is set.
const DefaultKeyPrefix = "semaphore:usage"

// ErrBadPrefix is returned for a key prefix that holds a brace: the braces of the hash tag would be ambiguous.
var ErrBadPrefix = errors.New("usage: key prefix must not hold a brace")

const (
	// Hour and Day are the lengths of the buckets.
	hour = time.Hour
	day  = 24 * time.Hour

	hourLayout = "2006-01-02T15"
	dayLayout  = "2006-01-02"
)

// Layout builds the keys of the store. The exporter and the reader both use it.
type Layout struct {
	prefix string
}

// NewLayout returns the layout for a key prefix; empty takes [DefaultKeyPrefix]. A prefix with a brace is
// [ErrBadPrefix].
func NewLayout(prefix string) (Layout, error) {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}

	if strings.ContainsAny(prefix, "{}") {
		return Layout{}, ErrBadPrefix
	}

	return Layout{prefix: prefix}, nil
}

// Prefix is the key prefix of the layout.
func (l Layout) Prefix() string { return l.prefix }

// Bucket is one counter hash: its key and the instants it covers.
type Bucket struct {
	// Start is the first instant of the bucket (UTC); End the first instant after it.
	Start, End time.Time
	// Key is the hash key; its fields are flag keys.
	Key string
}

// HourBucket is the hourly bucket of the flag set that holds the instant (UTC).
func (l Layout) HourBucket(flagSet string, at time.Time) Bucket {
	start := at.UTC().Truncate(hour)

	return Bucket{Key: l.tag(flagSet) + "h:" + start.Format(hourLayout), Start: start, End: start.Add(hour)}
}

// DayBucket is the daily bucket of the flag set that holds the instant (UTC).
func (l Layout) DayBucket(flagSet string, at time.Time) Bucket {
	start := at.UTC().Truncate(day)

	return Bucket{Key: l.tag(flagSet) + "d:" + start.Format(dayLayout), Start: start, End: start.Add(day)}
}

// LastKey is the sorted set of last uses of the flag set.
func (l Layout) LastKey(flagSet string) string { return l.tag(flagSet) + "last" }

func (l Layout) tag(flagSet string) string { return l.prefix + ":{" + escape(flagSet) + "}:" }

// escape makes the flag set name safe inside a hash tag: no brace, never empty, one name for one string.
func escape(name string) string {
	if name == "" {
		return "%"
	}

	name = strings.ReplaceAll(name, "%", "%25")
	name = strings.ReplaceAll(name, "{", "%7B")

	return strings.ReplaceAll(name, "}", "%7D")
}
