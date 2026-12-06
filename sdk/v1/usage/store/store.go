// Package store is the port that a usage store adapter implements and the data types that cross it. It holds no
// query logic: an adapter fetches, the usage client decides. Package usage re-exports every name with a type alias, so
// a caller imports only package usage.
package store

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Granularity is the size of the buckets of a [Store.Counts] call, of a series and of a total. It is the one bucket
// size type of the package family.
type Granularity int

// The granularities.
const (
	// Hour buckets cover one UTC hour.
	Hour Granularity = iota + 1
	// Day buckets cover one UTC day.
	Day
)

// ErrInvalidGranularity is returned for a granularity that is neither [Hour] nor [Day].
var ErrInvalidGranularity = errors.New("usage: unknown granularity")

// String is the name used in APIs: "hour" or "day".
func (g Granularity) String() string {
	switch g {
	case Hour:
		return "hour"
	case Day:
		return "day"
	}

	return fmt.Sprintf("granularity(%d)", int(g))
}

// ParseGranularity reads "hour" or "day".
func ParseGranularity(text string) (Granularity, error) {
	switch text {
	case "hour":
		return Hour, nil
	case "day":
		return Day, nil
	}

	return 0, fmt.Errorf("%w: %q", ErrInvalidGranularity, text)
}

// dayStep is the length of a daily bucket.
const dayStep = 24 * time.Hour

// Step is the length of one bucket.
func (r Granularity) Step() time.Duration {
	if r == Day {
		return dayStep
	}

	return time.Hour
}

// Align rounds [from, to) outward to whole buckets of the granularity (UTC): from down, to up.
func (r Granularity) Align(from, to time.Time) (time.Time, time.Time) {
	step := r.Step()
	from, to = from.UTC().Truncate(step), to.UTC()

	end := to.Truncate(step)
	if end.Before(to) {
		end = end.Add(step)
	}

	return from, end
}

// Bucket is the count of one bucket.
type Bucket struct {
	// Start is the first instant of the bucket (UTC).
	Start time.Time
	// Count is the count of the bucket; zero when the bucket has no use or is gone.
	Count int64
}

// KeySeries is the buckets of one flag key.
type KeySeries struct {
	Key string
	// Buckets holds one entry per bucket of the asked range, in time order, zero-filled.
	Buckets []Bucket
}

// KeyLastUsed is the last use of one flag key.
type KeyLastUsed struct {
	// At is the last use (UTC); zero when Seen is false.
	At  time.Time
	Key string
	// Seen is false for a key the store has no last use for.
	Seen bool
}

// Paging of [Store.Scan].
const (
	// DefaultPageLimit is the page size when [Page.Limit] is zero.
	DefaultPageLimit = 100
	// MaxPageLimit is the largest page: a larger [Page.Limit] is clamped to it (never refused), so a page can never
	// ask a store for an unbounded list.
	MaxPageLimit = 1000
)

// ErrInvalidPage is returned for a negative limit or a cursor that no store handed out.
var ErrInvalidPage = errors.New("usage: invalid page: negative limit or malformed cursor")

// Page selects a window of a list. Cursor is empty for the first page, else the Next of the previous page. Limit zero
// means [DefaultPageLimit]; above [MaxPageLimit] it is clamped.
type Page struct {
	Cursor string
	Limit  int
}

// Size is the number of entries of the page: [DefaultPageLimit] for zero, at most [MaxPageLimit]; a negative limit is
// [ErrInvalidPage].
func (p Page) Size() (int, error) {
	switch {
	case p.Limit < 0:
		return 0, ErrInvalidPage
	case p.Limit == 0:
		return DefaultPageLimit, nil
	}

	return min(p.Limit, MaxPageLimit), nil
}

// cursorSep splits the score from the member in a cursor.
const cursorSep = ":"

// Position is the place of an entry in the order of [Store.Scan]: its last use (whole Unix seconds) and its key.
type Position struct {
	Key string
	At  int64
}

// Before reports that the position sorts before the other: older, or the same second and a smaller key (bytewise).
func (p Position) Before(other Position) bool {
	if p.At != other.At {
		return p.At < other.At
	}

	return p.Key < other.Key
}

// Cursor encodes the position of the last entry of a page as the opaque cursor of the next page.
func (p Position) Cursor() string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(p.At, 10) + cursorSep + p.Key))
}

// ParseCursor reads a cursor made by [Position.Cursor]; empty is the first page (found false). A cursor that is not
// one is [ErrInvalidPage].
func ParseCursor(cursor string) (Position, bool, error) {
	if cursor == "" {
		return Position{}, false, nil
	}

	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return Position{}, false, fmt.Errorf("%w: %w", ErrInvalidPage, err)
	}

	secs, key, ok := strings.Cut(string(raw), cursorSep)
	if !ok {
		return Position{}, false, ErrInvalidPage
	}

	at, err := strconv.ParseInt(secs, 10, 64)
	if err != nil {
		return Position{}, false, fmt.Errorf("%w: %w", ErrInvalidPage, err)
	}

	return Position{At: at, Key: key}, true, nil
}

// KeyPage is a page of flags last used before an instant, oldest use first (then by key).
type KeyPage struct {
	// Next is the cursor of the following page; empty when the list ends with this page.
	Next string
	Keys []KeyLastUsed
}

// Store is the port of a usage store. Every method is read-only, safe for concurrent use and gets the flag set name
// as the caller wrote it (an adapter escapes it as its layout needs). The caller never passes duplicate keys.
type Store interface {
	// Counts returns the buckets of the granularity that cover [from, to). Bounds in any zone are read as UTC and
	// rounded outward to whole buckets ([Granularity.Align]), so the first bucket starts at or before from. With keys,
	// the result holds one entry per key, in the order of keys, zero-filled. With no keys (nil or empty), it holds
	// every key that has a count in any bucket of the range, sorted by key.
	Counts(ctx context.Context, flagSet string, res Granularity, from, to time.Time, keys []string) ([]KeySeries, error)
	// LastUsed returns the last use of the keys, one entry per key in the order of keys (Seen false when unknown).
	// With no keys it returns every key with a last use, sorted by key.
	LastUsed(ctx context.Context, flagSet string, keys []string) ([]KeyLastUsed, error)
	// Scan returns flags last used before the instant, oldest first, then by key (bytewise), as one page, after the
	// entry that the cursor names; so a write between two pages never makes a page skip or repeat an entry that stays.
	// A malformed cursor or a negative limit is [ErrInvalidPage]. Last uses have whole-second precision in every
	// store (a sub-second part is cut off), and before is cut to the second too: a flag last used at second S is
	// listed when S is before the cut instant.
	Scan(ctx context.Context, flagSet string, before time.Time, page Page) (KeyPage, error)
}
