package usage

import (
	"errors"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/retentions"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// The port of an adapter and its data types, re-exported so that a caller imports only this package.
type (
	// Store is the port that an adapter implements; see [store.Store].
	Store = store.Store
	// Granularity is the bucket size of a call: [Hour] or [Day].
	Granularity = store.Granularity
	// Bucket is the count of one bucket.
	Bucket = store.Bucket
	// KeySeries is the buckets of one flag key.
	KeySeries = store.KeySeries
	// KeyLastUsed is the last use of one flag key.
	KeyLastUsed = store.KeyLastUsed
	// Page selects a window of a list.
	Page = store.Page
	// KeyPage is a page of keys last used before an instant.
	KeyPage = store.KeyPage
	// Retentions is how long the writer keeps what it writes, as it announced it; see [retentions.Note].
	Retentions = retentions.Note
	// RetentionSource is a store whose writer announces its retentions; see [WithRetentionSource].
	RetentionSource = retentions.Source
)

// The granularities.
const (
	// Hour buckets cover one UTC hour.
	Hour = store.Hour
	// Day buckets cover one UTC day.
	Day = store.Day
)

// Paging of [Client.UnusedSince], see [store.Page].
const (
	// DefaultPageLimit is the page size for a zero [Page.Limit].
	DefaultPageLimit = store.DefaultPageLimit
	// MaxPageLimit is the largest page; a larger limit is clamped to it.
	MaxPageLimit = store.MaxPageLimit
)

// Errors of the client; test them with [errors.Is].
var (
	// ErrEmptyFlagSet is returned for a selector whose flag set name is empty.
	ErrEmptyFlagSet = errors.New("usage: empty flag set name")
	// ErrEmptyKey is returned for a [Flag] whose key is empty.
	ErrEmptyKey = errors.New("usage: empty flag key")
	// ErrInvalidPage is returned for a negative limit or a cursor that a call did not hand out.
	ErrInvalidPage = store.ErrInvalidPage
	// ErrInvalidPeriod is returned when from is not before to (or before now for a "from" query).
	ErrInvalidPeriod = store.ErrInvalidPeriod
	// ErrInvalidGranularity is returned for a granularity that is neither [Hour] nor [Day].
	ErrInvalidGranularity = store.ErrInvalidGranularity
	// ErrResolutionUnavailable is returned when the retention told to the client says that the buckets the call needs
	// are off.
	ErrResolutionUnavailable = errors.New("usage: no buckets of the needed resolution")
	// ErrPeriodTooLarge is returned when a series of a whole flag set asks for more than [MaxWholeSetBuckets] buckets.
	ErrPeriodTooLarge = errors.New("usage: period too large for a whole flag set")
	// ErrStore wraps a failure of the store: a connection, a timeout, an error answer. The cause is wrapped too.
	ErrStore = errors.New("usage: store failed")
)

// Selector names flags in a call: a [Flag] is one flag, a [FlagSet] is every flag of a set that has usage data. The
// interface is sealed: only this package implements it.
type Selector interface {
	selector()
}

// Flag is one flag of one flag set.
type Flag struct {
	FlagSet, Key string
}

// FlagSet is every flag of a flag set that has usage data in the store.
type FlagSet struct {
	Name string
}

func (Flag) selector()    {}
func (FlagSet) selector() {}
