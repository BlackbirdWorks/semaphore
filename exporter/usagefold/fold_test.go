package usagefold_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func record(set, key string, count int64, used time.Time) *exporter.UsageEvent {
	return &exporter.UsageEvent{
		Kind: exporter.UsageKind, FlagSet: set, Key: key, Count: count, LastUsed: used.UTC().Format(time.RFC3339Nano),
		WindowStart:  "",
		WindowEnd:    "",
		CreationDate: 0,
	}
}

func bucket(start time.Time, span time.Duration, counts map[string]int64) usagefold.Bucket {
	return usagefold.Bucket{Start: start, ExpireAt: start.Add(span), Counts: counts}
}

func TestFold(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	later := base.Add(10 * time.Minute)
	nextHour := base.Add(time.Hour)
	both := usagefold.Options{HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour}

	hourStart := base.Truncate(time.Hour)
	dayStart := base.Truncate(24 * time.Hour)
	hourOnly := usagefold.Options{HourlyRetention: time.Hour}
	dayOnly := usagefold.Options{DailyRetention: time.Hour}
	frac := time.Date(2026, 3, 4, 5, 6, 7, 999999999, time.UTC)
	lastHour := time.Date(2026, 3, 4, 23, 59, 59, 999999999, time.UTC)
	midnight := time.Date(2026, 3, 5, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		want   map[string]*usagefold.Set
		name   string
		events []exporter.ExportableEvent
		opts   usagefold.Options
	}{
		{name: "no events", opts: both, want: map[string]*usagefold.Set{}},
		{
			name: "counts add up inside a bucket and the newest use wins",
			events: []exporter.ExportableEvent{
				record("s", "f", 2, later),
				record("s", "f", 3, base),
				record("s", "g", 1, base),
			},
			opts: both,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{bucket(hourStart, 2*time.Hour, map[string]int64{"f": 5, "g": 1})},
				Days:  []usagefold.Bucket{bucket(dayStart, 26*time.Hour, map[string]int64{"f": 5, "g": 1})},
				Last:  map[string]int64{"f": later.Unix(), "g": base.Unix()},
			}},
		},
		{
			name: "buckets come oldest first and sets stay apart",
			events: []exporter.ExportableEvent{
				record("a", "f", 1, nextHour), record("a", "f", 1, base), record("b", "f", 1, base),
			},
			opts: hourOnly,
			want: map[string]*usagefold.Set{
				"a": {
					Hours: []usagefold.Bucket{
						bucket(hourStart, 2*time.Hour, map[string]int64{"f": 1}),
						bucket(hourStart.Add(time.Hour), 2*time.Hour, map[string]int64{"f": 1}),
					},
					Days: []usagefold.Bucket{},
					Last: map[string]int64{"f": nextHour.Unix()},
				},
				"b": {
					Hours: []usagefold.Bucket{bucket(hourStart, 2*time.Hour, map[string]int64{"f": 1})},
					Days:  []usagefold.Bucket{},
					Last:  map[string]int64{"f": base.Unix()},
				},
			},
		},
		{
			name:   "an older record after a newer one keeps the newer use",
			events: []exporter.ExportableEvent{record("s", "f", 1, later), record("s", "f", 1, base)},
			opts:   hourOnly,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{bucket(hourStart, 2*time.Hour, map[string]int64{"f": 2})},
				Days:  []usagefold.Bucket{},
				Last:  map[string]int64{"f": later.Unix()},
			}},
		},
		{
			name:   "a record of no count makes nothing",
			events: []exporter.ExportableEvent{record("s", "f", 0, base), record("s", "f", -4, base)},
			opts:   both,
			want:   map[string]*usagefold.Set{},
		},
		{
			name: "a skipped record leaves no set while another set keeps its own",
			events: []exporter.ExportableEvent{
				record("skipped", "f", -1, base), record("kept", "f", 1, base),
			},
			opts: dayOnly,
			want: map[string]*usagefold.Set{"kept": {
				Hours: []usagefold.Bucket{},
				Days:  []usagefold.Bucket{bucket(dayStart, 25*time.Hour, map[string]int64{"f": 1})},
				Last:  map[string]int64{"f": base.Unix()},
			}},
		},
		{
			name: "a zone is read as UTC",
			events: []exporter.ExportableEvent{
				&exporter.UsageEvent{FlagSet: "s", Key: "f", Count: 1, LastUsed: "2026-03-04T07:06:07+02:00",
					Kind:         "",
					WindowStart:  "",
					WindowEnd:    "",
					CreationDate: 0,
				},
			},
			opts: dayOnly,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{},
				Days:  []usagefold.Bucket{bucket(dayStart, 25*time.Hour, map[string]int64{"f": 1})},
				Last:  map[string]int64{"f": base.Unix()},
			}},
		},
		{
			name: "a zone that changes the date lands in the UTC day",
			events: []exporter.ExportableEvent{
				&exporter.UsageEvent{FlagSet: "s", Key: "f", Count: 1, LastUsed: "2026-03-04T23:30:00-05:00",
					Kind:         "",
					WindowStart:  "",
					WindowEnd:    "",
					CreationDate: 0,
				},
			},
			opts: dayOnly,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{},
				Days: []usagefold.Bucket{
					bucket(midnight, 25*time.Hour, map[string]int64{"f": 1}),
				},
				Last: map[string]int64{"f": time.Date(2026, 3, 5, 4, 30, 0, 0, time.UTC).Unix()},
			}},
		},
		{
			name:   "an instant exactly on the hour and the day starts that bucket",
			events: []exporter.ExportableEvent{record("s", "f", 1, midnight)},
			opts:   both,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{bucket(midnight, 2*time.Hour, map[string]int64{"f": 1})},
				Days:  []usagefold.Bucket{bucket(midnight, 26*time.Hour, map[string]int64{"f": 1})},
				Last:  map[string]int64{"f": midnight.Unix()},
			}},
		},
		{
			name:   "one nanosecond before the boundary stays in the earlier bucket",
			events: []exporter.ExportableEvent{record("s", "f", 1, midnight.Add(-time.Nanosecond))},
			opts:   both,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{bucket(lastHour.Truncate(time.Hour), 2*time.Hour, map[string]int64{"f": 1})},
				Days:  []usagefold.Bucket{bucket(dayStart, 26*time.Hour, map[string]int64{"f": 1})},
				Last:  map[string]int64{"f": lastHour.Unix()},
			}},
		},
		{
			name:   "the last use drops the fraction of a second",
			events: []exporter.ExportableEvent{record("s", "f", 1, frac)},
			opts:   hourOnly,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{bucket(hourStart, 2*time.Hour, map[string]int64{"f": 1})},
				Days:  []usagefold.Bucket{},
				Last:  map[string]int64{"f": base.Unix()},
			}},
		},
		{
			name:   "both buckets off writes the last use only",
			events: []exporter.ExportableEvent{record("s", "f", 1, base)},
			opts:   usagefold.Options{},
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{},
				Days:  []usagefold.Bucket{},
				Last:  map[string]int64{"f": base.Unix()},
			}},
		},
		{
			name:   "an empty flag key and an empty flag set name are taken as they are",
			events: []exporter.ExportableEvent{record("", "", 2, base)},
			opts:   hourOnly,
			want: map[string]*usagefold.Set{"": {
				Hours: []usagefold.Bucket{bucket(hourStart, 2*time.Hour, map[string]int64{"": 2})},
				Days:  []usagefold.Bucket{},
				Last:  map[string]int64{"": base.Unix()},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := usagefold.Fold(tt.events, tt.opts)

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Sets)
		})
	}
}

func TestFold_LastExpireAt(t *testing.T) {
	t.Parallel()

	used := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	zone := time.FixedZone("plus2", 2*60*60)

	tests := []struct {
		want      time.Time
		now       func() time.Time
		name      string
		retention time.Duration
	}{
		{name: "retention zero never expires", retention: 0, now: func() time.Time { return used }, want: time.Time{}},
		{name: "retention is added to the clock", retention: 90 * 24 * time.Hour, now: func() time.Time { return used },
			want: used.Add(90 * 24 * time.Hour)},
		{name: "the instant is UTC", retention: time.Hour, now: func() time.Time { return used.In(zone) },
			want: used.Add(time.Hour)},
		{name: "no clock takes the repo clock", retention: time.Hour, want: clocktest.Instant().Add(time.Hour)},
		{name: "a negative retention never expires", retention: -time.Hour, now: func() time.Time { return used },
			want: time.Time{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := usagefold.Fold(
				[]exporter.ExportableEvent{record("s", "f", 1, used)},
				usagefold.Options{HourlyRetention: time.Hour, LastUsedRetention: tt.retention, Now: tt.now},
			)

			require.NoError(t, err)

			gotAt := got.Sets["s"].LastExpireAt

			assert.True(t, tt.want.Equal(gotAt), "got %v want %v", gotAt, tt.want)
			assert.Equal(t, time.UTC, gotAt.Location())
		})
	}
}

func TestBatch_SetNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		sets map[string]*usagefold.Set
		want []string
	}{
		{name: "none", sets: nil, want: nil},
		{
			name: "bytewise",
			sets: map[string]*usagefold.Set{"b": {}, "B": {}, "a": {}, "": {}},
			want: []string{"", "B", "a", "b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, usagefold.Batch{Sets: tt.sets}.SetNames())
		})
	}
}

func TestSetAndBucket_FlagKeys(t *testing.T) {
	t.Parallel()

	counts := map[string]int64{"z": 1, "Z": 2, "a": 3, "": 4}
	want := []string{"", "Z", "a", "z"}

	set, empty := &usagefold.Set{Last: counts}, &usagefold.Set{}

	assert.Equal(t, want, set.FlagKeys())
	assert.Equal(t, want, usagefold.Bucket{Counts: counts}.FlagKeys())

	batch := usagefold.Batch{Sets: map[string]*usagefold.Set{"s": set}}

	assert.Equal(t, want, batch.Sets["s"].FlagKeys(), "a map element")
	assert.Nil(t, empty.FlagKeys(), "no keys: no slice")
	assert.Nil(t, usagefold.Bucket{}.FlagKeys())
}

// A nil entry of a batch built by hand is a set with nothing in it, not a panic.
func TestSet_NilHasNoKeysAndNoBuckets(t *testing.T) {
	t.Parallel()

	keys, err := layout.New("p")
	require.NoError(t, err)

	batch := usagefold.Batch{Sets: map[string]*usagefold.Set{"nil": nil, "empty": {}}}

	for _, name := range batch.SetNames() {
		assert.Empty(t, batch.Sets[name].FlagKeys(), name)
		assert.Empty(t, batch.Sets[name].KeyedBuckets(keys, name), name)
	}

	var none *usagefold.Set

	assert.Nil(t, none.FlagKeys())
	assert.Nil(t, none.KeyedBuckets(keys, "s"))
}

func TestDefaults(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 7*24*time.Hour, usagefold.DefaultHourlyRetention)
	assert.Equal(t, 30*24*time.Hour, usagefold.DefaultDailyRetention)
	assert.Equal(t, 365*24*time.Hour, usagefold.DefaultLastUsedRetention)
}

func TestFold_Rejected(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	bad := &exporter.UsageEvent{FlagSet: "s", Key: "f", Count: 1, LastUsed: "yesterday",
		Kind:         "",
		WindowStart:  "",
		WindowEnd:    "",
		CreationDate: 0,
	}
	badText := `unreadable usage record: lastUsed "yesterday"`

	tests := []struct {
		wantErr  error
		name     string
		wantText string
		events   []exporter.ExportableEvent
	}{
		{
			name:     "not a usage record",
			events:   []exporter.ExportableEvent{new(exporter.FeatureEvent)},
			wantErr:  usagefold.ErrUnsupportedEvent,
			wantText: "only usage records are exported: *exporter.FeatureEvent",
		},
		{
			name:     "a nil event",
			events:   []exporter.ExportableEvent{nil},
			wantErr:  usagefold.ErrUnsupportedEvent,
			wantText: "only usage records are exported: <nil>",
		},
		{
			name:     "a lastUsed that is not an instant",
			events:   []exporter.ExportableEvent{bad},
			wantErr:  usagefold.ErrBadRecord,
			wantText: badText,
		},
		{
			name:     "a bad record after good ones refuses the whole batch",
			events:   []exporter.ExportableEvent{record("s", "f", 1, base), record("t", "g", 1, base), bad},
			wantErr:  usagefold.ErrBadRecord,
			wantText: badText,
		},
		{
			name:     "a record of no count does not hide a bad record after it",
			events:   []exporter.ExportableEvent{record("s", "f", 0, base), bad},
			wantErr:  usagefold.ErrBadRecord,
			wantText: badText,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := usagefold.Fold(tt.events, usagefold.Options{HourlyRetention: time.Hour})

			require.ErrorIs(t, err, tt.wantErr)
			require.EqualError(t, err, tt.wantText)
			assert.Equal(t, usagefold.Batch{}, got)
		})
	}
}

func TestSet_KeyedBuckets(t *testing.T) {
	t.Parallel()

	keys, err := layout.New("p")
	require.NoError(t, err)

	start := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)
	hours := bucket(start, time.Hour, map[string]int64{"f": 1})
	days := bucket(start.Truncate(24*time.Hour), 24*time.Hour, map[string]int64{"f": 2})

	set := &usagefold.Set{Hours: []usagefold.Bucket{hours}, Days: []usagefold.Bucket{days}}
	got := set.KeyedBuckets(keys, "s")

	assert.Equal(t, []usagefold.KeyedBucket{
		{Key: "p:v1:{s}:d:2030-01-02", Bucket: days},
		{Key: "p:v1:{s}:h:2030-01-02T03", Bucket: hours},
	}, got)
	assert.Empty(t, (&usagefold.Set{}).KeyedBuckets(keys, "s"))
}

func TestCutoff(t *testing.T) {
	t.Parallel()

	at := time.Date(2030, 1, 2, 3, 0, 0, 0, time.UTC)

	assert.Equal(t, at.Add(-time.Hour).Unix(), usagefold.Cutoff(at, time.Hour))
}
