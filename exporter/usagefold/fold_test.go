package usagefold_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
)

func record(set, key string, count int64, used time.Time) *exporter.UsageEvent {
	return &exporter.UsageEvent{
		Kind: "usage", FlagSet: set, Key: key, Count: count, LastUsed: used.UTC().Format(time.RFC3339Nano),
	}
}

func TestFold(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	later := at.Add(10 * time.Minute)
	nextHour := at.Add(time.Hour)
	both := usagefold.Options{HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour}

	hourStart := at.Truncate(time.Hour)
	dayStart := at.Truncate(24 * time.Hour)

	tests := []struct {
		name   string
		events []exporter.ExportableEvent
		opts   usagefold.Options
		want   map[string]*usagefold.Set
	}{
		{name: "no events", opts: both, want: map[string]*usagefold.Set{}},
		{
			name:   "counts add up inside a bucket and the newest use wins",
			events: []exporter.ExportableEvent{record("s", "f", 2, later), record("s", "f", 3, at), record("s", "g", 1, at)},
			opts:   both,
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{{
					Start: hourStart, ExpireAt: hourStart.Add(2 * time.Hour), Counts: map[string]int64{"f": 5, "g": 1},
				}},
				Days: []usagefold.Bucket{{
					Start: dayStart, ExpireAt: dayStart.Add(26 * time.Hour), Counts: map[string]int64{"f": 5, "g": 1},
				}},
				Last: map[string]int64{"f": later.Unix(), "g": at.Unix()},
			}},
		},
		{
			name:   "buckets come oldest first and sets stay apart",
			events: []exporter.ExportableEvent{record("a", "f", 1, nextHour), record("a", "f", 1, at), record("b", "f", 1, at)},
			opts:   usagefold.Options{HourlyRetention: time.Hour},
			want: map[string]*usagefold.Set{
				"a": {
					Hours: []usagefold.Bucket{
						{Start: hourStart, ExpireAt: hourStart.Add(2 * time.Hour), Counts: map[string]int64{"f": 1}},
						{
							Start: hourStart.Add(time.Hour), ExpireAt: hourStart.Add(3 * time.Hour),
							Counts: map[string]int64{"f": 1},
						},
					},
					Days: []usagefold.Bucket{},
					Last: map[string]int64{"f": nextHour.Unix()},
				},
				"b": {
					Hours: []usagefold.Bucket{
						{Start: hourStart, ExpireAt: hourStart.Add(2 * time.Hour), Counts: map[string]int64{"f": 1}},
					},
					Days: []usagefold.Bucket{},
					Last: map[string]int64{"f": at.Unix()},
				},
			},
		},
		{
			name:   "a record of no count makes nothing",
			events: []exporter.ExportableEvent{record("s", "f", 0, at), record("s", "f", -4, at)},
			opts:   both,
			want:   map[string]*usagefold.Set{},
		},
		{
			name:   "a zone is read as UTC",
			events: []exporter.ExportableEvent{&exporter.UsageEvent{FlagSet: "s", Key: "f", Count: 1, LastUsed: "2026-03-04T07:06:07+02:00"}},
			opts:   usagefold.Options{DailyRetention: time.Hour},
			want: map[string]*usagefold.Set{"s": {
				Hours: []usagefold.Bucket{},
				Days: []usagefold.Bucket{{
					Start: dayStart, ExpireAt: dayStart.Add(25 * time.Hour), Counts: map[string]int64{"f": 1},
				}},
				Last: map[string]int64{"f": at.Unix()},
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

func TestFold_Rejected(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		events  []exporter.ExportableEvent
		wantErr error
	}{
		{name: "not a usage record", events: []exporter.ExportableEvent{&exporter.FeatureEvent{}}, wantErr: usagefold.ErrUnsupportedEvent},
		{
			name:    "a lastUsed that is not an instant",
			events:  []exporter.ExportableEvent{&exporter.UsageEvent{FlagSet: "s", Key: "f", Count: 1, LastUsed: "yesterday"}},
			wantErr: usagefold.ErrBadRecord,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := usagefold.Fold(tt.events, usagefold.Options{HourlyRetention: time.Hour})

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}
