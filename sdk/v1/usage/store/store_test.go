package store_test

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

func TestGranularity_Step(t *testing.T) {
	t.Parallel()

	assert.Equal(t, time.Hour, store.Hour.Step())
	assert.Equal(t, 24*time.Hour, store.Day.Step())
}

func TestGranularity_String(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "hour", store.Hour.String())
	assert.Equal(t, "day", store.Day.String())
	assert.Equal(t, "granularity(9)", store.Granularity(9).String())
}

func TestParseGranularity(t *testing.T) {
	t.Parallel()

	got, err := store.ParseGranularity("day")
	require.NoError(t, err)
	assert.Equal(t, store.Day, got)

	got, err = store.ParseGranularity("hour")
	require.NoError(t, err)
	assert.Equal(t, store.Hour, got)

	_, err = store.ParseGranularity("week")
	require.ErrorIs(t, err, store.ErrInvalidGranularity)
}

func TestGranularity_Align(t *testing.T) {
	t.Parallel()

	base := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC)
	zone := time.FixedZone("plus5", 5*3600)

	tests := []struct {
		from, to time.Time
		wantFrom time.Time
		wantTo   time.Time
		name     string
		gran     store.Granularity
	}{
		{
			name: "hour rounds outward", gran: store.Hour,
			from: base.Add(10*time.Minute + time.Second), to: base.Add(2*time.Hour + time.Nanosecond),
			wantFrom: base, wantTo: base.Add(3 * time.Hour),
		},
		{
			name: "aligned stays", gran: store.Day,
			from: base, to: base.Add(48 * time.Hour), wantFrom: base, wantTo: base.Add(48 * time.Hour),
		},
		{
			name: "zone is read as UTC", gran: store.Day,
			from: base.Add(3 * time.Hour).In(zone), to: base.Add(25 * time.Hour).In(zone),
			wantFrom: base, wantTo: base.Add(48 * time.Hour),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotFrom, gotTo := tt.gran.Align(tt.from, tt.to)
			assert.True(t, tt.wantFrom.Equal(gotFrom), "from %s", gotFrom)
			assert.True(t, tt.wantTo.Equal(gotTo), "to %s", gotTo)
		})
	}
}

func TestPage_Size(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		page    store.Page
		want    int
	}{
		{name: "zero is the default", page: store.Page{}, want: store.DefaultPageLimit},
		{name: "explicit", page: store.Page{Limit: 7}, want: 7},
		{name: "clamped", page: store.Page{Limit: store.MaxPageLimit + 1}, want: store.MaxPageLimit},
		{name: "huge is clamped", page: store.Page{Limit: int(^uint(0) >> 1)}, want: store.MaxPageLimit},
		{name: "negative", page: store.Page{Limit: -1}, wantErr: store.ErrInvalidPage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.page.Size()
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseCursor(t *testing.T) {
	t.Parallel()

	const wantAt = int64(4102444800)

	const wantKey = "a:b/c é"

	at, key, err := store.ParseCursor("set", store.EncodeCursor("set", wantAt, wantKey))
	require.NoError(t, err)
	assert.Equal(t, wantAt, at)
	assert.Equal(t, wantKey, key)

	bad := []string{
		"", "!!!", "bm9zZXA", "bm9wZTprZXk",
		store.EncodeCursor("other", wantAt, wantKey),                               // another flag set
		store.EncodeCursor("set", wantAt, strings.Repeat("k", store.MaxCursorLen)), // longer than the cap
	}

	for _, cursor := range bad {
		_, _, err = store.ParseCursor("set", cursor)
		require.ErrorIs(t, err, store.ErrInvalidPage, cursor)
	}
}

// the longest cursor (an 8-digit tag, the lowest second, a 1,024-byte key) is read back and is exactly the bound.
func TestParseCursor_Longest(t *testing.T) {
	t.Parallel()

	const longest = 1024

	key := strings.Repeat("k", longest)

	var widest int

	for i := range 64 {
		set := fmt.Sprintf("set-%d", i)
		cursor := store.EncodeCursor(set, math.MinInt64, key)

		require.LessOrEqual(t, len(cursor), store.MaxCursorLen, set)
		widest = max(widest, len(cursor))

		at, got, err := store.ParseCursor(set, cursor)
		require.NoError(t, err, set)
		assert.Equal(t, int64(math.MinInt64), at)
		assert.Equal(t, key, got)
	}

	assert.Equal(t, store.MaxCursorLen, widest)
}
