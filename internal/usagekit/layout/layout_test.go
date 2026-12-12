package layout_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func TestLayout_Keys(t *testing.T) {
	t.Parallel()

	zone := time.FixedZone("plus-five-thirty", 5*3600+1800)
	// the start of an hour two hours after the static instant, and a moment in it that is given in another zone
	hourStart := clocktest.Instant().Add(2 * time.Hour)
	moment := hourStart.Add(5 * time.Minute).In(zone)
	hourText := hourStart.Format("2006-01-02T15")
	dayText := hourStart.Format("2006-01-02")

	rows := []struct {
		name, prefix, set, hour, day, last string
	}{
		{
			"default", "", "tenant",
			"semaphore:usage:v1:{tenant}:h:" + hourText, "semaphore:usage:v1:{tenant}:d:" + dayText,
			"semaphore:usage:v1:{tenant}:last",
		},
		{"prefix", "x:y", "t", "x:y:v1:{t}:h:" + hourText, "x:y:v1:{t}:d:" + dayText, "x:y:v1:{t}:last"},
		{
			"escaped", "", "a{b}%",
			"semaphore:usage:v1:{a%7Bb%7D%25}:h:" + hourText, "semaphore:usage:v1:{a%7Bb%7D%25}:d:" + dayText,
			"semaphore:usage:v1:{a%7Bb%7D%25}:last",
		},
		{
			"empty set", "", "",
			"semaphore:usage:v1:{%}:h:" + hourText,
			"semaphore:usage:v1:{%}:d:" + dayText,
			"semaphore:usage:v1:{%}:last",
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			keys, err := layout.New(row.prefix)
			require.NoError(t, err)

			hour := keys.HourBucket(row.set, moment)
			assert.Equal(t, row.hour, hour.Key)
			assert.Equal(t, hourStart, hour.Start)
			assert.Equal(t, hour.Start.Add(time.Hour), hour.End)

			day := keys.DayBucket(row.set, moment)
			assert.Equal(t, row.day, day.Key)
			assert.Equal(t, hourStart.Truncate(24*time.Hour), day.Start)
			assert.Equal(t, day.Start.Add(24*time.Hour), day.End)

			assert.Equal(t, row.last, keys.LastKey(row.set))
		})
	}
}

func TestNew_Prefix(t *testing.T) {
	t.Parallel()

	keys, err := layout.New("")
	require.NoError(t, err)
	assert.Equal(t, layout.DefaultPrefix, keys.Prefix())

	_, err = layout.New("a}")
	require.ErrorIs(t, err, layout.ErrInvalidKeyPrefix)

	_, err = layout.New("{a")
	require.ErrorIs(t, err, layout.ErrInvalidKeyPrefix)
}

func TestLayout_GoldenKeys(t *testing.T) {
	t.Parallel()

	// a static instant in a zone that is not UTC: 2026-12-09 14:59 +05:30 is 09:29 UTC
	moment := time.Date(2026, time.December, 9, 14, 59, 0, 0, time.FixedZone("plus-five-thirty", 5*3600+1800))

	// a flag set name of a Latin letter with an accent and a CJK ideograph, built from code points
	multiByte := string([]rune{0xe9, 0x4e16})

	rows := []struct {
		name, set, wantHour, wantDay, wantLast string
	}{
		{"plain", "tenant", "semaphore:usage:v1:{tenant}:h:2026-12-09T09", "semaphore:usage:v1:{tenant}:d:2026-12-09",
			"semaphore:usage:v1:{tenant}:last"},
		{"open brace", "a{b", "semaphore:usage:v1:{a%7Bb}:h:2026-12-09T09", "semaphore:usage:v1:{a%7Bb}:d:2026-12-09",
			"semaphore:usage:v1:{a%7Bb}:last"},
		{"close brace", "a}b", "semaphore:usage:v1:{a%7Db}:h:2026-12-09T09", "semaphore:usage:v1:{a%7Db}:d:2026-12-09",
			"semaphore:usage:v1:{a%7Db}:last"},
		{"colon", "a:b", "semaphore:usage:v1:{a:b}:h:2026-12-09T09", "semaphore:usage:v1:{a:b}:d:2026-12-09",
			"semaphore:usage:v1:{a:b}:last"},
		{"percent", "a%b", "semaphore:usage:v1:{a%25b}:h:2026-12-09T09", "semaphore:usage:v1:{a%25b}:d:2026-12-09",
			"semaphore:usage:v1:{a%25b}:last"},
		{"escape of an escape", "a%7Bb", "semaphore:usage:v1:{a%257Bb}:h:2026-12-09T09",
			"semaphore:usage:v1:{a%257Bb}:d:2026-12-09", "semaphore:usage:v1:{a%257Bb}:last"},
		{"unicode", multiByte, "semaphore:usage:v1:{" + multiByte + "}:h:2026-12-09T09",
			"semaphore:usage:v1:{" + multiByte + "}:d:2026-12-09", "semaphore:usage:v1:{" + multiByte + "}:last"},
	}

	keys, err := layout.New("")
	require.NoError(t, err)

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, row.wantHour, keys.HourBucket(row.set, moment).Key)
			assert.Equal(t, row.wantDay, keys.DayBucket(row.set, moment).Key)
			assert.Equal(t, row.wantLast, keys.LastKey(row.set))
		})
	}
}

func TestLayout_MarkerKey(t *testing.T) {
	t.Parallel()

	rows := []struct {
		name, prefix, set, instance, want string
	}{
		{"default", "", "acme", "a-1", "semaphore:usage:v1:{acme}:m:a-1"},
		{"prefix", "x:y", "t", "b-22", "x:y:v1:{t}:m:b-22"},
		{"escaped set keeps the slot tag", "", "a{b}%", "c-3", "semaphore:usage:v1:{a%7Bb%7D%25}:m:c-3"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			keys, err := layout.New(row.prefix)
			require.NoError(t, err)

			assert.Equal(t, row.want, keys.MarkerKey(row.set, row.instance))
			assert.Equal(
				t,
				strings.TrimSuffix(keys.LastKey(row.set), "last")+"m:"+row.instance,
				keys.MarkerKey(row.set, row.instance),
				"same hash tag as the other keys of the set",
			)
		})
	}
}
