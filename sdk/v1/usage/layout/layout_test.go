package layout_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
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
			"semaphore:usage:{tenant}:h:" + hourText, "semaphore:usage:{tenant}:d:" + dayText,
			"semaphore:usage:{tenant}:last",
		},
		{"prefix", "x:y", "t", "x:y:{t}:h:" + hourText, "x:y:{t}:d:" + dayText, "x:y:{t}:last"},
		{
			"escaped", "", "a{b}%",
			"semaphore:usage:{a%7Bb%7D%25}:h:" + hourText, "semaphore:usage:{a%7Bb%7D%25}:d:" + dayText,
			"semaphore:usage:{a%7Bb%7D%25}:last",
		},
		{
			"empty set", "", "",
			"semaphore:usage:{%}:h:" + hourText, "semaphore:usage:{%}:d:" + dayText, "semaphore:usage:{%}:last",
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
	require.ErrorIs(t, err, layout.ErrBadPrefix)

	_, err = layout.New("{a")
	require.ErrorIs(t, err, layout.ErrBadPrefix)
}
