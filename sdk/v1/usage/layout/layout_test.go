package layout_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

func TestLayout_Keys(t *testing.T) {
	t.Parallel()

	zone := time.FixedZone("plus-five-thirty", 5*3600+1800)
	moment := time.Date(2026, 12, 9, 19, 35, 0, 0, zone) // 14:05 UTC

	rows := []struct {
		name, prefix, set, hour, day, last string
	}{
		{
			"default", "", "tenant",
			"semaphore:usage:{tenant}:h:2026-12-09T14", "semaphore:usage:{tenant}:d:2026-12-09",
			"semaphore:usage:{tenant}:last",
		},
		{"prefix", "x:y", "t", "x:y:{t}:h:2026-12-09T14", "x:y:{t}:d:2026-12-09", "x:y:{t}:last"},
		{
			"escaped", "", "a{b}%",
			"semaphore:usage:{a%7Bb%7D%25}:h:2026-12-09T14", "semaphore:usage:{a%7Bb%7D%25}:d:2026-12-09",
			"semaphore:usage:{a%7Bb%7D%25}:last",
		},
		{
			"empty set", "", "",
			"semaphore:usage:{%}:h:2026-12-09T14", "semaphore:usage:{%}:d:2026-12-09", "semaphore:usage:{%}:last",
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			keys, err := layout.New(row.prefix)
			require.NoError(t, err)

			hour := keys.HourBucket(row.set, moment)
			assert.Equal(t, row.hour, hour.Key)
			assert.Equal(t, time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC), hour.Start)
			assert.Equal(t, hour.Start.Add(time.Hour), hour.End)

			day := keys.DayBucket(row.set, moment)
			assert.Equal(t, row.day, day.Key)
			assert.Equal(t, time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC), day.Start)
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
