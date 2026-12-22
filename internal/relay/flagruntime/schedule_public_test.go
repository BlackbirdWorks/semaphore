package flagruntime_test

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

func TestEngine_ScheduleTick_PublicFlagSet(t *testing.T) {
	t.Parallel()

	const pubSetName = "pub"

	tests := []struct {
		name         string
		ticks        []time.Time
		wantFlagSets []string
		wantSets     int
	}{
		{
			name:     "before boundary records baseline",
			ticks:    []time.Time{at(11, 59)},
			wantSets: 0,
		},
		{
			name:         "crossing boundary notifies named and public sets",
			ticks:        []time.Time{at(11, 59), at(12, 1)},
			wantSets:     2,
			wantFlagSets: []string{flagruntime.PublicName, pubSetName},
		},
		{
			name:     "after boundary emits nothing",
			ticks:    []time.Time{at(11, 59), at(12, 1), at(12, 5)},
			wantSets: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(t, flagruntime.Hooks{})
			r.start()

			publicSet := flagspec.FlagSet{Name: pubSetName, Sources: src("f")}
			r.feed(content(1, objs{
				"f":      obj(flagruntime.KindFlags, []byte(scheduleFlags)),
				setsName: setsObj(t, publicSet),
			}))

			initial := []string{r.nextChange().FlagSet, r.nextChange().FlagSet}
			slices.Sort(initial)
			require.Equal(t, []string{flagruntime.PublicName, pubSetName}, initial)

			var gotSets int

			for i, tick := range tt.ticks {
				count := r.eng.ScheduleTick(tick)
				if i == len(tt.ticks)-1 {
					gotSets = count

					continue
				}

				for range count {
					_ = r.nextChange()
				}
			}

			assert.Equal(t, tt.wantSets, gotSets)

			if tt.wantSets == 0 {
				return
			}

			got := make([]string, 0, tt.wantSets)
			for range tt.wantSets {
				got = append(got, r.nextChange().FlagSet)
			}

			slices.Sort(got)
			assert.Equal(t, tt.wantFlagSets, got)
		})
	}
}
