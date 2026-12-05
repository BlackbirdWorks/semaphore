package corehttp_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The age of the configuration in /info is elapsed time since the last pass: the system clock set back an hour while
// 90 seconds pass gives 90, not 0 and not a negative number clamped.
func TestInfo_AgeIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		status := relaycore.Status{FlagSources: relaycore.FlagSourcesStatus{
			Source: flagsource.Stats{LastPass: clock.Now(), LastPassAt: clock.Start()},
		}}

		control.StepWall(-time.Hour)
		control.StepElapsed(90 * time.Second)

		assert.InDelta(t, 90, infoOfStatus(t, &status).Staleness.AgeSeconds, 0.001)
	})
}

// gaugeOf scrapes the collector and returns the value of the gauge of that name.
func gaugeOf(t *testing.T, col prometheus.Collector, name string) float64 {
	t.Helper()

	registry := prometheus.NewPedanticRegistry()
	require.NoError(t, registry.Register(col))

	families, err := registry.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == name {
			require.Len(t, family.GetMetric(), 1)

			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}

	require.Failf(t, "missing gauge", "%s is not in the scrape", name)

	return 0
}

// The age of the configuration gauge is elapsed time since the last pass: the system clock set back an hour while 90
// seconds pass gives 90.
func TestConfigCollector_AgeIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		col := corehttp.NewConfigCollector(&fixedSource{status: relaycore.Status{
			FlagSources: relaycore.FlagSourcesStatus{
				Source: flagsource.Stats{LastPass: clock.Now(), LastPassAt: clock.Start()},
			},
			Source: relaycore.SourceStatus{Runtime: &flagruntime.Status{}},
		}})

		control.StepWall(-time.Hour)
		control.StepElapsed(90 * time.Second)

		assert.InDelta(t, 90, gaugeOf(t, col, "semaphore_config_age_seconds"), 0.001)
	})
}

// The oldest object that is not ok is the one whose mark is the earliest, and its age is elapsed time: B turns
// unhealthy after the system clock was set back, so its date is the earlier one, but A has been unhealthy longer.
func TestConfigCollector_OldestUnhealthyObjectFollowsElapsedTime(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		objectA := &flagruntime.ObjectStatus{
			Name: "a", State: flagruntime.ObjectMissing, Since: clock.Now(), SinceAt: clock.Start(),
		}

		control.StepElapsed(5 * time.Minute)
		control.StepWall(-55 * time.Minute)

		objectB := &flagruntime.ObjectStatus{
			Name: "b", State: flagruntime.ObjectMissing, Since: clock.Now(), SinceAt: clock.Start(),
		}

		require.True(t, objectB.Since.Before(objectA.Since), "the wall date of B is the earlier one")

		control.StepElapsed(time.Minute)

		status := &flagruntime.Status{Objects: map[string]*flagruntime.ObjectStatus{"a": objectA, "b": objectB}}

		assert.InDelta(t, 360, gaugeOf(t, collector(status), "semaphore_object_oldest_unapplied_age_seconds"), 0.001)
	})
}
