package flagruntime_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

// variantAt is the variant that the flag f of a flag file gives to the user at the instant, read through the builder
// of the relay and the evaluation of the flag.
func variantAt(t *testing.T, built *flagruntime.Built, user string, instant time.Time) string {
	t.Helper()

	ctx := ffcontext.NewEvaluationContextBuilder(user).
		AddCustom(ffcontext.ReservedKey, map[string]any{"currentDateTime": instant.Format(time.RFC3339Nano)}).
		Build()

	_, details := built.Runtime.FlagSets[treeSetName].Flags["f"].Value(
		"f",
		ctx,
		flagdef.Context{Service: newService(t)},
	)

	return details.Variant
}

// dateForms are one instant, 2030-01-01 12:00:00 UTC, written in the forms that a flag file has: the forms without a
// zone are that instant in UTC, and the ones with a zone are the same instant.
func dateForms() map[string]string {
	return map[string]string{
		"zulu":           "2030-01-01T12:00:00Z",
		"offset":         "2030-01-01T14:00:00+02:00",
		"no zone":        "2030-01-01T12:00:00",
		"quoted no zone": `"2030-01-01T12:00:00"`,
		"space":          "2030-01-01 12:00:00",
	}
}

// A scheduled step written without a zone takes effect at that instant in UTC, as the same instant written with a zone
// does, in a process of any local zone.
func TestBuilder_Build_ZonelessScheduledStepFiresAtUTCInstant(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		for name, date := range dateForms() {
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				built := treeBuild(
					t,
					"yaml",
					fmt.Sprintf("f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"+
						"  scheduledRollout:\n    - date: %s\n      defaultRule: {variation: b}\n", date),
				)

				noon := time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC)

				assert.Equal(t, "a", variantAt(t, built, "u", noon.Add(-time.Nanosecond)))
				assert.Equal(t, "b", variantAt(t, built, "u", noon))
				assert.Equal(t, "b", variantAt(t, built, "u", noon.Add(time.Hour)))
			})
		}
	})
}

// A progressive rollout whose dates are written without a zone serves the percentages of the same dates written with
// "Z": none at the start, all at the end, and for each user the same answer in the middle.
func TestBuilder_Build_ZonelessProgressiveRolloutEqualsZulu(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		const file = "f:\n  variations: {a: 1, b: 2}\n  defaultRule:\n    progressiveRollout:\n" +
			"      initial: {variation: a, percentage: 0, date: %s}\n" +
			"      end: {variation: b, percentage: 100, date: %s}\n"

		zulu := treeBuild(t, "yaml", fmt.Sprintf(file, "2030-01-01T10:00:00Z", "2030-01-01T14:00:00Z"))
		start := time.Date(2030, time.January, 1, 10, 0, 0, 0, time.UTC)

		for name, forms := range map[string][2]string{
			"no zone":        {"2030-01-01T10:00:00", "2030-01-01T14:00:00"},
			"quoted no zone": {`"2030-01-01T10:00:00"`, `"2030-01-01T14:00:00"`},
			"space":          {"2030-01-01 10:00:00", "2030-01-01 14:00:00"},
			"offset":         {"2030-01-01T12:00:00+02:00", "2030-01-01T16:00:00+02:00"},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				bare := treeBuild(t, "yaml", fmt.Sprintf(file, forms[0], forms[1]))
				served := map[string]int{}

				for user := range 200 {
					key := fmt.Sprintf("user-%d", user)

					assert.Equal(t, "a", variantAt(t, bare, key, start), "the start")
					assert.Equal(t, "b", variantAt(t, bare, key, start.Add(4*time.Hour)), "the end")

					middle := variantAt(t, bare, key, start.Add(2*time.Hour))
					assert.Equal(t, variantAt(t, zulu, key, start.Add(2*time.Hour)), middle, key)

					served[middle]++
				}

				// the middle is a real split, so that equality with the Z form says something
				assert.Positive(t, served["a"])
				assert.Positive(t, served["b"])
			})
		}
	})
}

// The relay tells its streams and notifiers that a scheduled step took effect at the UTC instant of a date written
// without a zone, and not a minute before.
func TestEngine_ScheduleTick_ZonelessDate(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		r := newRig(t, flagruntime.Hooks{})
		r.start()

		r.feed(content(1, objs{
			"f": obj(flagruntime.KindFlags, []byte("s:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"+
				"  scheduledRollout:\n    - date: 2030-01-01T12:00:00\n      defaultRule: {variation: b}\n")),
			setsName: setsObj(t, fset("a", src("f"), keyA)),
		}))
		require.Equal(t, "a", r.nextChange().FlagSet)

		assert.Equal(t, 0, r.eng.ScheduleTick(at(11, 0)), "the first tick only records its time")
		assert.Equal(t, 0, r.eng.ScheduleTick(at(11, 59)), "before the date")
		assert.Equal(t, 1, r.eng.ScheduleTick(at(12, 0)), "at the date, in UTC")
		assert.Equal(t, []string{"s"}, sortedKeys(r.nextChange().Diff.Updated))
		assert.Equal(t, 0, r.eng.ScheduleTick(at(12, 30)), "the step is not news again")
	})
}
