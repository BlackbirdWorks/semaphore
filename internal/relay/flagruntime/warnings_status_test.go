package flagruntime_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// reversedWindowFlags has a flag whose experimentation window ends before it starts (accepted, with a warning), a flag
// that is refused, and a flag with nothing wrong.
const reversedWindowFlags = `
reversed:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  experimentation:
    start: 2030-01-01T13:00:00Z
    end: 2030-01-01T11:00:00Z
broken:
  variations: {a: 1}
  defaultRule: {variation: missing}
fine:
  variations: {a: 1}
  defaultRule: {variation: a}
`

// A warning and a refusal name the flag set file and the flag key in the status of the object (what an operator reads
// on the info page), the text names no flag content, and a reload of the same content gives the same answer and logs
// no warning and names no flag: the warning is reported once per content, not once per reload; a changed file
// reports again.
func TestEngine_FlagWarningsNameTheFlagOncePerContent(t *testing.T) {
	t.Parallel()

	const fileName = "windows"

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	rig := newRigLogger(t, logger, flagruntime.Hooks{})
	rig.start()

	feed := func(generation uint64, text string) *flagruntime.ObjectStatus {
		t.Helper()

		res := rig.feed(content(generation, objs{
			fileName: obj(flagruntime.KindFlags, []byte(text)),
			setsName: setsObj(t, fset("a", src(fileName), keyA)),
		}))
		require.NotEqual(t, flagruntime.OutcomeRejected, res.Outcome)

		status := rig.holder.Load().Status.Objects[fileName]
		require.NotNil(t, status)

		return status
	}

	first := feed(1, reversedWindowFlags)
	require.Len(t, first.Warnings, 1)
	assert.Equal(t, "reversed", first.Warnings[0].Flag)
	assert.NotEmpty(t, first.Warnings[0].Reason)
	assert.Equal(t, fileName, first.Name)
	require.Len(t, first.Rejected, 1)
	assert.Equal(t, "broken", first.Rejected[0].Flag)
	assert.NotEmpty(t, first.Rejected[0].Reason)

	recordsAfterFirst := logs.Len()

	again := feed(2, reversedWindowFlags)
	assert.Equal(t, first.Warnings, again.Warnings, "the same content: the same single warning")
	assert.Equal(t, first.Rejected, again.Rejected)

	// the one line a reload of the same content writes is the INFO "runtime reload" summary: no record at WARN or
	// above, and none that names the flag or quotes the reason
	reloaded := logs.All()[recordsAfterFirst:]
	for _, rec := range reloaded {
		assert.Less(t, rec.Level, slog.LevelWarn, "a reload of the same content logs no warning: %q", rec.Message)
		assert.Equal(t, "runtime reload", rec.Message)

		for _, attr := range rec.Attrs {
			text := attr.Key + "=" + attr.Value.String()
			assert.NotContains(t, text, first.Warnings[0].Flag, "the record names the flag")
			assert.NotContains(t, text, first.Warnings[0].Reason, "the record quotes the reason")
		}
	}

	changed := feed(3, strings.Replace(reversedWindowFlags, "13:00:00Z", "14:00:00Z", 1)+"\n")
	require.Len(t, changed.Warnings, 1, "the changed file is read again and reports again")
	assert.Equal(t, "reversed", changed.Warnings[0].Flag)
	assert.Contains(t, changed.Warnings[0].Reason, "2030-01-01T14:00:00Z")
	assert.NotEqual(t, first.Checksum, changed.Checksum)

	fixed := feed(4, strings.Replace(reversedWindowFlags, "2030-01-01T11:00:00Z", "2030-01-01T15:00:00Z", 1))
	assert.Empty(t, fixed.Warnings, "a window in the right order has no warning")
}
