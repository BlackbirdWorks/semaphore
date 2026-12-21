package flagruntime_test

import (
	"embed"
	"encoding/json/v2"
	"math"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// countingMarshaler counts how often a flag is encoded.
type countingMarshaler struct {
	calls *atomic.Int64
	// gate, when set, is called before the encoding counts: a test holds the first encoding in it.
	gate func()
}

func (c countingMarshaler) MarshalJSON() ([]byte, error) {
	if c.gate != nil {
		c.gate()
	}

	c.calls.Add(1)

	return []byte(`"counted"`), c.failure()
}

// failure is the error of the encoding: none, the type is only here to count.
func (countingMarshaler) failure() error { return nil }

func flagWithMetadata(metadata map[string]any) *flagdef.InternalFlag {
	return &flagdef.InternalFlag{Metadata: &metadata}
}

func mapID(m map[string]uint32) uintptr { return reflect.ValueOf(m).Pointer() }

// Each flag is encoded once, by the first call, and every later call answers from the memo: the same map.
// Many goroutines asking at once all get one answer.
func TestChange_EncodesEachFlagOnce(t *testing.T) {
	t.Parallel()

	const callers = 8

	var (
		calls   atomic.Int64
		entered atomic.Int64
	)

	// the encoding waits until every caller has set out to call Change, so the calls provably overlap
	gate := func() {
		for entered.Load() < callers {
			runtime.Gosched()
		}
	}

	set := &flagruntime.FlagSet{Flags: map[string]*flagdef.InternalFlag{
		"a": flagWithMetadata(map[string]any{"c": countingMarshaler{calls: &calls, gate: gate}}),
		"b": flagWithMetadata(map[string]any{"c": countingMarshaler{calls: &calls, gate: gate}}),
	}}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		answers = map[uintptr]struct{}{}
		errs    []error
	)

	for range callers {
		wg.Go(func() {
			entered.Add(1)

			change, err := set.Change()

			mu.Lock()
			answers[mapID(change.Flags)] = struct{}{}

			if err != nil {
				errs = append(errs, err)
			}

			mu.Unlock()
		})
	}

	wg.Wait()

	require.Empty(t, errs)

	assert.Len(t, answers, 1, "every caller got the one answer that was stored")

	first, err := set.Change()
	require.NoError(t, err)

	second, err := set.Change()
	require.NoError(t, err)

	assert.Equal(t, mapID(first.Flags), mapID(second.Flags), "the memo is returned")
	assert.Len(t, first.Flags, 2)
	assert.NotZero(t, first.Hash)

	// exactly one encoding per flag across all the racing callers: they wait for the one computation
	assert.EqualValues(t, 2, calls.Load(), "two flags, each encoded once, however many callers raced")

	settled := calls.Load()

	//nolint:errcheck // test checks error path or returned state directly
	_, _ = set.Change()

	assert.Equal(t, settled, calls.Load(), "no encoding after the memo is set")
}

// A single call encodes each flag once, however many flags there are (the whole-table hash reuses the encodings).
func TestChange_FirstCallEncodesEachFlagOnce(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64

	set := &flagruntime.FlagSet{Flags: map[string]*flagdef.InternalFlag{
		"a": flagWithMetadata(map[string]any{"c": countingMarshaler{calls: &calls}}),
		"b": flagWithMetadata(map[string]any{"c": countingMarshaler{calls: &calls}}),
		"c": flagWithMetadata(map[string]any{"c": countingMarshaler{calls: &calls}}),
	}}

	_, err := set.Change()
	require.NoError(t, err)

	assert.EqualValues(t, 3, calls.Load(), "three flags, three encodings")
}

// A flag that has no JSON encoding makes Change fail, and the failure is the answer of every later call as well.
func TestChange_EncodingErrorIsMemoized(t *testing.T) {
	t.Parallel()

	set := &flagruntime.FlagSet{Flags: map[string]*flagdef.InternalFlag{
		"good": flagWithMetadata(map[string]any{"a": 1}),
		"nan":  flagWithMetadata(map[string]any{"a": math.NaN()}),
	}}

	_, err := set.Change()
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"nan"`)

	_, again := set.Change()
	require.Error(t, again)
	assert.Equal(t, err, again)
}

// A flag set that a later generation carries over keeps its memo (the same map); a flag set that is rebuilt computes
// its own, with the hashes of its new flags.
func TestChange_MemoFollowsThePointer(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	objects := func(valueA int) objs {
		return objs{
			"fa":     flagsObj(valueA, "f"),
			"fb":     flagsObj(2, "g"),
			setsName: setsObj(t, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
		}
	}

	harness.feed(content(1, objects(1)))

	run1 := harness.holder.Load()
	changeA1, err := run1.FlagSets["a"].Change()
	require.NoError(t, err)

	changeB1, err := run1.FlagSets["b"].Change()
	require.NoError(t, err)

	harness.feed(content(2, objects(10)))

	run2 := harness.holder.Load()

	require.Same(t, run1.FlagSets["b"], run2.FlagSets["b"], "the unchanged flag set is carried over")

	changeB2, err := run2.FlagSets["b"].Change()
	require.NoError(t, err)
	assert.Equal(t, mapID(changeB1.Flags), mapID(changeB2.Flags), "its memo is carried with it")

	require.NotSame(t, run1.FlagSets["a"], run2.FlagSets["a"])

	changeA2, err := run2.FlagSets["a"].Change()
	require.NoError(t, err)
	assert.NotEqual(t, changeA1.Hash, changeA2.Hash, "the rebuilt flag set has the hashes of its new flags")
	assert.NotEqual(t, changeA1.Flags["f"], changeA2.Flags["f"])
	assert.NotEqual(t, mapID(changeA1.Flags), mapID(changeA2.Flags))
}

// The answer of the flag change endpoint is a client contract: its bytes stay what they were, for a flag set with
// plain flags and for one whose flags use segments (their hashes carry the members of the segments).
// UPDATE_FIXTURES=1 rewrites the file.
func TestChange_Bytes(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	first := harness.feed(content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		"f2":      flagsObj(1, "z", "y", "x"),
		segObject: segObj(docBetaUnused),
		setsName:  withSegmentSources(t),
	}))
	for range first.Events {
		harness.nextChange()
	}

	got := map[string]flagruntime.FlagChange{}

	for _, name := range []string{"a", "b"} {
		change, err := harness.holder.Load().FlagSets[name].Change()
		require.NoError(t, err)

		got[name] = change
	}

	gotJSON, err := json.Marshal(got, jsonkit.Indented("  "))
	require.NoError(t, err)

	fixture.Assert(t, fixturesFS, "change.json", append(gotJSON, '\n'))
}

// A change notification carries the date of the flag set that changed: the newest modification time that the store
// reported among its objects.
func TestEngineChangeCarriesTheDateOfTheFlagSet(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	stamped := func(valueA, hoursA int) objs {
		return objs{
			"fa": flagsAt(hoursA, valueA, "f"), "fb": flagsAt(3, 2, "g"),
			setsName: setsAt(t, 2, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
		}
	}

	r.feed(content(1, stamped(1, 5)))

	want := map[string]time.Time{"a": hoursAfter(5), "b": hoursAfter(3)}

	for _, change := range drain(t, r, 2) {
		require.NotNil(t, change.Config)
		assert.Equal(t, want[change.FlagSet], change.Config.ModifiedAt, change.FlagSet)
	}

	r.feed(content(2, stamped(10, 9)))

	changed := r.nextChange()

	assert.Equal(t, "a", changed.FlagSet, "only the flag set of the changed flags is rebuilt")
	require.NotNil(t, changed.Config)
	assert.Equal(t, hoursAfter(9), changed.Config.ModifiedAt)
}

// The same flag data written again (a new modification time, the same bytes) moves the date of the flag set at the same
// generation, keeps its flags, and announces no change: every replica that reads the same store gives the same date.
func TestEngineSameBytesWrittenAgainMovesTheDateAndAnnouncesNothing(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	stamped := func(hours int) objs {
		return objs{
			"fa": flagsAt(hours, 1, "f"), "fb": flagsAt(3, 2, "g"),
			setsName: setsAt(t, hours, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
		}
	}

	first := content(1, stamped(5))
	first.Revision = 1
	r.feed(first)
	drain(t, r, 2)

	before := r.holder.Load()
	require.Equal(t, hoursAfter(5), before.FlagSets["a"].ModifiedAt)

	// the same generation and the same bytes, written later
	again := content(1, stamped(9))
	again.Revision = 2

	res := r.feed(again)

	assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome, "a new date is no duplicate")
	assert.Zero(t, res.Events, "no change is announced")

	after := r.holder.Load()

	assert.Equal(t, hoursAfter(9), after.FlagSets["a"].ModifiedAt)
	assert.Equal(
		t,
		hoursAfter(9),
		after.FlagSets["b"].ModifiedAt,
		"the flag set document is shared: both sets are dated by it",
	)
	assert.Equal(t, before.FlagSets["a"].Flags["f"], after.FlagSets["a"].Flags["f"], "the same flags")
	assert.Equal(t, before.FlagSets["a"].ConfigETag(), after.FlagSets["a"].ConfigETag())
	assert.Equal(t, uint64(1), after.Generation)
	assert.Same(t, after.FlagSets["a"], after.ByKey[keyA], "the key is routed to the flag set with the new date")
}
