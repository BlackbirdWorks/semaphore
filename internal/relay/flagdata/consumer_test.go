package flagdata_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	setOne  = "flagsets/one.yaml"
	setTwo  = "flagsets/two.yaml"
	setProd = "flagsets/prod.yaml"
	setNew  = "flagsets/renamed.yaml"
	fileA   = "flags/a.yaml"
	fileB   = "flags/b.yaml"
	// invalidFlagFile is a flag file that does not decode.
	invalidFlagFile = "not: [valid"
)

const (
	dateSet  = "flagsets/team.yaml"
	dateFlag = "flags/team.yaml"
	dateBody = "apiKeys: [key-t]\nflags:\n  - {key: flags/team.yaml}\n"
)

var _ flagsource.Source = (*fakeSource)(nil)

// fakeSource is a change source with no store: it sends the events it is given. It proves that the consumer needs
// nothing from a store, and that another kind of source (a notification, say) can feed it. It implements Run only: the
// consumer calls nothing else of a source, and the embedded interface (nil) would panic at the first other call.
type fakeSource struct {
	flagsource.Source

	stopped chan struct{}
	script  []flagsource.Event
}

func TestConsumer_Handle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		events         []flagsource.Event
		wantGeneration uint64
		wantSubmits    int
		wantFlagSets   int
		wantFlags      int
		wantReady      bool
	}{
		{
			name: "a flag set file is added",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
				pass(setOne),
			},
			wantGeneration: 1,
			wantSubmits:    1,
			wantFlagSets:   1,
			wantFlags:      1,
			wantReady:      true,
		},
		{
			name: "nothing before the end of the pass",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
			},
		},
		{
			name:           "an empty first pass is ready with an empty generation",
			events:         []flagsource.Event{pass()},
			wantGeneration: 1, wantSubmits: 1, wantReady: true,
		},
		{
			name: "the same events again change nothing",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
			},
			wantGeneration: 1, wantSubmits: 1, wantFlagSets: 1, wantFlags: 1, wantReady: true,
		},
		{
			name: "a changed flag file raises the generation once, however many events came first",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}),
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(3)}),
				pass(setOne),
			},
			wantGeneration: 2, wantSubmits: 2, wantFlagSets: 1, wantFlags: 1, wantReady: true,
		},
		{
			name: "a removed flag set file leaves the generation",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				gone(setOne), pass(),
			},
			wantGeneration: 2, wantSubmits: 2, wantReady: true,
		},
		{
			name: "a file missing from the end of a pass is gone",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				pass(),
			},
			wantGeneration: 2, wantSubmits: 2, wantReady: true,
		},
		{
			name: "two flag sets",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
				setEvent(
					setTwo,
					"apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n",
					map[string]string{fileB: flagFile(2)},
				),
				pass(setOne, setTwo),
			},
			wantGeneration: 1, wantSubmits: 1, wantFlagSets: 2, wantFlags: 2, wantReady: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantGeneration, status.Generation)
			assert.Len(t, rig.rec.all(), tt.wantSubmits)
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantFlags, status.Flags)
			assert.Equal(t, tt.wantReady, status.Ready)
			assert.Empty(t, status.Invalid)

			if n := len(rig.rec.all()); n > 0 {
				assert.Equal(t, tt.wantGeneration, rig.rec.all()[n-1].Generation)
			}
		})
	}
}

func TestConsumer_Handle_Content(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne))

	got := rig.rec.all()
	require.Len(t, got, 1)

	kinds := map[string]int{}
	for _, obj := range got[0].Objects {
		kinds[obj.Kind]++
		assert.NotEmpty(t, obj.Bytes)
		assert.NotEmpty(t, obj.Checksum)
	}

	assert.Equal(t, map[string]int{"flags": 1, "flagSets": 1}, kinds)
	assert.Equal(t, uint64(1), got[0].Revision)
}

func TestConsumer_Handle_Unreadable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantReasonPart string
		events         []flagsource.Event
		wantFlagSets   int
		wantGeneration uint64
		wantKept       bool
	}{
		{
			name: "a file that was never good is invalid",
			events: []flagsource.Event{
				unreadable("flags src/flags/a.yaml: the object does not exist"),
				pass(setOne),
			},
			wantFlagSets:   0,
			wantReasonPart: "the object does not exist",
			wantGeneration: 1,
		},
		{
			name: "a good file that becomes unreadable keeps its last good version",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				unreadable("the store refuses the object"), pass(setOne),
			},
			wantKept: true, wantFlagSets: 1, wantReasonPart: "the store refuses", wantGeneration: 1,
		},
		{
			name: "a good file that becomes invalid keeps its last good version",
			events: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				setEvent(setOne, setNoName, map[string]string{fileA: invalidFlagFile}), pass(setOne),
			},
			wantKept: true, wantFlagSets: 1, wantReasonPart: "not a valid document", wantGeneration: 1,
		},
		{
			name: "a flag set file that cannot be decoded is invalid",
			events: []flagsource.Event{
				{Kind: flagsource.KindSet, Set: ref(setOne), Marker: "m", Bytes: []byte("nope: [")}, pass(setOne),
			},
			wantFlagSets: 0, wantReasonPart: "not a flag set file", wantGeneration: 1,
		},
		{
			name: "a bad flag set name is invalid",
			events: []flagsource.Event{
				setEvent(
					setOne,
					"name: BAD NAME\nflags:\n  - {key: flags/a.yaml}\n",
					map[string]string{fileA: flagFile(1)},
				),
				pass(setOne),
			},
			wantFlagSets: 0, wantReasonPart: "does not match", wantGeneration: 1,
		},
		{
			name: "a good file recovers after it was unreadable",
			events: []flagsource.Event{
				unreadable("the store refuses the object"), pass(setOne),
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
			},
			wantFlagSets: 1, wantGeneration: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantGeneration, status.Generation)

			if tt.wantReasonPart == "" {
				assert.Empty(t, status.Invalid)

				return
			}

			prob := invalid(t, &status, setOne)
			assert.Contains(t, prob.Reason, tt.wantReasonPart)
			assert.Equal(t, tt.wantKept, prob.KeptPrevious)
		})
	}
}

func TestConsumer_Handle_Claims(t *testing.T) {
	t.Parallel()

	const (
		named   = "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/a.yaml}\n"
		evil    = "name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/b.yaml}\n"
		sameKey = "name: thief\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
		byKey   = "which comes first by its object key"
	)

	files := map[string]string{fileA: flagFile(1)}
	filesB := map[string]string{fileB: flagFile(2)}

	tests := []struct {
		wantInvalid  map[string]string
		name         string
		wantNotInMsg string
		events       []flagsource.Event
		wantServed   int
	}{
		{
			name: "two files claim one name at the start: the smaller object key wins",
			events: []flagsource.Event{
				setEvent(setOne, named, files), setEvent(setTwo, evil, filesB), pass(setOne, setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "is claimed by src/flagsets/one.yaml, " + byKey},
		},
		{
			name: "the order of the events decides nothing",
			events: []flagsource.Event{
				setEvent(setTwo, evil, filesB), setEvent(setOne, named, files), pass(setTwo, setOne),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "is claimed by src/flagsets/one.yaml, " + byKey},
		},
		{
			name: "two files claim one API key at the start: the smaller object key wins",
			events: []flagsource.Event{
				setEvent(setOne, named, files), setEvent(setTwo, sameKey, filesB), pass(setOne, setTwo),
			},
			wantServed:   1,
			wantInvalid:  map[string]string{setTwo: "the API key"},
			wantNotInMsg: "real-key",
		},
		{
			name: "the holder with the smaller key keeps the name against a later claimant",
			events: []flagsource.Event{
				setEvent(setOne, named, files), pass(setOne),
				setEvent(setTwo, evil, filesB), pass(setOne, setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "is claimed by src/flagsets/one.yaml"},
		},
		{
			name: "a file with a smaller key takes the API key from the file that served it",
			events: []flagsource.Event{
				setEvent(setTwo, sameKey, filesB), pass(setTwo),
				setEvent(setOne, named, files), pass(setOne, setTwo),
			},
			wantServed:   1,
			wantInvalid:  map[string]string{setTwo: "the API key"},
			wantNotInMsg: "real-key",
		},
		{
			name: "the same flag key in two public flag sets: the smaller object key wins",
			events: []flagsource.Event{
				setEvent(
					setOne, "name: one\npublic: true\nflags:\n  - {key: flags/a.yaml}\n", files,
				), pass(setOne),
				setEvent(
					setTwo, "name: two\npublic: true\nflags:\n  - {key: flags/a.yaml}\n", files,
				), pass(setOne, setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "public flag sets"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantServed, status.FlagSets)
			assert.Len(t, status.Invalid, len(tt.wantInvalid))

			for key, part := range tt.wantInvalid {
				prob := invalid(t, &status, key)
				assert.Contains(t, prob.Reason, part)

				if tt.wantNotInMsg != "" {
					assert.NotContains(t, prob.Reason, tt.wantNotInMsg)
				}
			}
		})
	}
}

// A claim is decided by order alone, never by who had it or when: a flag set file that is gone leaves its claims to
// whoever claims them, and the file that comes first (the earlier source, then the smaller object key) has them.
func TestConsumer_Handle_ClaimsFollowOrderAlone(t *testing.T) {
	t.Parallel()

	const (
		named   = "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/a.yaml}\n"
		other   = "flagsets/other.yaml"
		later   = "flagsets/zeta.yaml"
		keyOnly = "name: thief\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
	)

	files := map[string]string{fileA: flagFile(1)}
	start := []flagsource.Event{setEvent(setProd, named, files), pass(setProd)}

	tests := []struct {
		wantInvalid map[string]string
		name        string
		prepare     []flagsource.Event
		events      []flagsource.Event
		wantServed  int
	}{
		{
			name:       "a renamed file serves at once: nothing else claims its claims",
			events:     []flagsource.Event{gone(setProd), setEvent(setNew, named, files), pass(setNew)},
			wantServed: 1,
		},
		{
			name: "two new files claim the name when the holder is gone: the smaller key wins",
			events: []flagsource.Event{
				gone(setProd), setEvent(setNew, named, files), setEvent(other, named, files), pass(setNew, other),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setNew: "is claimed by src/" + other},
		},
		{
			name: "a rival that existed before takes the claims of a holder that is gone, at once",
			prepare: []flagsource.Event{
				setEvent(later, "name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/a.yaml}\n", files),
			},
			events:     []flagsource.Event{gone(setProd), pass(later)},
			wantServed: 1,
		},
		{
			name:       "the same file put back gets its claims at once",
			events:     []flagsource.Event{gone(setProd), pass(), setEvent(setProd, named, files), pass(setProd)},
			wantServed: 1,
		},
		{
			name: "another file takes the API key of a holder that is gone",
			events: []flagsource.Event{
				gone(setProd), setEvent(other, keyOnly, map[string]string{fileB: flagFile(2)}), pass(other),
			},
			wantServed: 1,
		},
		{
			name: "a rival with a later key does not take them from the holder that is there",
			prepare: []flagsource.Event{
				setEvent(later, "name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/a.yaml}\n", files),
			},
			events:      []flagsource.Event{pass(setProd, later)},
			wantServed:  1,
			wantInvalid: map[string]string{later: "is claimed by src/" + setProd},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(start...)

			if len(tt.prepare) > 0 {
				rig.feed(tt.prepare...)
				rig.feed(pass(setProd, later))
			}

			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantServed, status.FlagSets)
			assert.Len(t, status.Invalid, len(tt.wantInvalid))

			for key, part := range tt.wantInvalid {
				assert.Contains(t, invalid(t, &status, key).Reason, part)
			}
		})
	}
}

func TestConsumer_Ready(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	select {
	case <-rig.cons.Ready():
		require.Fail(t, "ready before the first pass")
	default:
	}

	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}))

	select {
	case <-rig.cons.Ready():
		require.Fail(t, "ready before the end of the pass")
	default:
	}

	rig.feed(pass(setOne))

	select {
	case <-rig.cons.Ready():
	default:
		require.Fail(t, "not ready after the first pass")
	}
}

func (f *fakeSource) Run(ctx context.Context, out chan<- flagsource.Event) error {
	defer close(f.stopped)

	for i := range f.script {
		select {
		case out <- f.script[i]:
		case <-ctx.Done():
			return nil
		}
	}

	<-ctx.Done()

	return nil
}

func TestConsumer_Run_FakeSource(t *testing.T) {
	t.Parallel()

	// the bubble ends every goroutine the test starts before it returns, and synctest.Wait returns only when each of
	// them is blocked: the generation is read after the whole script went through the consumer, with no time budget
	synctest.Test(t, func(t *testing.T) {
		rig := newRig(t)
		src := &fakeSource{
			stopped: make(chan struct{}),
			script: []flagsource.Event{
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
				setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}), pass(setOne),
			},
		}

		// an unbuffered channel: the source blocks until the consumer takes each event, and none is dropped
		events := make(chan flagsource.Event)
		ctx, cancel := context.WithCancel(t.Context())

		done := make(chan error, 1)
		go func() { done <- rig.cons.Run(ctx, events) }()

		srcDone := make(chan error, 1)
		go func() { srcDone <- src.Run(ctx, events) }()

		synctest.Wait()
		assert.EqualValues(t, 2, rig.cons.Status().Generation)

		cancel()

		require.NoError(t, <-done)
		require.NoError(t, <-srcDone)
		<-src.stopped
		assert.Len(t, rig.rec.all(), 2)
	})
}

func TestConsumer_Run_StopsOnClosedChannelAndMidEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		stop func(cancel context.CancelFunc, events chan flagsource.Event)
		name string
	}{
		{
			name: "the channel is closed",
			stop: func(_ context.CancelFunc, events chan flagsource.Event) { close(events) },
		},
		{name: "the context ends", stop: func(cancel context.CancelFunc, _ chan flagsource.Event) { cancel() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			events := make(chan flagsource.Event)
			ctx, cancel := context.WithCancel(t.Context())

			defer cancel()

			done := make(chan error, 1)
			go func() { done <- rig.cons.Run(ctx, events) }()

			// an event that is half of a pass is in: stopping now loses nothing but the pass that did not end
			events <- setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})

			tt.stop(cancel, events)

			require.NoError(t, <-done)
			assert.Empty(t, rig.rec.all())
			assert.False(t, rig.cons.Status().Ready)
		})
	}
}

// manyFlags is a flag file of count flags; the flag named changed gets the value 2.
func manyFlags(count int, changed string) string {
	var text strings.Builder

	for i := range count {
		name := fmt.Sprintf("flag%03d", i)

		value := 1
		if name == changed {
			value = 2
		}

		fmt.Fprintf(&text, "%s:\n  variations: {v: %d, w: 0}\n  defaultRule: {variation: v}\n", name, value)
	}

	return text.String()
}

// Two passes of the flag data through the builder of the runtime: a pass in which one flag of a flag file changed
// reuses the other flags of the file. The flag file is a new object (its name holds its checksum), so the builder finds
// the object it replaces by the origin that the flag data sets: the place the file is read from.
func TestConsumer_FlagsReused(t *testing.T) {
	t.Parallel()

	const count = 200

	tests := []struct {
		set    func(files map[string]string) flagsource.Event
		passOf func() flagsource.Event
		name   string
	}{
		{
			name: "a flag set file",
			set: func(files map[string]string) flagsource.Event {
				return setEvent(setOne, setNoName, files)
			},
			passOf: func() flagsource.Event { return pass(setOne) },
		},
		{
			name:   "the flags section of the bootstrap file",
			set:    bootstrapSetOf,
			passOf: func() flagsource.Event { return passWithBootstrap() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)

			svc := flagdef.NewService()
			t.Cleanup(svc.Close)

			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})

			rig.feed(tt.set(map[string]string{fileA: manyFlags(count, "")}), tt.passOf())

			contents := rig.rec.all()
			require.Len(t, contents, 1)

			first, err := builder.Build(t.Context(), contents[0])
			require.NoError(t, err)
			builder.Commit(first)
			assert.Zero(t, first.Stats.FlagsReused, "a first build reuses nothing")
			assert.Equal(t, count, first.Stats.ChecksReused, "every flag was checked by the validation only")

			rig.feed(tt.set(map[string]string{fileA: manyFlags(count, "flag007")}), tt.passOf())

			contents = rig.rec.all()
			require.Len(t, contents, 2)

			second, err := builder.Build(t.Context(), contents[1])
			require.NoError(t, err)

			assert.Equal(t, count-1, second.Stats.FlagsReused, "the flags of the file that did not change")
			assert.Equal(t, 1, second.Stats.ChecksReused, "the one flag that changed was checked once")
		})
	}
}

// The origin of every object that the flag data hands over is the hash of its connection and key, and the same file in
// two generations has the same origin although its object has another name.
func TestConsumer_ObjectOrigins(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne))
	rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}), pass(setOne))

	contents := rig.rec.all()
	require.Len(t, contents, 2)

	origins := func(content *flagruntime.Content) []uint64 {
		var out []uint64

		for _, obj := range content.Objects {
			if obj.Kind == flagruntime.KindFlags {
				out = append(out, obj.Origin)
			}
		}

		return out
	}

	assert.Equal(t, []uint64{flagruntime.OriginOf(connSrc, fileA)}, origins(contents[0]))
	assert.Equal(t, origins(contents[0]), origins(contents[1]))
	assert.NotZero(t, flagruntime.OriginOf("", ""))
}

func at(hours int) time.Time { return time.Date(2025, 1, 1, hours, 0, 0, 0, time.UTC) }

// lastContent is the content that the consumer handed to the pipeline last.
func lastContent(t *testing.T, rec *recorder) *flagruntime.Content {
	t.Helper()

	all := rec.all()
	require.NotEmpty(t, all)

	return all[len(all)-1]
}

// dateOfSet is the date of the flag set of the content: the modification time of its document.
func dateOfSet(t *testing.T, content *flagruntime.Content) time.Time {
	t.Helper()

	for name := range content.Objects {
		if obj := content.Objects[name]; obj.Kind == flagspec.KindFlagSets {
			return obj.Modified
		}
	}

	require.FailNow(t, "no flag set in the content")

	return time.Time{}
}

// The date of a flag set is a function of the store and nothing else: a replica that ran through rewrites of the same
// bytes and through changes of a flag file outside the prefix of the source says what a replica that starts now says,
// whatever their clocks are.
func TestConsumer_DateIsTheSameOnEveryReplica(t *testing.T) {
	t.Parallel()

	store := newChainStore(nil)
	store.putAt(dateSet, dateBody, at(1))
	store.putAt(dateFlag, flagFile(1), at(1))

	long := newChain(t, store, nil)
	require.NoError(t, long.pass(t))
	assert.Equal(t, at(1), dateOfSet(t, lastContent(t, long.rec)))

	// the same bytes written again, the set file and the flag file: the date moves, the generation does not
	store.putAt(dateSet, dateBody, at(2))
	store.putAt(dateFlag, flagFile(1), at(2))
	long.clk.Advance(time.Hour)
	require.NoError(t, long.pass(t))

	status := long.cons.Status()
	assert.Equal(t, uint64(1), status.Generation, "no new generation")
	assert.Equal(t, at(2), dateOfSet(t, lastContent(t, long.rec)))

	// the flag file alone (it is outside the prefix of the source) is written again with the same bytes
	store.putAt(dateFlag, flagFile(1), at(3))
	long.clk.Advance(time.Hour)
	require.NoError(t, long.pass(t))

	assert.Equal(t, uint64(1), long.cons.Status().Generation)
	assert.Equal(t, at(3), dateOfSet(t, lastContent(t, long.rec)))

	// the flag file alone changes
	store.putAt(dateFlag, flagFile(2), at(4))
	long.clk.Advance(time.Hour)
	require.NoError(t, long.pass(t))

	assert.Equal(t, uint64(2), long.cons.Status().Generation)
	assert.Equal(t, at(4), dateOfSet(t, lastContent(t, long.rec)))

	// a replica that starts now, on another clock
	fresh := newChain(t, store, nil)
	fresh.clk.Advance(72 * time.Hour)
	require.NoError(t, fresh.pass(t))

	want, got := lastContent(t, long.rec), lastContent(t, fresh.rec)
	require.Len(t, got.Objects, len(want.Objects))

	for name, obj := range want.Objects {
		other, ok := got.Objects[name]
		require.True(t, ok, name)
		assert.Equal(t, obj.Checksum, other.Checksum, name)
		assert.Equal(t, obj.Bytes, other.Bytes, name)
		assert.True(t, obj.Modified.Equal(other.Modified), "%s: %v and %v", name, obj.Modified, other.Modified)
	}

	assert.Equal(t, long.cons.Status().ContentChecksum, fresh.cons.Status().ContentChecksum)
}

// A date does not have to grow: the newest file of a flag set can be removed, and the date is the one of what is
// served.
func TestConsumer_DateCanMoveBack(t *testing.T) {
	t.Parallel()

	store := newChainStore(nil)
	store.putAt(dateSet, "apiKeys: [key-t]\nflags:\n  - {prefix: flags/}\n", at(1))
	store.putAt("flags/a.yaml", flagFile(1), at(2))
	store.putAt("flags/b.yaml", flagFile(2), at(5))

	chain := newChain(t, store, nil)
	require.NoError(t, chain.pass(t))
	assert.Equal(t, at(5), dateOfSet(t, lastContent(t, chain.rec)))

	store.remove("flags/b.yaml")
	require.NoError(t, chain.pass(t))
	assert.Equal(t, at(2), dateOfSet(t, lastContent(t, chain.rec)), "the date of what is served now")
}

func twoSetBody(apiKey, flagKey string) string {
	return "apiKeys: [" + apiKey + "]\nflags:\n  - {key: flags/" + flagKey + ".yaml}\n"
}

// TestConsumer_Handle_AProblemStaysInItsFlagSet: whatever goes wrong with flag set A after it served, flag set B of the
// same source takes a change in the same pass, the generation moves for the content of B only, and the relay stays
// ready.
func TestConsumer_Handle_AProblemStaysInItsFlagSet(t *testing.T) {
	t.Parallel()

	const setFileA, setFileB = "sets/a.yaml", "sets/b.yaml"

	aBytes := []byte(twoSetBody("ka", "a"))

	tests := []struct {
		name  string
		event flagsource.Event
	}{
		{
			name: "the flag set file cannot be read now, after it was read once",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonUnavailable,
				Detail: textDown,
			},
		},
		{
			name:  "the flag set file is not a flag set file",
			event: setEvent(setFileA, "not: [a flag set", nil),
		},
		{
			name: "a flag file is missing",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonNotFound,
				Detail: detailGone,
				Bytes:  aBytes,
			},
		},
		{
			name:  "a flag file is invalid",
			event: setEvent(setFileA, string(aBytes), map[string]string{fileA: "not: [a flag"}),
		},
		{
			name: "a flag file is on a connection that is down",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonUnavailable,
				Detail: textDown,
				Bytes:  aBytes,
			},
		},
		{
			name: "the flag set file is over its own limits",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonUnresolved,
				Detail: "too many",
				Bytes:  aBytes,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(
				setEvent(setFileA, string(aBytes), map[string]string{fileA: flagFile(1)}),
				setEvent(setFileB, twoSetBody("kb", "b"), map[string]string{fileB: flagFile(2)}),
				pass(setFileA, setFileB),
			)

			before := rig.cons.Status()
			require.True(t, before.Ready)
			require.Equal(t, 2, before.FlagSets)

			rig.feed(
				tt.event,
				setEvent(setFileB, twoSetBody("kb", "b"), map[string]string{fileB: flagFile(9)}),
				pass(setFileA, setFileB),
			)

			after := rig.cons.Status()
			assert.True(t, after.Ready)
			assert.Equal(t, before.Generation+1, after.Generation, "one generation, for B")
			assert.Equal(t, 2, after.FlagSets, "A keeps serving its last good version")

			last := rig.rec.all()[len(rig.rec.all())-1]
			served := make([]string, 0, len(last.Objects))

			for _, obj := range last.Objects {
				served = append(served, string(obj.Bytes))
			}

			joined := strings.Join(served, "\x00")
			assert.Contains(t, joined, flagFile(9), "B took its change")
			assert.Contains(t, joined, flagFile(1), "A is as it was")
			assert.NotContains(t, joined, flagFile(2), "the old content of B is gone")
			assert.NotContains(t, joined, flagFile(7), "the file that lost a claim is not served")
		})
	}
}

// downScope is the source that is down in these tests.
func downScope() flagsource.Scope {
	return flagsource.Scope{Connection: "bucket-down", Prefix: dirSets}
}

// passWaiting is the end of a pass in which the source of downScope has not ended its first look.
func passWaiting(keys ...string) flagsource.Event {
	event := pass(keys...)
	event.Waiting = []flagsource.Scope{downScope()}
	event.Incomplete = []flagsource.Incomplete{
		{Scope: downScope(), Reason: flagsource.ReasonUnavailable, Detail: "the first look at the place has not ended"},
	}

	return event
}

// deadlineIn is the start deadline after the timeout; no timeout is no deadline.
func deadlineIn(timeout time.Duration) time.Time {
	if timeout <= 0 {
		return time.Time{}
	}

	//idioms:allow wallclock: returns real runtime deadline matching timer
	return time.Now().Add(timeout)
}

func newBoundRig(t *testing.T, timeout time.Duration) (*rig, *bytes.Buffer) {
	t.Helper()

	rec := &recorder{}
	clk := newFakeClock()
	logs := &bytes.Buffer{}

	out := &rig{rec: rec, clk: clk}
	out.cons = flagdata.New(&flagdata.Config{
		Applier:       rec,
		Now:           clk.Now,
		StartDeadline: deadlineIn(timeout),
		Expected:      []flagsource.Scope{downScope()},
		Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
		OnStartFailed: func(_ context.Context, err error) {
			out.startFailed.Add(1)
			out.startErr.Store(&err)
		},
	})

	return out, logs
}

// A flag set is served as soon as its own source has loaded; the first pull is complete when every source reported
// once, a failure counts, and a source that has not reported is named as waiting.
func TestConsumer_Handle_FirstPull(t *testing.T) {
	t.Parallel()

	one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
	failed := pass(setOne)
	failed.Incomplete = []flagsource.Incomplete{
		{Scope: downScope(), Reason: flagsource.ReasonUnavailable, Detail: textDown},
	}

	tests := []struct {
		name            string
		events          []flagsource.Event
		wantWaiting     []string
		wantIncomplete  int
		wantFlagSets    int
		wantReady       bool
		wantReadyClosed bool
	}{
		{
			name:   "one source answers, the other has not: served, not ready, the other is named",
			events: []flagsource.Event{one, passWaiting(setOne)}, wantWaiting: []string{downScope().String()},
			wantIncomplete: 1, wantFlagSets: 1,
		},
		{
			name: "every source answers: ready", events: []flagsource.Event{one, pass(setOne)},
			wantFlagSets: 1, wantReady: true, wantReadyClosed: true,
		},
		{
			name:   "a source that failed its first look has not been read: served, not ready, named as a problem",
			events: []flagsource.Event{one, failed}, wantIncomplete: 1, wantFlagSets: 1,
		},
		{
			name: "a source with no files has reported: ready, nothing served", events: []flagsource.Event{pass()},
			wantReady: true, wantReadyClosed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, _ := newBoundRig(t, 0)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantReady, status.Ready)
			assert.Equal(t, tt.wantWaiting, status.Waiting)
			assert.Len(t, status.Incomplete, tt.wantIncomplete)
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.False(t, status.StartTimedOut)

			select {
			case <-rig.cons.Ready():
				assert.True(t, tt.wantReadyClosed)
			default:
				assert.False(t, tt.wantReadyClosed)
			}
		})
	}
}

// A source that has not reported keeps ready from being true until it does or the start bound passes. The bound is a
// deadline of the context of Run, so the test runs on the fake clock of a synctest bubble.
func TestConsumer_Run_StartBound(t *testing.T) {
	t.Parallel()

	const bound = time.Minute

	one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})

	tests := []struct {
		name            string
		timeout         time.Duration
		advance         time.Duration
		answer          bool
		wantReady       bool
		wantTimedOut    bool
		wantFailed      int32
		wantTimeoutLogs int
		wantFlagSets    int
		wantIncomplete  int
	}{
		{name: "before the bound", timeout: bound, advance: bound - time.Second, wantFlagSets: 1, wantIncomplete: 1},
		{
			name:            "the bound passes: not ready, the start fails, the source stays a problem",
			timeout:         bound,
			advance:         bound,
			wantTimedOut:    true,
			wantFailed:      1,
			wantTimeoutLogs: 1,
			wantFlagSets:    1,
			wantIncomplete:  1,
		},
		{
			name: "the source answers before the bound: ready at once, nothing waits for the bound", timeout: bound,
			answer: true, wantReady: true, wantFlagSets: 1,
		},
		{name: "no bound: waits for ever", advance: 1000 * time.Hour, wantFlagSets: 1, wantIncomplete: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				rig, logs := newBoundRig(t, tt.timeout)
				ctx, cancel := context.WithCancel(t.Context())
				events := make(chan flagsource.Event)
				done := make(chan error, 1)

				go func() { done <- rig.cons.Run(ctx, events) }()

				events <- one

				events <- passWaiting(setOne)

				synctest.Wait()

				assert.False(t, rig.cons.Status().Ready, "the first look is inside every bound")

				if tt.answer {
					events <- pass(setOne)
				}

				time.Sleep(tt.advance)
				synctest.Wait()

				status := rig.cons.Status()
				assert.Equal(t, tt.wantReady, status.Ready)
				assert.Equal(t, tt.wantTimedOut, status.StartTimedOut)
				assert.Equal(t, tt.wantFailed, rig.startFailed.Load(), "the owner is told once that the start failed")
				assert.Equal(t, tt.wantFlagSets, status.FlagSets)
				assert.Len(t, status.Incomplete, tt.wantIncomplete)
				assert.Equal(t, tt.wantTimeoutLogs, strings.Count(logs.String(), "the start timeout is over"))

				if tt.wantTimedOut {
					// the source answers later: its flag sets appear and the problem clears, with no restart
					events <- pass(setOne)

					synctest.Wait()

					status = rig.cons.Status()
					assert.True(t, status.Ready)
					assert.True(t, status.StartTimedOut, "sticky: the start deadline passed in this process")
					assert.Empty(t, status.Incomplete)
					assert.Empty(t, status.Waiting)
				}

				cancel()
				require.NoError(t, <-done)
			})
		})
	}
}

// When no look ends at all the bound makes the start fail: an empty generation is applied, the relay is not ready, and
// every expected source is named as a problem.
func TestConsumer_Run_StartBoundWithNoLook(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rig, _ := newBoundRig(t, time.Minute)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- rig.cons.Run(ctx, make(chan flagsource.Event)) }()

		time.Sleep(time.Minute)
		synctest.Wait()

		status := rig.cons.Status()
		assert.False(t, status.Ready)
		assert.True(t, status.StartTimedOut)
		assert.Equal(t, int32(1), rig.startFailed.Load())
		require.NotNil(t, rig.startErr.Load())
		require.ErrorContains(t, *rig.startErr.Load(), downScope().String())
		assert.Equal(t, 0, status.FlagSets)
		assert.Equal(t, uint64(1), status.Generation)
		require.Len(t, status.Incomplete, 1)
		assert.Equal(t, downScope().String(), status.Incomplete[0].Source)

		cancel()
		require.NoError(t, <-done)
	})
}

// Cancelling the run during the wait ends it cleanly: the bubble fails the test for a goroutine that is left.
func TestConsumer_Run_CancelDuringTheWait(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		rig, _ := newBoundRig(t, time.Hour)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- rig.cons.Run(ctx, make(chan flagsource.Event)) }()

		synctest.Wait()
		cancel()
		require.NoError(t, <-done)
		assert.False(t, rig.cons.Status().Ready)
	})
}

// A run whose context is cancelled is no start bound: the consumer does not become ready on the way out.
func TestConsumer_Run_CancelledContextIsNoStartBound(t *testing.T) {
	t.Parallel()

	for range 20 {
		synctest.Test(t, func(t *testing.T) {
			rig, _ := newBoundRig(t, time.Nanosecond)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			require.NoError(t, rig.cons.Run(ctx, make(chan flagsource.Event)))
			assert.False(t, rig.cons.Status().Ready)
			assert.Empty(t, rig.rec.all())
		})
	}
}

// The flag files of a flag set load on their own: when one of them is broken, the new content of the others is applied
// and the broken one keeps serving its last good content; the problem is shown in the status as that file's, and when
// the file is repaired its new content is applied.
func TestConsumer_Handle_OneBrokenFileOfSeveral(t *testing.T) {
	t.Parallel()

	const twoFiles = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"

	brokenA := connSrc + "/" + setOne + " / flags " + connSrc + "/" + fileA

	rig := newRig(t)

	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: flagFile(1), fileB: flagFile(1)}), pass(setOne),
	)
	require.Equal(t, uint64(1), rig.cons.Status().Generation)

	// the healthy file changes while the other one is broken: the change is applied, the broken file keeps its flags
	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: invalidFlagFile, fileB: flagFile(2)}), pass(setOne),
	)

	status := rig.cons.Status()
	assert.Equal(t, uint64(2), status.Generation, "the change of the healthy file is applied")
	assert.Equal(t, 1, status.FlagSets)

	require.Len(t, status.Invalid, 1)
	assert.Equal(t, brokenA, status.Invalid[0].File)
	assert.True(t, status.Invalid[0].KeptPrevious)
	assert.Contains(t, status.Invalid[0].Reason, "not a valid document")

	// the same state again is the same problem: still one entry, nothing new
	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: invalidFlagFile, fileB: flagFile(2)}), pass(setOne),
	)
	assert.Len(t, rig.cons.Status().Invalid, 1)
	assert.Equal(t, uint64(2), rig.cons.Status().Generation)

	// the file is repaired: its new content is applied
	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: flagFile(3), fileB: flagFile(2)}), pass(setOne),
	)

	status = rig.cons.Status()
	assert.Equal(t, uint64(3), status.Generation)
	assert.Empty(t, status.Invalid)
}

// A file that left the flag set file is not served any more, whatever its last good content was.
func TestConsumer_Handle_RemovedFileLeavesAtOnce(t *testing.T) {
	t.Parallel()

	const (
		twoFiles = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"
		oneFile  = "apiKeys: [key-a]\nflags:\n  - {key: flags/b.yaml}\n"
	)

	rig := newRig(t)

	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: flagFile(1), fileB: flagFile(2)}), pass(setOne),
	)
	require.Len(t, rig.cons.Status().Objects, 3)

	// a is broken (its last good stays), then the flag set file drops it while a is broken
	rig.feed(setEvent(setOne, twoFiles, map[string]string{fileA: invalidFlagFile, fileB: flagFile(2)}), pass(setOne))
	rig.feed(setEvent(setOne, oneFile, map[string]string{fileB: flagFile(2)}), pass(setOne))

	status := rig.cons.Status()
	assert.Len(t, status.Objects, 2, "the flag file of b and the flag set")
	assert.Empty(t, status.Invalid)
}

// A flag set whose file cannot be read now (a store that is down, a missing or unreadable file) is aborted as a whole
// and keeps its last good version, as one broken file does; a flag set of another source is not held back by it: it
// goes on with its new content, in the same generation.
func TestConsumer_Handle_UnreadableFileOfOneFlagSet(t *testing.T) {
	t.Parallel()

	const (
		twoFiles = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"
		other    = "apiKeys: [key-b]\nflags:\n  - {key: flags/c.yaml}\n"
		fileC    = "flags/c.yaml"
	)

	rig := newRig(t)

	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: flagFile(1), fileB: flagFile(1)}),
		setEvent(setTwo, other, map[string]string{fileC: flagFile(1)}),
		pass(setOne, setTwo),
	)
	require.Equal(t, uint64(1), rig.cons.Status().Generation)
	require.Equal(t, 2, rig.cons.Status().FlagSets)

	// the store of the first flag set is down; the second flag set changed
	rig.feed(
		unreadable("the store could not be read now"),
		setEvent(setTwo, other, map[string]string{fileC: flagFile(2)}),
		pass(setOne, setTwo),
	)

	status := rig.cons.Status()
	assert.Equal(t, uint64(2), status.Generation, "the flag set of the other source went on")
	assert.Equal(t, 2, status.FlagSets, "the flag set that cannot be read is still served")
	assert.True(t, invalid(t, &status, setOne).KeptPrevious)
	assert.Len(t, status.Invalid, 1)

	// the store is back
	rig.feed(
		setEvent(setOne, twoFiles, map[string]string{fileA: flagFile(3), fileB: flagFile(3)}),
		setEvent(setTwo, other, map[string]string{fileC: flagFile(2)}),
		pass(setOne, setTwo),
	)

	status = rig.cons.Status()
	assert.Equal(t, uint64(3), status.Generation)
	assert.Empty(t, status.Invalid)
}

// A source that was read once and fails later keeps the relay ready and its flag sets served: only a source that was
// never read keeps the relay out of rotation. The failed place shows as a problem.
func TestConsumer_Handle_LaterFailureKeepsReady(t *testing.T) {
	t.Parallel()

	one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
	later := pass(setOne)
	later.Incomplete = []flagsource.Incomplete{
		{Scope: downScope(), Reason: flagsource.ReasonUnavailable, Detail: textDown},
	}

	rig, _ := newBoundRig(t, 0)
	rig.feed(one, pass(setOne))
	require.True(t, rig.cons.Status().Ready)

	rig.feed(later)

	status := rig.cons.Status()
	assert.True(t, status.Ready, "a source that was read once and fails later stays ready")
	assert.Equal(t, 1, status.FlagSets, "the last good flag set is served")
	assert.Len(t, status.Incomplete, 1)
	assert.Equal(t, int32(0), rig.startFailed.Load())
}
