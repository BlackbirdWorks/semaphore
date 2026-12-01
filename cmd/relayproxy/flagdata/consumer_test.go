package flagdata_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

const (
	reasonNoHolder = "none of them held it before"
	setOne         = "flagsets/one.yaml"
	setTwo         = "flagsets/two.yaml"
	setProd        = "flagsets/prod.yaml"
	setNew         = "flagsets/renamed.yaml"
	fileA          = "flags/a.yaml"
	fileB          = "flags/b.yaml"
)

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
				setEvent(setOne, setNoName, map[string]string{fileA: "not: [valid"}), pass(setOne),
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
			name: "two files claim one name at the start: neither",
			events: []flagsource.Event{
				setEvent(setOne, named, files), setEvent(setTwo, evil, filesB), pass(setOne, setTwo),
			},
			wantServed: 0,
			wantInvalid: map[string]string{
				setOne: "flagsets/one.yaml and src/flagsets/two.yaml", setTwo: reasonNoHolder,
			},
		},
		{
			name: "two files claim one API key at the start: neither",
			events: []flagsource.Event{
				setEvent(setOne, named, files), setEvent(setTwo, sameKey, filesB), pass(setOne, setTwo),
			},
			wantServed:   0,
			wantInvalid:  map[string]string{setOne: "the API key", setTwo: "the API key"},
			wantNotInMsg: "real-key",
		},
		{
			name: "the holder keeps the name against a later claimant",
			events: []flagsource.Event{
				setEvent(setOne, named, files), pass(setOne),
				setEvent(setTwo, evil, filesB), pass(setOne, setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "is already used by src/flagsets/one.yaml"},
		},
		{
			name: "the holder keeps the API key against a later claimant",
			events: []flagsource.Event{
				setEvent(setOne, named, files), pass(setOne),
				setEvent(setTwo, sameKey, filesB), pass(setOne, setTwo),
			},
			wantServed:   1,
			wantInvalid:  map[string]string{setTwo: "is already used by src/flagsets/one.yaml"},
			wantNotInMsg: "real-key",
		},
		{
			name: "the same flag key in two public flag sets: the first holder keeps it",
			events: []flagsource.Event{
				setEvent(setOne, "name: one\nflags:\n  - {key: flags/a.yaml}\n", files), pass(setOne),
				setEvent(setTwo, "name: two\nflags:\n  - {key: flags/a.yaml}\n", files), pass(setOne, setTwo),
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

// A flag set file that is gone or no longer claims a name holds it for the grace period; only the same file gets
// it back
// at once. A file that existed before as an invalid claimant waits; a file that appears in the pass in which the holder
// is gone takes the claim at once (a move), if it is the only one.
func TestConsumer_Handle_GraceAndMove(t *testing.T) {
	t.Parallel()

	const (
		named   = "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/a.yaml}\n"
		other   = "flagsets/other.yaml"
		another = "flagsets/another.yaml"
		keyOnly = "name: thief\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
	)

	files := map[string]string{fileA: flagFile(1)}
	start := []flagsource.Event{setEvent(setProd, named, files), pass(setProd)}

	tests := []struct {
		wantInvalid  map[string]string
		name         string
		prepare      []flagsource.Event
		events       []flagsource.Event
		then         []flagsource.Event
		after        time.Duration
		wantServed   int
		wantGenWhole uint64
	}{
		{
			name:       "a plain rename is a move: the renamed file serves at once",
			events:     []flagsource.Event{gone(setProd), setEvent(setNew, named, files), pass(setNew)},
			wantServed: 1,
		},
		{
			name: "a rename that changes only the key claim is a move of the key too",
			events: []flagsource.Event{
				gone(setProd), setEvent(setNew, named, files), pass(setNew),
			},
			wantServed: 1,
		},
		{
			name: "two new files claim the name in the pass that the holder is gone: neither",
			events: []flagsource.Event{
				gone(setProd),
				setEvent(setNew, named, files),
				setEvent(other, named, files),
				pass(setNew, other),
			},
			wantServed: 0,
			wantInvalid: map[string]string{
				setNew: reasonNoHolder, other: reasonNoHolder,
			},
		},
		{
			name: "a file that existed before as an invalid claimant does not take the name at once",
			prepare: []flagsource.Event{
				setEvent(other, "name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/a.yaml}\n", files),
			},
			events:      []flagsource.Event{gone(setProd), pass(other)},
			wantServed:  0,
			wantInvalid: map[string]string{other: "held for src/flagsets/prod.yaml until"},
		},
		{
			name: "that file gets the name after the grace period",
			prepare: []flagsource.Event{
				setEvent(other, "name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/a.yaml}\n", files),
			},
			events: []flagsource.Event{gone(setProd), pass(other)},
			after:  grace + time.Second,
			then: []flagsource.Event{
				setEvent(
					other,
					"name: prod\napiKeys: [other-key]\nflags:\n  - {key: flags/a.yaml}\n",
					files,
				),
				pass(other),
			},
			wantServed: 1,
		},
		{
			name:        "a renamed file two passes later waits for the period",
			events:      []flagsource.Event{gone(setProd), pass(), setEvent(setNew, named, files), pass(setNew)},
			wantServed:  0,
			wantInvalid: map[string]string{setNew: "held for src/flagsets/prod.yaml until"},
		},
		{
			name:       "the same file put back inside the period gets it at once",
			events:     []flagsource.Event{gone(setProd), pass(), setEvent(setProd, named, files), pass(setProd)},
			wantServed: 1,
		},
		{
			name: "another file takes only the API key of a vanished holder: it moves",
			events: []flagsource.Event{
				gone(setProd),
				setEvent(other, keyOnly, map[string]string{fileB: flagFile(2)}),
				pass(other),
			},
			wantServed: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(start...)

			if len(tt.prepare) > 0 {
				// the file appears while the holder is there: it is an invalid claimant from now on
				rig.feed(tt.prepare...)
				rig.feed(pass(setProd, other))
			}

			rig.feed(tt.events...)

			if tt.after > 0 {
				rig.clk.Advance(tt.after)
				rig.feed(tt.then...)
			}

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

// fakeSource is a change source with no store: it sends the events it is given. It proves that the consumer needs
// nothing from a store, and that another kind of source (a notification, say) can feed it.
type fakeSource struct {
	stopped chan struct{}
	script  []flagsource.Event
	nudged  int
}

var _ flagsource.Source = (*fakeSource)(nil)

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

func (f *fakeSource) Nudge() bool {
	f.nudged++

	return true
}

func (*fakeSource) Refresh(context.Context) error { return nil }

func (*fakeSource) Stats() flagsource.Stats { return flagsource.Stats{} }

func TestConsumer_Run_FakeSource(t *testing.T) {
	t.Parallel()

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

	require.Eventually(t, func() bool { return rig.cons.Status().Generation == 2 }, 5*time.Second, time.Millisecond)

	cancel()

	require.NoError(t, <-done)
	require.NoError(t, <-srcDone)
	<-src.stopped
	assert.Len(t, rig.rec.all(), 2)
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
