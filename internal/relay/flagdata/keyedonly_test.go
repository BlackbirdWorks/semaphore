package flagdata_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// keyedOnly is, for the body of each flags and segments object of the last generation, whether it is marked as listed
// by flag sets with API keys only.
func keyedOnly(t *testing.T, rec *recorder) (map[string]bool, []string) {
	t.Helper()

	all := rec.all()
	require.NotEmpty(t, all)

	out := map[string]bool{}

	var shared []string

	objects := all[len(all)-1].Objects
	for name := range objects {
		if obj := objects[name]; obj.Kind != flagspec.KindFlagSets {
			out[string(obj.Bytes)] = obj.KeyedOnly

			if obj.KeyedToo {
				shared = append(shared, string(obj.Bytes))
			}
		}
	}

	return out, shared
}

// The objects that the engine gets are marked as keyed only when no public flag set lists them, in a live pass and in
// a restore from the cache directory: the engine lets no such mark's content carry over to an object without it.
func TestConsumer_KeyedOnly(t *testing.T) {
	t.Parallel()

	const (
		other = "name: two\npublic: true\n"
	)

	keyed := withSegments(new(oneFile(keyedBody(namedSeg))), segKeyed)
	public := withSegments(new(oneFile(publicBody(namedSeg))), segKeyed)
	// a public flag set that lists the segments file of the keyed one
	sharing := withSegments(new(setEvent(setTwo, other+"flags:\n  - {key: "+fileB+"}\nsegments:\n  - {key: "+
		fileSeg+"}\n", map[string]string{fileB: flagFile(2)})), segKeyed)
	apart := setEvent(setTwo, other+"flags:\n  - {key: "+fileB+"}\n", map[string]string{fileB: flagFile(2)})

	tests := []struct {
		want   map[string]bool
		name   string
		events []flagsource.Event
		// wantShared are the objects that keyed and public flag sets both list
		wantShared []string
	}{
		{
			name: "keyed", events: []flagsource.Event{keyed},
			want: map[string]bool{flagFile(1): true, segKeyed: true},
		},
		{
			name: "public", events: []flagsource.Event{public},
			want: map[string]bool{flagFile(1): false, segKeyed: false},
		},
		{
			name: "an object that a public flag set shares", events: []flagsource.Event{keyed, sharing},
			want:       map[string]bool{flagFile(1): true, flagFile(2): false, segKeyed: false},
			wantShared: []string{segKeyed},
		},
		{
			name: "a public flag set beside the keyed one", events: []flagsource.Event{keyed, apart},
			want: map[string]bool{flagFile(1): true, flagFile(2): false, segKeyed: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var gen *flagdata.Generation

			live := &recorder{}
			cons := flagdata.New(&flagdata.Config{
				Applier: live, Now: newFakeClock().Now,
				OnGeneration: func(got *flagdata.Generation) { gen = got },
			})

			for _, event := range append(tt.events, pass(setOne, setTwo)) {
				cons.Handle(t.Context(), &event)
			}

			marks, shared := keyedOnly(t, live)
			assert.Equal(t, tt.want, marks, "live")
			assert.Equal(t, tt.wantShared, shared)
			require.NotNil(t, gen)

			restored := &recorder{}
			flagdata.New(&flagdata.Config{Applier: restored, Now: newFakeClock().Now}).Seed(restoredOf(gen))

			marks, _ = keyedOnly(t, restored)
			assert.Equal(t, tt.want, marks, "restored")
		})
	}
}

// A definition without keys whose generation is over the limit, and so is not served, loses nothing of what the keyed
// flag set holds.
func TestConsumer_Handle_KeysRemovedInARejectedGeneration(t *testing.T) {
	t.Parallel()

	const (
		names  = "flags:\n  - {key: " + fileA + "}\n  - {key: " + fileB + "}\n  - {key: c.yaml}\n  - {key: d.yaml}\n"
		refuse = "4 objects, the limit is 3"
	)

	keyed := []flagsource.Event{twoFiles(keyedBody(namedTwo)), pass(setOne)}
	public := []flagsource.Event{
		failedFile(publicBody(names), map[string]string{
			fileB: flagFile(2), "c.yaml": flagFile(3), "d.yaml": flagFile(4),
		}),
		pass(setOne),
	}
	keyedAgain := []flagsource.Event{
		failedFile(keyedBody(namedTwo), map[string]string{fileB: flagFile(5)}),
		pass(setOne),
	}

	tests := []struct {
		name string
		// wantError is a part of the reason the last generation was refused, empty when it was built
		wantError string
		events    []flagsource.Event
		want      []string
	}{
		{
			name: "the public generation is refused", events: slices.Concat(keyed, public),
			want: []string{flagFile(1), flagFile(2)}, wantError: refuse,
		},
		{
			name: "the keys come back", events: slices.Concat(keyed, public, keyedAgain),
			want: []string{flagFile(1), flagFile(5)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			cons := flagdata.New(&flagdata.Config{Applier: rec, Now: newFakeClock().Now, MaxObjects: 3})

			for _, event := range tt.events {
				cons.Handle(t.Context(), &event)
			}

			assert.ElementsMatch(t, tt.want, servedContent(rec))

			if tt.wantError == "" {
				assert.Empty(t, cons.Status().LastError)
			} else {
				assert.Contains(t, cons.Status().LastError, tt.wantError)
			}
		})
	}
}
