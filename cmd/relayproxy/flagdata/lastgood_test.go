package flagdata_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	pathA = "sets/a.yaml"
	pathB = "sets/b.yaml"
)

// setBody is a flag set file that names one flag file.
func setBody(name string, keys []string) string {
	return "name: " + name + "\napiKeys: [" + strings.Join(
		keys,
		", ",
	) + "]\nflags:\n  - {key: flags/" + name + ".yaml}\n"
}

// goodSet is a flag set file whose flag file is fine.
func goodSet(rank int, key, name string, keys []string, value int) flagsource.Event {
	event := setEvent(key, setBody(name, keys), map[string]string{"flags/" + name + ".yaml": flagFile(value)})
	event.Rank = rank

	return event
}

// stubSet is a flag set file that was read, whose flag file is missing.
func stubSet(rank int, key, name string, keys []string) flagsource.Event {
	return flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref(key), Rank: rank, Reason: flagsource.ReasonNotFound,
		Detail: "flag file: not-found", Bytes: []byte(setBody(name, keys)),
	}
}

// typoSet is a flag set file that does not parse: it claims nothing.
func typoSet(rank int, key string) flagsource.Event {
	event := setEvent(key, "apiKeys: [k1\n  broken: {\n", nil)
	event.Rank = rank

	return event
}

// keyOwners maps each API key that the last generation serves to the name of the flag set that serves it.
func keyOwners(t *testing.T, rec *recorder) map[string]string {
	t.Helper()

	out := map[string]string{}

	for name, keys := range owners(t, rec) {
		for _, key := range keys {
			out[key] = name
		}
	}

	return out
}

// statusOf is the status of a consumer, by pointer as the helpers take it.
func statusOf(cons *flagdata.Consumer) *flagdata.Status {
	status := cons.Status()

	return &status
}

func invalidFiles(status *flagdata.Status) []string {
	out := make([]string, 0, len(status.Invalid))

	for _, p := range status.Invalid {
		out = append(out, p.File)
	}

	return out
}

// A last good version supplies content, never a claim against a current claimant: a long-running replica and a fresh
// one fed the same store state agree on the owner of every key.
func TestConsumer_LastGoodNeverDecidesOwnership(t *testing.T) {
	t.Parallel()

	reasonA := "claimed by " + connSrc + "/" + pathA

	tests := []struct {
		wantLong    map[string]string
		wantFresh   map[string]string
		name        string
		wantReason  string
		history     [][]flagsource.Event
		final       []flagsource.Event
		wantInvalid []string
	}{
		{
			name: "a later file cannot hold a key that an earlier file claims now",
			history: [][]flagsource.Event{
				{goodSet(1, pathA, "a", []string{"k1"}, 1), goodSet(2, pathB, "b", []string{"k2"}, 2)},
			},
			final: []flagsource.Event{
				stubSet(1, pathA, "a", []string{"k2"}), goodSet(2, pathB, "b", []string{"k2"}, 2),
			},
			wantLong:    map[string]string{"k2": "a"},
			wantFresh:   map[string]string{},
			wantInvalid: []string{connSrc + "/" + pathA, connSrc + "/" + pathB},
			wantReason:  reasonA,
		},
		{
			name: "a key that an earlier file dropped is free at once",
			history: [][]flagsource.Event{
				{goodSet(1, pathA, "a", []string{"k1"}, 1)},
			},
			final: []flagsource.Event{
				stubSet(1, pathA, "a", []string{"k2"}), goodSet(2, pathB, "b", []string{"k1"}, 2),
			},
			wantLong:    map[string]string{"k2": "a", "k1": "b"},
			wantFresh:   map[string]string{"k1": "b"},
			wantInvalid: []string{connSrc + "/" + pathA},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			long, fresh := newRig(t), newRig(t)
			present := []string{pathA, pathB}

			for _, batch := range tt.history {
				long.feed(batch...)
				long.feed(pass(present...))
			}

			long.feed(tt.final...)
			long.feed(pass(present...))
			fresh.feed(tt.final...)
			fresh.feed(pass(present...))

			assert.Equal(t, tt.wantLong, keyOwners(t, long.rec))
			assert.Equal(t, tt.wantFresh, keyOwners(t, fresh.rec))

			for _, rig := range []*rig{long, fresh} {
				status := statusOf(rig.cons)
				assert.ElementsMatch(t, tt.wantInvalid, invalidFiles(status))

				if tt.wantReason != "" {
					assert.Contains(t, invalid(t, status, pathB).Reason, tt.wantReason)
				}
			}
		})
	}
}

// A file whose flag files break after it changed its API keys serves its last good flags under its new keys, and the
// key it dropped is free at once.
func TestConsumer_LastGoodContentGoesUnderTheNewKeys(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	present := []string{pathA, pathB}

	rig.feed(goodSet(1, pathA, "a", []string{"k1"}, 1), pass(present...))
	require.Equal(t, map[string]string{"k1": "a"}, keyOwners(t, rig.rec))

	rig.feed(stubSet(1, pathA, "a", []string{"k7", "k8"}), goodSet(2, pathB, "b", []string{"k1"}, 2), pass(present...))

	assert.Equal(t, map[string][]string{"a": {"k7", "k8"}, "b": {"k1"}}, owners(t, rig.rec))

	problem := invalid(t, statusOf(rig.cons), pathA)
	assert.True(t, problem.KeptPrevious, "the flags of the last good version are served")

	last := rig.rec.all()[len(rig.rec.all())-1]
	flags := 0

	for _, obj := range last.Objects {
		if obj.Kind == controlplane.KindFlags {
			flags++
		}
	}

	assert.Equal(t, 2, flags, "the flags of a and of b are in the generation")
}

// A flag set file with a typo keeps serving its last good version while nobody else claims its keys. When another file
// claims one of them, that file gets it on every replica.
func TestConsumer_TypoKeepsLastGoodUntilClaimed(t *testing.T) {
	t.Parallel()

	long, fresh := newRig(t), newRig(t)
	present := []string{pathA, pathB}

	long.feed(goodSet(1, pathA, "a", []string{"k1"}, 1), pass(present...))
	long.feed(typoSet(1, pathA), pass(present...))

	assert.Equal(t, map[string]string{"k1": "a"}, keyOwners(t, long.rec), "the typo does not take the flag set down")
	assert.True(t, invalid(t, statusOf(long.cons), pathA).KeptPrevious)

	// a later file claims the key of the file with the typo
	final := []flagsource.Event{typoSet(1, pathA), goodSet(2, pathB, "b", []string{"k1"}, 2)}

	long.feed(final...)
	long.feed(pass(present...))
	fresh.feed(final...)
	fresh.feed(pass(present...))

	want := map[string]string{"k1": "b"}
	assert.Equal(t, want, keyOwners(t, long.rec))
	assert.Equal(t, want, keyOwners(t, fresh.rec))
	assert.Contains(t, invalid(t, statusOf(long.cons), pathA).Reason, "claimed by "+connSrc+"/"+pathB)
	assert.False(t, invalid(t, statusOf(long.cons), pathA).KeptPrevious)
}

// state of one flag set file in a random history.
type fileState int

const (
	stateGood fileState = iota
	stateStub
	stateTypo
	stateGone
	stateCount
)

// prng is a small generator, so a history is the same on every run.
type prng uint64

func (p *prng) next(bound int) int {
	*p = *p*6364136223846793005 + 1442695040888963407

	return int(uint32(*p>>33)) % bound
}

type fileSpec struct {
	key   string
	name  string
	keys  []string
	rank  int
	state fileState
}

func (f *fileSpec) event(value int) flagsource.Event {
	switch f.state {
	case stateStub:
		return stubSet(f.rank, f.key, f.name, f.keys)
	case stateTypo:
		return typoSet(f.rank, f.key)
	case stateGone:
		return gone(f.key)
	case stateGood, stateCount:
		return goodSet(f.rank, f.key, f.name, f.keys, value)
	}

	return goodSet(f.rank, f.key, f.name, f.keys, value)
}

func randomState(rnd *prng, spec *fileSpec) {
	spec.state = fileState(rnd.next(int(stateCount)))
	spec.keys = []string{fmt.Sprintf("k%d", rnd.next(4))}

	if rnd.next(2) == 0 {
		spec.keys = append(spec.keys, fmt.Sprintf("k%d", rnd.next(4)))
	}
}

// For random histories that end in the same store state, a long-running replica and a fresh one give each API key to
// the same flag set wherever both serve it, and no key goes to two flag sets. They differ only where the long-running
// replica still serves the last good version of a file that is not readable now (a flag set file with a typo).
func TestConsumer_RandomHistoriesAgreeOnOwners(t *testing.T) {
	t.Parallel()

	for seed := range 60 {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()

			rnd := prng(seed*7919 + 1)
			specs := []*fileSpec{
				{key: "sets/f0.yaml", name: "f0", rank: 1}, {key: "sets/f1.yaml", name: "f1", rank: 1},
				{key: "sets/f2.yaml", name: "f2", rank: 2}, {key: "sets/f3.yaml", name: "f3", rank: 2},
			}
			present := func() []string {
				var out []string

				for _, spec := range specs {
					if spec.state != stateGone {
						out = append(out, spec.key)
					}
				}

				return out
			}

			long := newRig(t)

			for step := range 25 {
				spec := specs[rnd.next(len(specs))]
				randomState(&rnd, spec)
				long.feed(spec.event(step), pass(present()...))
			}

			// the final state: the same events on both replicas
			fresh := newRig(t)

			for _, spec := range specs {
				if rnd.next(3) == 0 {
					randomState(&rnd, spec)
				}

				long.feed(spec.event(100))
				fresh.feed(spec.event(100))
			}

			long.feed(pass(present()...))
			fresh.feed(pass(present()...))

			longOwners, freshOwners := keyOwners(t, long.rec), keyOwners(t, fresh.rec)
			byName := map[string]*fileSpec{}

			for _, spec := range specs {
				byName[spec.name] = spec
			}

			for key, owner := range freshOwners {
				assert.Equal(t, owner, longOwners[key], "the owner of %s", key)
			}

			for key, owner := range longOwners {
				if _, ok := freshOwners[key]; !ok {
					state := byName[owner].state
					assert.Contains(
						t,
						[]fileState{stateStub, stateTypo},
						state,
						"%s is served by %s only here",
						key,
						owner,
					)
				}
			}
		})
	}
}
