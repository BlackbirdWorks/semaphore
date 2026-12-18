package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// seen is what an event says, in a form that two sources can be compared by.
type seen struct {
	Failed int
	Kind   flagsource.Kind
	Reason flagsource.Reason
	Bytes  string
	Marker string
	Files  []string
}

func seenOf(events []flagsource.Event) map[string]seen {
	out := map[string]seen{}

	for i := range events {
		event := &events[i]
		if event.Kind == flagsource.KindPass {
			continue
		}

		files := make([]string, 0, len(event.Files))
		for _, file := range event.Files {
			files = append(files, file.Ref.String()+"="+string(file.Bytes)+"@"+file.Marker)
		}

		out[event.Set.String()] = seen{
			Kind: event.Kind, Reason: event.Reason, Bytes: string(event.Bytes), Marker: event.Marker, Files: files,
			Failed: len(event.Failed),
		}
	}

	return out
}

// A source that keeps the digest and the decoding of what it read says what a source that reads everything again says:
// after every change of the store, each event of the first is the event of the second.
func TestSource_Poll_CachedAnswersEqualFreshAnswers(t *testing.T) {
	t.Parallel()

	const (
		setC   = "apiKeys: [key-c]\nflags:\n  - {key: flags/a.yaml}\n"
		badSet = "apiKeys: [key-b\nflags:\n  - {key: flags/a.yaml}\n"
	)

	steps := []struct {
		name    string
		mutate  func(*memStore)
		changed []string
	}{
		{"the first pass", func(*memStore) {}, []string{setsPrefix + "a.yaml", setsPrefix + "b.yaml"}},
		{"nothing changes", func(*memStore) {}, nil},
		{"a flag file changes to the same size", func(m *memStore) { m.put(fileA, flagFile(2)) },
			[]string{setsPrefix + "a.yaml", setsPrefix + "b.yaml"}},
		{"a flag set file changes to the same size", func(m *memStore) { m.put(setsPrefix+"a.yaml", setC) },
			[]string{setsPrefix + "a.yaml"}},
		{"a flag file is gone", func(m *memStore) { m.remove(fileA) },
			[]string{setsPrefix + "a.yaml", setsPrefix + "b.yaml"}},
		{"the flag file is back", func(m *memStore) { m.put(fileA, flagFile(2)) },
			[]string{setsPrefix + "a.yaml", setsPrefix + "b.yaml"}},
		{"a flag set file is not a file", func(m *memStore) { m.put(setsPrefix+"b.yaml", badSet) },
			[]string{setsPrefix + "b.yaml"}},
		{"it is fixed", func(m *memStore) { m.put(setsPrefix+"b.yaml", setA) }, []string{setsPrefix + "b.yaml"}},
	}

	store := newMemStore(map[string]string{
		setsPrefix + "a.yaml": setA, setsPrefix + "b.yaml": setA, fileA: flagFile(1),
	})
	cached := newSource(t, store, nil)

	for _, step := range steps {
		step.mutate(store)

		got, err := pass(t, cached)
		require.NoError(t, err, step.name)

		want, err := pass(t, newSource(t, store, nil))
		require.NoError(t, err, step.name)

		wantSeen, gotSeen := seenOf(want), seenOf(got)

		for key, one := range gotSeen {
			assert.Equal(t, wantSeen[key], one, "%s: %s", step.name, key)
		}

		sent := make([]string, 0, len(gotSeen))
		for key := range gotSeen {
			sent = append(sent, key)
		}

		wantKeys := make([]string, 0, len(step.changed))
		for _, key := range step.changed {
			wantKeys = append(wantKeys, connSrc+"/"+key)
		}

		assert.ElementsMatch(t, wantKeys, sent, step.name)
	}
}
