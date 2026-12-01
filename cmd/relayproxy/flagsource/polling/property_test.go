package polling_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// TestSource_Poll_AProblemStaysInItsFlagSet: whatever goes wrong with flag set A after it was read, flag set B of the
// same bucket takes its change in the same pass, and no source is incomplete.
func TestSource_Poll_AProblemStaysInItsFlagSet(t *testing.T) {
	t.Parallel()

	const (
		keyA = setsPrefix + "a.yaml"
		keyB = setsPrefix + "b.yaml"
	)

	var manyEntries strings.Builder

	manyEntries.WriteString("apiKeys: [key-a]\nflags:\n")

	for i := range polling.MaxEntries + 1 {
		fmt.Fprintf(&manyEntries, "  - {key: flags/f-%d.yaml}\n", i)
	}

	tests := []struct {
		change         func(a, other *memStore)
		name           string
		wantReason     flagsource.Reason
		wantKind       flagsource.Kind
		wantAWithBytes bool
		wantAEvent     bool
	}{
		{
			name:       "the flag set file cannot be read now, after it was read once",
			change:     func(a, _ *memStore) { a.put(keyA, setA+"# changed\n"); a.flaky[keyA] = true },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnavailable,
		},
		{
			name:       "the flag set file is not a flag set file",
			change:     func(a, _ *memStore) { a.put(keyA, "not: [a flag set") },
			wantAEvent: true, wantKind: flagsource.KindSet,
		},
		{
			name:       "a flag file is missing",
			change:     func(a, _ *memStore) { a.remove(fileA) },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonNotFound,
			wantAWithBytes: true,
		},
		{
			name:       "a flag file is invalid",
			change:     func(a, _ *memStore) { a.put(fileA, "not a flag file: [") },
			wantAEvent: true, wantKind: flagsource.KindSet,
		},
		{
			name: "a flag file is on a connection that is down",
			change: func(a, other *memStore) {
				a.put(keyA, "apiKeys: [key-a]\nflags:\n  - {connection: "+connB+", key: flags/a.yaml}\n")
				other.put(fileA, flagFile(1))
				other.failGet = true
			},
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnavailable,
			wantAWithBytes: true,
		},
		{
			name:       "the flag set file is over its own limits",
			change:     func(a, _ *memStore) { a.put(keyA, manyEntries.String()) },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnresolved,
			wantAWithBytes: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			storeA := newMemStore(map[string]string{keyA: setA, keyB: setB, fileA: flagFile(1), fileB: flagFile(2)})
			other := newMemStore(nil)
			src := twoBuckets(t, storeA, other)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Len(t, events, 3)

			tt.change(storeA, other)
			storeA.put(fileB, flagFile(3))

			events, _ = pass(t, src)

			end := passEvent(t, events)
			assert.Empty(t, end.Incomplete, "no source is incomplete")

			var gotA, gotB *flagsource.Event

			for i := range events {
				switch events[i].Set.Key {
				case keyA:
					gotA = &events[i]
				case keyB:
					gotB = &events[i]
				}
			}

			require.NotNil(t, gotB, "B takes its change in the same pass")
			require.Equal(t, flagsource.KindSet, gotB.Kind)
			require.Len(t, gotB.Files, 1)
			assert.Equal(t, flagFile(3), string(gotB.Files[0].Bytes))

			require.NotNil(t, gotA)
			assert.Equal(t, tt.wantKind, gotA.Kind)
			assert.Equal(t, tt.wantReason, gotA.Reason)
			assert.Equal(t, tt.wantAWithBytes, len(gotA.Bytes) > 0 && gotA.Kind == flagsource.KindUnreadable)
		})
	}
}

// TestSource_Poll_StoreErrorClass: each failure of the store has one class. A flag set file that fails in a way that a
// retry may fix has unknown claims (its source is incomplete) when it was never read, and a flag set file that fails in
// a way that no retry fixes claims nothing.
func TestSource_Poll_StoreErrorClass(t *testing.T) {
	t.Parallel()

	const keyA = setsPrefix + "a.yaml"

	tests := []struct {
		setup          func(*memStore)
		name           string
		wantReason     flagsource.Reason
		wantIncomplete bool
	}{
		{
			name: "a failure of the network, a 5xx", setup: func(s *memStore) { s.flaky[keyA] = true },
			wantReason: flagsource.ReasonUnavailable, wantIncomplete: true,
		},
		{
			name: "access denied", setup: func(s *memStore) { s.denied[keyA] = true },
			wantReason: flagsource.ReasonRefused,
		},
		{
			name:       "the object is gone between the listing and the read",
			setup:      func(s *memStore) { s.ghost[keyA] = true },
			wantReason: flagsource.ReasonNotFound,
		},
		{
			name: "the object is empty", setup: func(s *memStore) { s.put(keyA, "") },
			wantReason: flagsource.ReasonEmpty,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{keyA: setA, fileA: flagFile(1)})
			tt.setup(store)

			src := newSource(t, store, nil)
			events, _ := pass(t, src)
			end := passEvent(t, events)

			if tt.wantIncomplete {
				require.Len(t, end.Incomplete, 1)
				assert.Equal(t, tt.wantReason, end.Incomplete[0].Reason)
				assert.Equal(t, flagsource.Scope{Connection: connSrc, Prefix: setsPrefix}, end.Incomplete[0].Scope)
				assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events), "no event for the file")

				return
			}

			assert.Empty(t, end.Incomplete)
			require.Len(t, events, 2)
			assert.Equal(t, flagsource.KindUnreadable, events[0].Kind)
			assert.Equal(t, tt.wantReason, events[0].Reason)
			assert.Empty(t, events[0].Bytes, "no claims")
			assert.False(t, events[0].Reason.Transient())
		})
	}
}
