package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// setEventOf is the event of the flag set file at key in the events of a pass, or nil.
func setEventOf(events []flagsource.Event, key string) *flagsource.Event {
	for i := range events {
		if events[i].Kind != flagsource.KindPass && events[i].Set.Key == key {
			return &events[i]
		}
	}

	return nil
}

// A flag set file that was never served and fails does not take its source down: the other flag sets of the source are
// served and updated as if the file were not listed, the failure is told once (a repeated pass sends nothing for it),
// and the file is served as soon as it can be read. A flag set file whose bytes do not parse is the consumer's to
// judge: the source hands its bytes over like any other.
func TestSource_Poll_AFlagSetFileThatWasNeverServedAndFailsLeavesTheOthers(t *testing.T) {
	t.Parallel()

	const keyA, keyB = setsPrefix + "a.yaml", setsPrefix + "b.yaml"

	tests := []struct {
		fail       func(*memStore)
		heal       func(*memStore)
		name       string
		wantReason flagsource.Reason
		wantKind   flagsource.Kind
		wantFailed bool
	}{
		{
			name: "a read that fails now and then", fail: func(s *memStore) { s.flaky[keyB] = true },
			heal:     func(s *memStore) { s.flaky[keyB] = false },
			wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnavailable, wantFailed: true,
		},
		{
			name: "access denied", fail: func(s *memStore) { s.denied[keyB] = true },
			heal:     func(s *memStore) { s.denied[keyB] = false },
			wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonRefused,
		},
		{
			name: "bytes that do not parse", fail: func(s *memStore) { s.put(keyB, "apiKeys: [unclosed") },
			heal:     func(s *memStore) { s.put(keyB, setB) },
			wantKind: flagsource.KindSet,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{keyA: setA, fileA: flagFile(1), keyB: setB, fileB: flagFile(2)})
			tt.fail(store)

			src := newSource(t, store, nil)

			// cold: the good set is served, the bad one is told, nothing is incomplete
			// (a store that fails a read is a failing connection: the pass reports it, as for any served file)
			events, err := pass(t, src)
			if tt.wantFailed {
				require.ErrorIs(t, err, polling.ErrPass)
			} else {
				require.NoError(t, err)
			}

			end := passEvent(t, events)
			assert.Empty(t, end.Incomplete, "the source is complete")
			assert.Empty(t, end.Waiting)
			assert.ElementsMatch(
				t,
				[]flagsource.Ref{{Connection: connSrc, Key: keyA}, {Connection: connSrc, Key: keyB}},
				end.Present,
			)

			got := setEventOf(events, keyA)
			require.NotNil(t, got)
			assert.Equal(t, flagsource.KindSet, got.Kind)
			assert.Len(t, got.Files, 1)

			bad := setEventOf(events, keyB)
			require.NotNil(t, bad)
			assert.Equal(t, tt.wantKind, bad.Kind)
			assert.Equal(t, tt.wantReason, bad.Reason)

			// warm: the good set updates, and the bad one is not told again
			store.put(fileA, flagFile(5))

			events, err = pass(t, src)
			if tt.wantFailed {
				require.ErrorIs(t, err, polling.ErrPass)
			} else {
				require.NoError(t, err)
			}

			assert.Empty(t, passEvent(t, events).Incomplete)

			got = setEventOf(events, keyA)
			require.NotNil(t, got)
			assert.Equal(t, flagFile(5), string(got.Files[0].Bytes))
			assert.Nil(t, setEventOf(events, keyB), "the same state is told once")

			// the bad file becomes good and is served
			tt.heal(store)

			events, err = pass(t, src)
			require.NoError(t, err)

			good := setEventOf(events, keyB)
			require.NotNil(t, good)
			assert.Equal(t, flagsource.KindSet, good.Kind)
			assert.Len(t, good.Files, 1)
		})
	}
}

// A flag set file that was served keeps what it served when its read fails afterwards (the event names the problem and
// carries no claims of its own), and the other flag sets of the source go on.
func TestSource_Poll_AServedFlagSetFileThatFailsLeavesTheOthers(t *testing.T) {
	t.Parallel()

	const keyA, keyB = setsPrefix + "a.yaml", setsPrefix + "b.yaml"

	store := newMemStore(map[string]string{keyA: setA, fileA: flagFile(1), keyB: setB, fileB: flagFile(2)})
	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, flagsource.KindSet, setEventOf(events, keyB).Kind)

	store.flaky[keyB] = true
	store.put(keyB, setB+"# changed\n")
	store.put(fileA, flagFile(7))

	events, err = pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass)
	assert.Empty(t, passEvent(t, events).Incomplete)
	assert.Equal(t, flagsource.KindUnreadable, setEventOf(events, keyB).Kind)
	assert.Equal(t, flagsource.ReasonUnavailable, setEventOf(events, keyB).Reason)
	assert.Equal(t, flagFile(7), string(setEventOf(events, keyA).Files[0].Bytes))
}

// A server that is still loading its dataset is unavailable, and says so in words: the store's own cause (an address,
// say) is never shown.
func TestSource_Poll_AServerStillLoadingIsUnavailableAndSaysSo(t *testing.T) {
	t.Parallel()

	const keyA, keyB = setsPrefix + "a.yaml", setsPrefix + "b.yaml"

	store := newMemStore(map[string]string{keyA: setA, fileA: flagFile(1), keyB: setB, fileB: flagFile(2)})
	store.loading[keyB] = true

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass)
	assert.Contains(t, err.Error(), "the server is still loading its dataset")
	assert.NotContains(t, err.Error(), errDown.Error())

	bad := setEventOf(events, keyB)
	require.NotNil(t, bad)
	assert.Equal(t, flagsource.ReasonUnavailable, bad.Reason, "not a timeout")
	assert.Contains(t, bad.Detail, "the server is still loading its dataset")
	assert.NotContains(t, bad.Detail, errDown.Error())
}

// A key that changes on every read of the store, until the store gives up, is unavailable and says so in words, not
// as a generic failure of the server: the store's own cause is never shown.
func TestSource_Poll_AKeyThatKeepsChangingIsUnavailableAndSaysSo(t *testing.T) {
	t.Parallel()

	const keyA, keyB = setsPrefix + "a.yaml", setsPrefix + "b.yaml"

	store := newMemStore(map[string]string{keyA: setA, fileA: flagFile(1), keyB: setB, fileB: flagFile(2)})
	store.changing[keyB] = true

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass)
	assert.Contains(t, err.Error(), "the key kept changing while it was read")
	assert.NotContains(t, err.Error(), errDown.Error())

	bad := setEventOf(events, keyB)
	require.NotNil(t, bad)
	assert.Equal(t, flagsource.ReasonUnavailable, bad.Reason)
	assert.Contains(t, bad.Detail, "the key kept changing while it was read")
	assert.NotContains(t, bad.Detail, errDown.Error())
}
