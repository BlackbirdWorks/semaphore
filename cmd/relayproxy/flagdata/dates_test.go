package flagdata_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	dateSet  = "flagsets/team.yaml"
	dateFlag = "flags/team.yaml"
	dateBody = "apiKeys: [key-t]\nflags:\n  - {key: flags/team.yaml}\n"
)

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
		if obj := content.Objects[name]; obj.Kind == controlplane.KindFlagSets {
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
