package valkeystore_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// keySetsA is the first key of the tests of a listing.
const keySetsA = "sets/a.yaml"

// runsOf is the number of runs of equal reads in the commands of a listing: the lengths of a batch are one run, the
// values of it another. A key read alone is two runs, so a listing that asks for each key in turn has two runs for
// each key.
func runsOf(stub *dialtest.Stub) int {
	runs, last := 0, ""

	for _, args := range dataCommands(stub) {
		name := strings.ToUpper(args[0])
		if name != "STRLEN" && name != "GETRANGE" && name != "EXISTS" {
			continue
		}

		if name != last {
			runs++
			last = name
		}
	}

	return runs
}

// A page is at most one batch of 1000 keys ([objectstore.MaxPage]). A listing reads a batch of keys with one batch of
// lengths and one batch of values, and gives the same entries, in the same order, as a read of each key alone.
func TestValkeyStore_List_Batches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		keys     int
		wantRuns int
	}{
		{name: "no key", keys: 0, wantRuns: 0},
		{name: "one key", keys: 1, wantRuns: 2},
		{name: "many keys", keys: 40, wantRuns: 2},
		{name: "one full batch", keys: 1000, wantRuns: 2},
		{name: "more keys than a page", keys: 1001, wantRuns: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			want := make([]objectstore.ListEntry, 0, tt.keys)

			for i := range tt.keys {
				key, value := prefixSets+pad(i)+".yaml", "x: "+pad(i)+"\n"

				stub.Put(key, value)

				entry := objectstore.ListEntry{Key: key, Marker: hashHex(value), Size: int64(len(value))}

				want = append(want, entry)
			}

			store := storeOn(t, stub.Address(), nil, nil)

			request := objectstore.ListRequest{Prefix: prefixSets, Limit: objectstore.MaxPage}

			page, err := store.List(t.Context(), request)
			require.NoError(t, err)

			assert.Equal(t, want[:min(len(want), objectstore.MaxPage)], page.Entries, "a page is at most one batch")
			assert.Equal(t, tt.wantRuns, runsOf(stub))
		})
	}
}

// A key that is too large is marked and not read, a key that holds no string or is gone is left out, an empty value is
// an entry, and none of them fails the page.
func TestValkeyStore_List_MixedKeys(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keySetsA, "x: 1\n")
	stub.Put("sets/big.yaml", strings.Repeat("y", int(flagspec.DefaultMaxObjectBytes)+1))
	stub.Put("sets/empty.yaml", "")
	stub.Put("sets/gone.yaml", "x: 2\n")
	stub.PutSet("sets/set.yaml", "member")
	stub.Put("sets/z.yaml", "x: 3\n")
	stub.FailKey("sets/gone.yaml", "$-1\r\n")

	store := storeOn(t, stub.Address(), nil, nil)

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)

	assert.Equal(t, []objectstore.ListEntry{
		{Key: keySetsA, Marker: hashHex("x: 1\n"), Size: 5},
		{Key: "sets/big.yaml", Marker: "oversize", Size: flagspec.DefaultMaxObjectBytes + 1},
		{Key: "sets/empty.yaml", Marker: hashHex(""), Size: 0},
		{Key: "sets/z.yaml", Marker: hashHex("x: 3\n"), Size: 5},
	}, page.Entries)

	for _, args := range dataCommandsOf(stub, "GETRANGE") {
		assert.NotEqual(t, "sets/big.yaml", args[1], "a key that is too large is not read")
	}
}

// A command of the batch that is refused makes the page fail, as the read of that key alone did.
func TestValkeyStore_List_ACommandFails(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keySetsA, "x: 1\n")
	stub.Put("sets/b.yaml", "x: 2\n")
	stub.Put("sets/c.yaml", "x: 3\n")
	stub.FailKey("sets/b.yaml", replyNoPerm)

	store := storeOn(t, stub.Address(), nil, nil)

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.Empty(t, page.Entries)
}

// A listing whose context ended fails with the error of the context.
func TestValkeyStore_List_CancelledContext(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keySetsA, "x: 1\n")

	store := storeOn(t, stub.Address(), nil, nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	page, err := store.List(ctx, objectstore.ListRequest{Prefix: prefixSets})
	require.Error(t, err)
	assert.Empty(t, page.Entries)
}
