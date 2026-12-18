package redisstore_test

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// patient is the client setting of the rows that read a value of 16 MiB more than once. The bound of the test client
// (one second, which also ends a read that a test cancels) is no part of what they assert, and a starved CI runner
// needs more than that to move the value: the socket timed out and the page ended as "cannot be reached" instead of
// [redisstore.ErrChanged].
func patient(opts *redis.UniversalOptions) { opts.ReadTimeout = time.Minute }

// grown is a value that is longer than a flag file may be.
func grown() string { return strings.Repeat("g", int(flagspec.DefaultMaxObjectBytes)+1) }

// A value that grows past the limit between the lengths and the values of a page is [redisstore.ErrChanged]: the page
// is read again, and the entry that it gives is the one of the newest value.
func TestRedisStore_List_ValueGrowsBetweenTheBatches(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		newest string
		want   objectstore.ListEntry
	}{
		{
			name:   "the newest value is a flag file",
			newest: "n: 2\nm: 3\n",
			want:   objectstore.ListEntry{Key: keySetsA, Marker: hashHex("n: 2\nm: 3\n"), Size: 10},
		},
		{
			name:   "the newest value is too large",
			newest: grown(),
			want: objectstore.ListEntry{
				Key: keySetsA, Marker: "oversize", Size: flagspec.DefaultMaxObjectBytes + 1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put(keySetsA, "x: 1\n")
			stub.Put("sets/b.yaml", "y: 1\n")

			var strlens, ranges atomic.Int32

			// the first read of the values meets a value that grew; the second attempt finds the newest value
			stub.Before("STRLEN", func() {
				if strlens.Add(1) == 3 { // the first command of the second attempt (two keys in each batch)
					stub.Put(keySetsA, tt.newest)
				}
			})
			stub.Before("GETRANGE", func() {
				if ranges.Add(1) == 1 {
					stub.Put(keySetsA, grown())
				}
			})

			store := storeOn(t, stub.Address(), patient, nil)

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			require.NoError(t, err)

			assert.Equal(t, []objectstore.ListEntry{
				tt.want, {Key: "sets/b.yaml", Marker: hashHex("y: 1\n"), Size: 5},
			}, page.Entries)
			assert.Len(t, dataCommandsOf(stub, "STRLEN"), 4, "two attempts, each asks the lengths of two keys")
		})
	}
}

// A value that changes at every attempt is read again as often as the connection allows, then the page fails with the
// same error as a read of that key alone: [redisstore.ErrChanged], reason changing.
func TestRedisStore_List_ValueKeepsChanging(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retry    *int
		name     string
		attempts int
	}{
		{name: "default retries", attempts: storekit.DefaultRereads + 1},
		{name: "no retry", retry: new(0), attempts: 1},
		{name: "the most retries", retry: new(storekit.MaxRereads), attempts: storekit.MaxRereads + 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put(keySetsA, "x: 1\n")

			stub.Before("STRLEN", func() { stub.Put(keySetsA, "x: 1\n") })
			stub.Before("GETRANGE", func() { stub.Put(keySetsA, grown()) })

			store := storeOn(t, stub.Address(), patient, func(cfg *redisstore.Config) { cfg.Retry = tt.retry })

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

			require.ErrorIs(t, err, redisstore.ErrChanged)

			fetch, ok := errorAs(err)
			require.True(t, ok)
			assert.Equal(t, objectstore.ReasonChanging, fetch.Reason)
			assert.True(t, fetch.Retryable)
			assert.Empty(t, page.Entries)
			assert.Len(t, dataCommandsOf(stub, "STRLEN"), tt.attempts)
			assert.Len(t, dataCommandsOf(stub, "GETRANGE"), tt.attempts)
		})
	}
}

// A key that is deleted between the lengths and the values is left out of the page, and the others stay.
func TestRedisStore_List_KeyDeletedBetweenTheBatches(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keySetsA, "x: 1\n")
	stub.Put("sets/b.yaml", "y: 1\n")

	stub.Before("GETRANGE", func() { stub.Delete(keySetsA) })

	store := storeOn(t, stub.Address(), nil, nil)

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)

	assert.Equal(t, []objectstore.ListEntry{
		{Key: "sets/b.yaml", Marker: hashHex("y: 1\n"), Size: 5},
	}, page.Entries)
}
