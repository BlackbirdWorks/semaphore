package valkeystore_test

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// A key that is gone at the first GETRANGE and written before the EXISTS runs is never served as an empty value: the
// second GETRANGE sees the value, the batch is read again, and the answer is the value that was written. A key that is
// gone stays not found, and a value that is empty stays an empty value.
func TestValkeyStore_Get_EmptyAnswerRace(t *testing.T) {
	t.Parallel()

	const written = "a: 1\n"

	tests := []struct {
		name      string
		start     *string // the value at the first read; nil: no key
		landing   *string // the value that a writer sets before the EXISTS; nil: no writer
		wantBytes string
		wantFound bool
	}{
		{name: "gone, written before the EXISTS", landing: new(written), wantBytes: written, wantFound: true},
		{name: "gone and stays gone"},
		{name: "empty and stays empty", start: new(""), wantFound: true},
		{
			name: "empty, then written before the EXISTS", start: new(""), landing: new(written), wantBytes: written,
			wantFound: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)

			if tt.start != nil {
				stub.Put(keyFlagsA, *tt.start)
			}

			var once sync.Once

			stub.Before("EXISTS", func() {
				once.Do(func() {
					if tt.landing != nil {
						stub.Put(keyFlagsA, *tt.landing)
					}
				})
			})

			store := storeOn(t, stub.Address(), nil, nil)

			got, err := read(t.Context(), store, keyFlagsA, "")

			if !tt.wantFound {
				require.ErrorIs(t, err, objectstore.ErrNotFound)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantBytes, string(got.Bytes))
		})
	}
}

// A key that changes on every attempt of the read ends the pass with the reason "changing", not a generic server error:
// [ErrChanged] stays the cause, the read stops after the attempts that the connection allows (four by default: the
// first and three retries, one STRLEN and one EXISTS each) and sends nothing more, and a key that steadies on the last
// attempt is served.
func TestValkeyStore_Get_ChangesOnEveryAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retry        *int // nil: the default, 3
		name         string
		wantReason   string
		wantAttempts int
		wantRereads  uint64 // the repeats of the read that the store reported, one for each attempt after the first
		changes      int32  // the attempts in which a writer sets a value between the EXISTS and the second GETRANGE
	}{
		{
			name: "changes on every attempt", changes: 4, wantAttempts: 4, wantRereads: 3,
			wantReason: objectstore.ReasonChanging,
		},
		{
			name: "changes on more attempts than there are", changes: 50, wantAttempts: 4, wantRereads: 3,
			wantReason: objectstore.ReasonChanging,
		},
		{name: "steady on the last attempt", changes: 3, wantAttempts: 4, wantRereads: 3},
		{
			name: "no retry, changes", retry: new(0), changes: 50, wantAttempts: 1, wantRereads: 0,
			wantReason: objectstore.ReasonChanging,
		},
		{name: "no retry, steady", retry: new(0), wantAttempts: 1, wantRereads: 0},
		{
			name: "one retry, changes", retry: new(1), changes: 50, wantAttempts: 2, wantRereads: 1,
			wantReason: objectstore.ReasonChanging,
		},
		{name: "one retry, steady on the second", retry: new(1), changes: 1, wantAttempts: 2, wantRereads: 1},
		{
			name: "three retries, changes", retry: new(3), changes: 50, wantAttempts: 4, wantRereads: 3,
			wantReason: objectstore.ReasonChanging,
		},
		{
			name: "ten retries, changes", retry: new(10), changes: 50, wantAttempts: 11, wantRereads: 10,
			wantReason: objectstore.ReasonChanging,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put(keyFlagsA, "")

			var exists atomic.Int32

			// each attempt starts with an empty value and a writer lands before the EXISTS
			stub.Before("STRLEN", func() { stub.Put(keyFlagsA, "") })
			stub.Before("EXISTS", func() {
				if exists.Add(1) <= tt.changes {
					stub.Put(keyFlagsA, "a: 1\n")
				}
			})

			store := storeOn(t, stub.Address(), nil, func(cfg *valkeystore.Config) { cfg.Retry = tt.retry })

			var rereads atomic.Uint64

			got, err := read(objectstore.WithRereadCounter(t.Context(), &rereads), store, keyFlagsA, "")

			counted := func(name string) int {
				return len(slices.DeleteFunc(stub.Commands(), func(args []string) bool {
					return !strings.EqualFold(args[0], name)
				}))
			}

			assert.Equal(t, tt.wantAttempts, counted("EXISTS"), "attempts, and no read after the last")
			assert.Equal(t, tt.wantAttempts, counted("STRLEN"))
			assert.Equal(t, tt.wantRereads, rereads.Load())

			if tt.wantReason == "" {
				require.NoError(t, err)
				assert.Empty(t, got.Bytes)

				return
			}

			require.ErrorIs(t, err, valkeystore.ErrChanged)

			fetch, ok := errorAs(err)
			require.True(t, ok)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.True(t, fetch.Retryable)
		})
	}
}
