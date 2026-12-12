package valkeystore_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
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
		{name: "empty, then written before the EXISTS", start: new(""), landing: new(written), wantBytes: written,
			wantFound: true},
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
