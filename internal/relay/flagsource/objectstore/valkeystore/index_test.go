package valkeystore_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest/keysynctest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const (
	indexedFlags = 200
	foreignKeys  = 100_000
	scanCount    = 1000
	logScanning  = "SCAN of the whole database"
)

// commandsNamed counts the commands of a name that the stub received.
func commandsNamed(stub *dialtest.Stub, name string) int {
	count := 0

	for _, args := range stub.Commands() {
		if len(args) > 0 && args[0] == name {
			count++
		}
	}

	return count
}

// indexedStub holds flags under the prefix, foreign keys (member keys of segments of the keys layout) outside it, and
// the sorted set of the flags when indexed.
func indexedStub(t *testing.T, indexed bool) *dialtest.Stub {
	t.Helper()

	stub := dialtest.StartStub(t, nil, nil)

	for i := range indexedFlags {
		key := prefixGOFF + "f" + pad(i)
		stub.Put(key, flagOne)

		if indexed {
			stub.PutMember(keysync.SetKey(prefixGOFF), key, int64(1000+i))
		}
	}

	for i := range foreignKeys {
		stub.Put("segment:member:"+strconv.Itoa(i), "1")
	}

	stub.SetTime(10_000)

	return stub
}

func TestStore_FullReadFromTheIndex(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		indexed      bool
		wantScansAny bool
		wantFallback int
	}{
		{name: "with the sorted set: the flags it lists, no scan", indexed: true},
		{
			name:    "without the sorted set: a scan of the keyspace, said once for two reads",
			indexed: false, wantScansAny: true, wantFallback: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := indexedStub(t, tt.indexed)
			store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))
			ctx, out := keysynctest.Logged(t)

			first, err := read(ctx, store, goffKey, "")
			require.NoError(t, err)
			assert.Equal(t, indexedFlags, strings.Count(string(first.Bytes), `"defaultRule"`))

			scans, lengths := commandsNamed(stub, "SCAN"), commandsNamed(stub, "STRLEN")

			if tt.wantScansAny {
				assert.GreaterOrEqual(t, scans, foreignKeys/scanCount, "the scan walks the whole database")
			} else {
				assert.Zero(t, scans, "a full read of an indexed prefix sends no SCAN")
			}

			assert.Equal(t, indexedFlags, lengths, "one STRLEN for each flag, none for a foreign key")

			_, err = read(ctx, store, goffKey, first.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified)

			assert.Equal(t, tt.wantFallback, out.Count(logScanning), "the fallback is said once for the file")
		})
	}
}
