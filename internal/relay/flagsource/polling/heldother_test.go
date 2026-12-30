package polling_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A failure that no request of the pass made (a prefix over its limits) is another failure than a held request: the
// Refresh that the pass answers is not told that it only waits. The pass is the one of Poll, which looks at every
// source.
func TestSource_Poll_HeldAndAnotherFailure(t *testing.T) {
	t.Parallel()

	const (
		second  = "second"
		healthy = "healthy"
		prefix  = "other/"
	)

	held := &objectstore.FetchError{
		Err: errDown, Reason: objectstore.ReasonError, Retryable: true, Held: true, RetryAfter: time.Minute,
	}

	tests := []struct {
		name        string
		keys        int  // below the prefix of the second source
		third       bool // a source that works, so that the pass is not one where nothing could be listed
		wantWaiting bool
	}{
		{name: "only a hold", third: true, wantWaiting: true},
		{name: "too many keys", keys: 5},
		{name: "too many keys, with a source that works", keys: 5, third: true},
		{name: "too many flag set files", keys: 3},
		{name: "too many flag set files, with a source that works", keys: 3, third: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				one := newMemStore(nil)
				one.failList, one.failErr = true, held

				objects := map[string]string{}
				for i := range tt.keys {
					objects[prefix+string(rune('a'+i))+".yaml"] = setA
				}

				two := newMemStore(objects)
				src := newSource(t, one, func(cfg *polling.Config) {
					cfg.MaxObjects = 2
					cfg.Backends[second] = polling.Backend{Store: two, Lister: two}
					cfg.Backends[healthy] = polling.Backend{Store: newMemStore(nil), Lister: newMemStore(nil)}
					cfg.Sources = []polling.SourceSpec{
						{Connection: connSrc, Prefix: setsPrefix},
						{Connection: second, Prefix: prefix},
					}

					if tt.third {
						cfg.Sources = append(cfg.Sources, polling.SourceSpec{Connection: healthy, Prefix: setsPrefix})
					}
				})

				answer := refreshAsync(t.Context(), src)

				synctest.Wait()

				require.Error(t, src.Poll(t.Context(), make(chan flagsource.Event, 64)))

				err := <-answer
				require.Error(t, err)

				_, ok := errors.AsType[*polling.WaitingError](err)
				assert.Equal(t, tt.wantWaiting, ok, "%v", err)
			})
		})
	}
}
