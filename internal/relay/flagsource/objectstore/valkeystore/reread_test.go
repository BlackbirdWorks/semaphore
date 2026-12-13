package valkeystore_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// The retry count and the backoff are checked when the store is made: a negative or too large value of either is
// refused as an invalid setting, and the bounds themselves are accepted.
func TestValkeyStore_New_ReadRetryBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		retry   *int
		name    string
		wantErr bool
		backoff time.Duration
	}{
		{name: "unset"},
		{name: "zero", retry: new(0)},
		{name: "the most", retry: new(storekit.MaxRereads), backoff: storekit.MaxRereadBackoff},
		{name: "negative retry", retry: new(-1), wantErr: true},
		{name: "too many retries", retry: new(storekit.MaxRereads + 1), wantErr: true},
		{name: "negative backoff", backoff: -time.Millisecond, wantErr: true},
		{name: "too long a backoff", backoff: storekit.MaxRereadBackoff + time.Millisecond, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)

			conf := &valkeystore.Config{
				Dial:    func() (valkey.Client, error) { return valkey.NewClient(optionsOn([]string{stub.Address()}, nil)) },
				Retry:   tt.retry,
				Backoff: tt.backoff,
			}

			store, err := valkeystore.New(conf)

			if tt.wantErr {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				require.ErrorIs(t, err, storekit.ErrRereadOutOfBounds)

				return
			}

			require.NoError(t, err)
			require.NoError(t, store.Close(context.Background()))
		})
	}
}

// A read that is cancelled while it waits between two attempts ends at once as cancelled, however long the backoff,
// and no attempt follows it: the pause never outlasts the pass.
func TestValkeyStore_Get_CancelledDuringTheBackoff(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyFlagsA, "")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var once sync.Once

	// every attempt grows its value, and the read is cancelled as the first attempt checks it
	stub.Before("STRLEN", func() { stub.Put(keyFlagsA, "") })
	stub.Before("EXISTS", func() {
		stub.Put(keyFlagsA, "a: 1\n")
		once.Do(func() { go cancel() })
	})

	store := storeOn(t, stub.Address(), nil, func(cfg *valkeystore.Config) { cfg.Backoff = storekit.MaxRereadBackoff })

	_, err := read(ctx, store, keyFlagsA, "")

	require.ErrorIs(t, err, context.Canceled)

	attempts := 0

	for _, args := range stub.Commands() {
		if len(args) > 0 && (args[0] == "STRLEN" || args[0] == "strlen") {
			attempts++
		}
	}

	assert.Equal(t, 1, attempts, "no second attempt after the cancel")
}
