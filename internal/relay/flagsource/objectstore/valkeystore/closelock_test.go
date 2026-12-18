package valkeystore_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// gatedClient is a client whose Close waits for the gate, as the Close of a client waits for the commands in flight.
type gatedClient struct {
	valkey.Client

	gate    chan struct{}
	closing chan struct{}
	once    sync.Once
}

func (c *gatedClient) Close() {
	c.once.Do(func() { close(c.closing) })

	<-c.gate

	c.Client.Close()
}

// awaitSignal fails the test when the signal does not come before the context ends.
func awaitSignal(ctx context.Context, t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-ch:
	case <-ctx.Done():
		require.FailNow(t, what)
	}
}

// awaitErr is the error that comes on the channel; the test fails when none comes before the context ends.
func awaitErr(ctx context.Context, t *testing.T, ch <-chan error, what string) error {
	t.Helper()

	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		require.FailNow(t, what)
	}

	return nil
}

// A client that is slow to close never holds a read: neither the Close of the store nor the close of a client that was
// made after the store closed holds the lock of the store. Each row fails (a bounded wait) when the close runs under
// the lock.
func TestStore_Close_DoesNotHoldReads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// dialFirst reads before the close, so that the store holds a client when it closes.
		dialFirst bool
	}{
		{name: "close with a client in hand", dialFirst: true},
		{name: "client made after the close"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const key = "flags.yaml"

			stub := dialtest.StartStub(t, nil, map[string]string{key: "x"})
			opt := optionOn(stub.Address(), nil)
			made := &gatedClient{gate: make(chan struct{}), closing: make(chan struct{})}
			dialGate, dialing := make(chan struct{}), make(chan struct{})

			var once sync.Once

			store, err := valkeystore.New(&valkeystore.Config{Dial: func() (valkey.Client, error) {
				once.Do(func() { close(dialing) })

				<-dialGate

				client, dialErr := valkey.NewClient(opt)
				made.Client = client

				if dialErr != nil {
					return made, fmt.Errorf("dial valkey: %w", dialErr)
				}

				return made, nil
			}})
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			getAsync := func() <-chan error {
				out := make(chan error, 1)

				go func() {
					_, getErr := read(ctx, store, key, "")
					out <- getErr
				}()

				return out
			}

			closed := make(chan struct{})
			closeStore := func() {
				defer close(closed)

				assert.NoError(t, store.Close(context.Background()))
			}

			if tt.dialFirst {
				close(dialGate)
				require.NoError(t, awaitErr(ctx, t, getAsync(), "the first read did not end"))

				go closeStore()

				awaitSignal(ctx, t, made.closing, "the client was not closed")
			} else {
				pending := getAsync()

				awaitSignal(ctx, t, dialing, "the client was not dialled")

				// Close does not wait for the dial, and the dial ends with the store closed
				closeStore()
				close(dialGate)

				require.ErrorIs(t, awaitErr(ctx, t, pending, "the read of the dial waits for the late client"),
					valkeystore.ErrUnavailable)
				awaitSignal(ctx, t, made.closing, "the late client was not closed")
			}

			// the client is still closing: a read of the closed store answers at once
			require.ErrorIs(t, awaitErr(ctx, t, getAsync(), "a read waits for the close of the client"),
				valkeystore.ErrUnavailable)

			close(made.gate)

			if tt.dialFirst {
				<-closed
			}
		})
	}
}
