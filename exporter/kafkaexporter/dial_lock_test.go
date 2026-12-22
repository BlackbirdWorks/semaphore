package kafkaexporter_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
)

// A broker that accepts and never answers holds the dial of the producer. Meanwhile Close does not wait for it, and a
// flush whose context ended leaves at once: the lock of the exporter is not held across the dial.
func TestExporter_Close_DoesNotWaitForTheDial(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	accepted := make(chan net.Conn, 16)
	quit, exited := make(chan struct{}), make(chan struct{})

	go func() {
		defer close(exited)

		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			select {
			case accepted <- conn:
			case <-quit:
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = conn.Close()

				return
			}
		}
	}()

	var held sync.WaitGroup

	t.Cleanup(func() {
		// the loop ends before the channel closes: nothing sends on a closed channel
		close(quit)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		<-exited

		close(accepted)

		for conn := range accepted {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}

		held.Wait()
	})

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Net.DialTimeout = 30 * time.Second
	config.Net.ReadTimeout = 30 * time.Second
	config.Metadata.Retry.Max = 0

	exp := &kafkaexporter.Exporter{Settings: kafkaexporter.Settings{
		Topic: mockTopic, Addresses: []string{listener.Addr().String()}, Config: config,
	}}

	first := make(chan error, 1)

	held.Go(func() { first <- exp.Export(t.Context(), oneEvent()) })

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	var conn net.Conn

	select {
	case conn = <-accepted:
		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = conn.Close() })
	case <-ctx.Done():
		require.FailNow(t, "the producer did not dial")
	}

	closed := make(chan error, 1)

	go func() { closed <- exp.Close() }()

	select {
	case closeErr := <-closed:
		require.NoError(t, closeErr)
	case <-ctx.Done():
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()

		require.FailNow(t, "Close waited for the dial")
	}

	ended, stop := context.WithCancel(t.Context())
	stop()

	require.ErrorIs(t, exp.Export(ended, oneEvent()), kafkaexporter.ErrClosed)

	// the broker lets go: the dial ends, and nothing of it is kept by the closed exporter
	require.NoError(t, conn.Close())

	select {
	case firstErr := <-first:
		require.Error(t, firstErr)
	case <-ctx.Done():
		require.FailNow(t, "the dial did not end")
	}

	assert.ErrorIs(t, exp.Export(t.Context(), oneEvent()), kafkaexporter.ErrClosed)
}
