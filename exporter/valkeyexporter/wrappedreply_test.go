package valkeyexporter_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
)

// wrappingClient is a client that hands the error of every reply back wrapped, as a layer around valkey-go does.
type wrappingClient struct {
	valkey.Client
}

func (c wrappingClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	replies := c.Client.DoMulti(ctx, multi...)

	for i, reply := range replies {
		err := reply.Error()
		if err != nil {
			replies[i] = valkey.NewResult(valkey.ValkeyMessage{}, fmt.Errorf("client: %w", err))
		}
	}

	return replies
}

// TestExporter_Export_WrappedReplyKeepsItsCode: a reply that a layer around the client wrapped is judged by its own
// code: a refusal that is transient (the server is busy or loading) is retried, never dropped as a permanent one.
func TestExporter_Export_WrappedReplyKeepsItsCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		reply string
	}{
		{name: "loading", reply: "LOADING the dataset is loading"},
		{name: "busy", reply: "BUSY the server is busy"},
		{name: "try again", reply: "TRYAGAIN try again"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			exp := hourOnly(env{dial: func() (valkey.Client, error) {
				client, err := store.dial()
				if err != nil {
					return nil, err
				}

				return wrappingClient{Client: client}, nil
			}})

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			fake.InjectQueueReply(tt.reply, 0)

			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))

			assert.EqualValues(t, 5, held(fake, "s"), "the count was retried and delivered")
			assert.Zero(t, exp.Dropped())
		})
	}
}
