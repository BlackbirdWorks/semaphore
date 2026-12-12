//go:build docker

package segments_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/testproxy"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
)

// TestDocker_writerSurvivesAnOutage: the server goes away (every connection is cut and new ones are refused) while the
// writer is in use. The call during the outage fails; the next call after the server is back works on the same client,
// with no rebuild, and the members are exactly the ones that were written.
func TestDocker_writerSurvivesAnOutage(t *testing.T) {
	t.Parallel()

	for name, segment := range map[string]string{"set layout": segPlain, "keys layout": segCats} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

			proxy, err := testproxy.Start(srv.Addrs[0])
			require.NoError(t, err)
			t.Cleanup(proxy.Close)

			option := srv.ValkeyOption()
			option.InitAddress = []string{proxy.Addr()}

			client, err := valkey.NewClient(option)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			backend, err := valkeystore.New(client)
			require.NoError(t, err)

			writer, err := segments.New(backend, definitions(), segments.WithWait(instant))
			require.NoError(t, err)

			_, err = writer.Set(t.Context(), segment, []string{"a", "b"})
			require.NoError(t, err)

			proxy.SetRefuse(true)

			_, err = writer.Set(t.Context(), segment, []string{"a", "c"})
			require.Error(t, err, "the call during the outage fails")

			proxy.SetRefuse(false)

			rep, err := writer.Set(t.Context(), segment, []string{"a", "c"})
			require.NoError(t, err, "the next call works on the same client")
			assert.EqualValues(t, 1, rep.Added)
			assert.EqualValues(t, 1, rep.Removed)
			assert.EqualValues(t, 1, rep.Unchanged)

			var got []string

			for id, memberErr := range writer.Members(t.Context(), segment) {
				require.NoError(t, memberErr)

				got = append(got, id)
			}

			assert.ElementsMatch(t, []string{"a", "c"}, got)
		})
	}
}
