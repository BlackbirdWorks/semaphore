package valkeysegment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// modeClient is a client that says which mode it is and can panic when it sends.
type modeClient struct {
	valkey.Client

	mode   valkey.ClientMode
	panics bool
}

func (m *modeClient) Mode() valkey.ClientMode { return m.mode }

func (m *modeClient) DoMulti(ctx context.Context, cmds ...valkey.Completed) []valkey.ValkeyResult {
	if m.panics {
		panic("client bug")
	}

	return m.Client.DoMulti(ctx, cmds...)
}

// A cluster call that has one group (one set, whose transaction is the group) answers as the same call on a client that
// is not a cluster does: a client that panics, a context that ended, a store that answers.
func TestProvider_Contains_ClusterWithOneGroupAnswersAsStandalone(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		lookups  []segment.Lookup
		panics   bool
		ended    bool
		wantFail bool
	}{
		{name: "a member", lookups: []segment.Lookup{lk(segBeta, idAlice)}},
		{name: "not a member", lookups: []segment.Lookup{lk(segBeta, "zed")}},
		{name: "several ids", lookups: []segment.Lookup{
			lk(segBeta, idAlice), lk(segBeta, "zed"), lk(segBeta, idCarol),
		}},
		{name: "the client panics", panics: true, wantFail: true,
			lookups: []segment.Lookup{lk(segBeta, idAlice)}},
		{name: "the context ended", ended: true, wantFail: true, lookups: []segment.Lookup{lk(segBeta, idAlice)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				got  [2][]segment.State
				errs [2]error
			)

			for side, mode := range []valkey.ClientMode{valkey.ClientModeStandalone, valkey.ClientModeCluster} {
				srv := loaded(t)

				client, err := valkey.NewClient(*srv.clientOption())
				require.NoError(t, err)
				t.Cleanup(client.Close)

				prov, err := valkeysegment.New(
					&modeClient{Client: client, mode: mode, panics: tt.panics}, atomicOptions(nil),
				)
				require.NoError(t, err)

				lookups := append([]segment.Lookup(nil), tt.lookups...)

				ctx, cancel := context.WithCancel(context.Background())
				if tt.ended {
					cancel()
				}

				errs[side] = prov.Contains(ctx, lookups)

				cancel()

				got[side] = states(lookups)
			}

			assert.Equal(t, got[0], got[1])
			assert.Equal(t, errs[0], errs[1])
			assert.Equal(t, tt.wantFail, errs[1] != nil)
		})
	}
}
