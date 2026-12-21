package segmenttest_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The writer SDK writes, the relay reads back: for each mode and layout, through the resolver and the Valkey provider
// of the relay on the same store.
func TestRunReadBack_Valkey(t *testing.T) {
	t.Parallel()

	srv := admintest.StartStub(t, false)

	option := valkey.ClientOption{InitAddress: []string{srv.Addr()}, ForceSingleClient: true, DisableCache: true}

	runValkeyReadBack(t, &option)
}

// runValkeyReadBack runs the rows against the server that the option names.
func runValkeyReadBack(t *testing.T, option *valkey.ClientOption) {
	t.Helper()

	caps := valkeysegment.Capabilities()

	segmentstest.RunReadBack(t, func(t *testing.T) (store.Store, segmentstest.RelaySide) {
		t.Helper()

		client, err := valkey.NewClient(*option)
		require.NoError(t, err)
		t.Cleanup(client.Close)

		backend, err := valkeystore.New(client)
		require.NoError(t, err)

		return backend, func(spec segmentstest.ReadBackSpec) segmentstest.ReadBack {
			def := &spec.Definition

			layout := valkeysegment.LayoutSet
			if def.Layout == segments.LayoutKeys {
				layout = valkeysegment.LayoutKeys
			}

			prov, provErr := valkeysegment.New(client, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{
					def.Name: {Key: def.Key, Layout: layout, VersionKey: def.VersionKey},
				},
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})
			require.NoError(t, provErr)

			res, resErr := resolver.New(prov, &resolver.Options{
				MaxIDBytes: spec.MaxIDBytes,
				Default:    resolver.SegmentOptions{Normalize: spec.Normalize, NoCache: true, NoBreaker: true},
			})
			require.NoError(t, resErr)

			t.Cleanup(func() { assert.NoError(t, res.Shutdown(context.WithoutCancel(t.Context()))) })

			return segmentstest.NewRelayReadBack(res, prov.Members, def.Name, def.Layout)
		}
	}, segmentstest.WithReadBackCapabilities(&caps))
}
