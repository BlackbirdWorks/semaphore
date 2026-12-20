//go:build docker

package dynamodbstore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// The writer SDK writes, the relay reads back (on the emulator) through the resolver and the DynamoDB provider on the
// same table: for each mode and layout. The capabilities are those of the provider.
func TestDocker_readBack(t *testing.T) {
	t.Parallel()

	caps := dynamosegment.Capabilities()

	segmentstest.RunReadBack(t, func(t *testing.T) (store.Store, segmentstest.RelaySide) {
		t.Helper()

		client, table := newClient(t)

		backend, err := dynamodbstore.New(client, table)
		require.NoError(t, err)

		return backend, func(spec segmentstest.ReadBackSpec) segmentstest.ReadBack {
			def := &spec.Definition

			layout := dynamosegment.LayoutSet
			if def.Layout == segments.LayoutKeys {
				layout = dynamosegment.LayoutKeys
			}

			// the item of a segment is named by the segment: the key of the definition is not given to the provider
			prov, provErr := dynamosegment.New(client, &dynamosegment.Options{
				Table:          table,
				ConsistentRead: true,
				MaxIDBytes:     spec.MaxIDBytes,
				LookupTimeout:  dynamosegment.DefaultTimeout,
				Segments:       map[string]dynamosegment.SegmentOptions{def.Name: {Layout: layout}},
			})
			require.NoError(t, provErr)

			t.Cleanup(func() { assert.NoError(t, prov.Shutdown(context.WithoutCancel(t.Context()))) })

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
