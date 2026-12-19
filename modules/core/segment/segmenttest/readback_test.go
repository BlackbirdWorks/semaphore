package segmenttest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// valkeyReadBack is the relay side of a Valkey store: the resolver in front of the provider for a lookup, the snapshot
// source of the provider for the members.
type valkeyReadBack struct {
	resolver *resolver.Resolver
	provider *valkeysegment.Provider
	name     string
	layout   segments.Layout
}

func (r *valkeyReadBack) Contains(ctx context.Context, ids ...string) ([]bool, error) {
	lookups := make([]segment.Lookup, len(ids))
	for i, id := range ids {
		lookups[i] = segment.Lookup{Segment: r.name, ID: id}
	}

	err := r.resolver.Contains(ctx, lookups)
	if err != nil {
		return nil, fmt.Errorf("contains: %w", err)
	}

	out := make([]bool, len(ids))
	for i := range lookups {
		out[i] = lookups[i].State == segment.Member
	}

	return out, nil
}

func (r *valkeyReadBack) Members(ctx context.Context) ([]string, bool, error) {
	if r.layout == segments.LayoutKeys {
		return nil, false, nil
	}

	var members []string

	for member, err := range r.provider.Members(ctx, r.name) {
		// a set with no member has no key in the store: the relay reads "missing", which holds no member
		if errors.Is(err, segment.ErrSegmentMissing) {
			return nil, true, nil
		}

		if err != nil {
			return nil, true, fmt.Errorf("members: %w", err)
		}

		members = append(members, member)
	}

	return members, true, nil
}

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

	segmentstest.RunReadBack(t, func(t *testing.T) (store.Store, func(segmentstest.ReadBackSpec) segmentstest.ReadBack) {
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
			})
			require.NoError(t, provErr)

			res, resErr := resolver.New(prov, &resolver.Options{
				MaxIDBytes: spec.MaxIDBytes,
				Default:    resolver.SegmentOptions{Normalize: spec.Normalize, NoCache: true, NoBreaker: true},
			})
			require.NoError(t, resErr)

			t.Cleanup(func() { assert.NoError(t, res.Shutdown(context.WithoutCancel(t.Context()))) })

			return &valkeyReadBack{resolver: res, provider: prov, name: def.Name, layout: def.Layout}
		}
	})
}
