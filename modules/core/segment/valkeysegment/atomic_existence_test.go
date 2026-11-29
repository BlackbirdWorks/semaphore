package valkeysegment_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

func TestProviderAtomicExistence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic     *bool
		name       string
		missing    valkeysegment.MissingKey
		wantAtomic bool
	}{
		{name: "unknown, default", missing: valkeysegment.MissingUnknown, wantAtomic: true},
		{name: "unknown, atomic true", missing: valkeysegment.MissingUnknown, atomic: new(true), wantAtomic: true},
		{name: "unknown, atomic false", missing: valkeysegment.MissingUnknown, atomic: new(false)},
		{name: "notMember, default has no existence check", missing: valkeysegment.MissingNotMember},
		{name: "missingKey unset is notMember", missing: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := atomicOptions(nil)
			opts.MissingKey = tt.missing
			opts.Atomic = tt.atomic

			prov := newProvider(t, loaded(t), opts)

			assert.Equal(t, tt.wantAtomic, prov.AtomicExistence())
			assert.Equal(t, tt.wantAtomic, segment.HasAtomicExistence(prov))
		})
	}
}

// TestAtomicExistenceWhenASetIsCreated creates the set when the first command of the lookup has been served or
// queued: the atomic check sees the set whole, the plain pair reads EXISTS first and gives an unknown or a member.
func TestAtomicExistenceWhenASetIsCreated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic     *bool
		name       string
		wantStates []segment.State
	}{
		{name: "atomic", wantStates: []segment.State{segment.Member, segment.NotMember}},
		{
			name: "off: the existence check ran first, so a non-member of the new set is unknown", atomic: new(false),
			wantStates: []segment.State{segment.Member, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)

			var once sync.Once

			srv.OnCommand(func(string) {
				once.Do(func() { srv.setMembers(keyBeta, idAlice) })
			})

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic

			prov := newProvider(t, srv, opts)
			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, tt.wantStates, states(lookups))
		})
	}
}
