package valkeydial_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const cmdMulti = "MULTI"

// A user without MULTI or EXEC: the check that the segment poll runs (Init of the provider) turns the transaction off
// for a connection that did not set atomic, and the lookups answer; with atomic: true the check fails and names the
// way out. The binding is the one the relay builds from the connection. The test asserts permissions, not speed: the
// lookup timeout (100ms when unset, and the bound of Init too) is a minute, so a loaded machine cannot fail it.
func TestBindingChecksTheTransactionPermissions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		atomic          string
		denied          string
		wantInitErr     string
		wantTransaction bool
	}{
		{name: "allowed, unset", wantTransaction: true},
		{name: "MULTI denied, unset: plain lookups", denied: cmdMulti},
		{name: "EXEC denied, unset: plain lookups", denied: "EXEC"},
		{name: "MULTI denied, atomic false: plain lookups", atomic: ", atomic: false", denied: cmdMulti},
		{
			name: "MULTI denied, atomic true: the check fails", atomic: ", atomic: true", denied: cmdMulti,
			wantInitErr: "set atomic to false", wantTransaction: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, map[string][]string{segKey: {memberAlice}}, nil)
			if tt.denied != "" {
				stub.FailCommand(tt.denied, stubNoPerm)
			}

			body := `addresses: ["` + stub.Address() + `"], forceSingleClient: true, lookupTimeout: 1m` + tt.atomic
			plan := valkeydial.New().Plan(valkeyConn(t, body), &segmentstore.Env{})

			handle, err := plan.Dial(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, handle.Close()) })

			binding, err := handle.Bind([]segmentruntime.BoundDefinition{
				{Name: segAudience, Key: segKey, Layout: segment.LayoutSet},
			})
			require.NoError(t, err)

			initErr := binding.Provider.Capabilities().Initializer.Init(t.Context())
			if tt.wantInitErr != "" {
				require.ErrorIs(t, initErr, valkeysegment.ErrInit)
				assert.Contains(t, initErr.Error(), tt.wantInitErr)

				return
			}

			require.NoError(t, initErr)

			lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}, {Segment: segAudience, ID: "zed"}}
			require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
			assert.Equal(t, []segment.State{segment.Member, segment.NotMember},
				[]segment.State{lookups[0].State, lookups[1].State})
		})
	}
}

// A segment in snapshot mode is probed at start with its SSCAN: a user without that command is found by the check of
// Init, which names it. A lookup segment is never probed with it.
func TestBindingChecksTheSnapshotPermissions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		mode        segment.Mode
		wantInitErr string
	}{
		{name: "snapshot: SSCAN denied fails the check", mode: segment.ModeSnapshot, wantInitErr: "SSCAN"},
		{name: "lookup: SSCAN is not needed", mode: segment.ModeLookup},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, map[string][]string{segKey: {memberAlice}}, nil)
			stub.FailCommand("SSCAN", stubNoPerm)

			body := `addresses: ["` + stub.Address() + `"], forceSingleClient: true, lookupTimeout: 1m`
			plan := valkeydial.New().Plan(valkeyConn(t, body), &segmentstore.Env{})

			handle, err := plan.Dial(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, handle.Close()) })

			binding, err := handle.Bind([]segmentruntime.BoundDefinition{
				{Name: segAudience, Key: segKey, Layout: segment.LayoutSet, Mode: tt.mode},
			})
			require.NoError(t, err)

			initErr := binding.Provider.Capabilities().Initializer.Init(t.Context())
			if tt.wantInitErr != "" {
				require.ErrorIs(t, initErr, valkeysegment.ErrInit)
				assert.Contains(t, initErr.Error(), tt.wantInitErr)

				return
			}

			require.NoError(t, initErr)
		})
	}
}
