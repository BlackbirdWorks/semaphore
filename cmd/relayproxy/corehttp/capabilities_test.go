package corehttp_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
)

// The flag set of the runtime states every optional behaviour of a flag set, and the adapter states that it polls the
// control plane on request.
func TestAdapter_CapabilitiesAreStated(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	adapter := corehttp.NewAdapter(rig.core)

	flagSet, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	caps := flagSet.Capabilities()

	assert.NotNil(t, caps.Public)
	assert.NotNil(t, caps.Segments)
	assert.NotNil(t, caps.Versioned)
	assert.NotNil(t, caps.Events)
	assert.NotNil(t, caps.Changes)
	assert.NotNil(t, caps.ChangeTags)
	assert.NotNil(t, caps.ChangeBodies)
	assert.NotNil(t, caps.ConfigTags)
	assert.NotNil(t, caps.ConfigBodies)
	assert.NotNil(t, caps.Tagger)
	assert.NotNil(t, caps.Values)
	assert.NotNil(t, caps.Ordered)
	assert.False(t, caps.Public.IsPublic(), "a tenant flag set is not the public one")

	resolver := adapter.Capabilities()

	assert.Same(t, adapter, resolver.Refresher)
	assert.Nil(t, resolver.RefreshUnsupported)
}
