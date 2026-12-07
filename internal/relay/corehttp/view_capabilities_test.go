package corehttp_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

// The small capabilities of a flag set view answer from the flag set of the key.
func TestAdapter_ViewCapabilities(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(2)})
	adapter := corehttp.NewAdapter(rig.core)

	found, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	caps := found.Capabilities()

	assert.True(t, caps.Public.HasFlag(keyZero), "a flag of the flag set")
	assert.False(t, caps.Public.HasFlag("nope"), "a flag nothing has")

	names, dynamic := caps.Segments.FlagSegments(keyZero)
	assert.Empty(t, names, "the flag uses no segment")
	assert.False(t, dynamic)

	assert.NotPanics(t, func() { caps.Public.DropNotPublic(1) })
	assert.NotPanics(t, func() { found.CollectEventData(new(exporter.FeatureEvent)) })
	assert.NotPanics(t, func() { caps.Events.AcceptTrackingEventData(new(exporter.TrackingEvent)) })
}
