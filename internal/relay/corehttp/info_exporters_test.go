package corehttp_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// /info lists the exporters with their state and the usage counts they lost (0 for a kind that does not tell).
func TestInfo_ListsTheExportersWithTheirUsageLoss(t *testing.T) {
	t.Parallel()

	rig := newUsageRig(t, flagsYAML)

	cfg := infoOf(t, rig.v2)

	require.Len(t, cfg.Exporters, 2)

	for _, exp := range cfg.Exporters {
		assert.Equal(t, events.StateRunning, exp.State, exp.Name)
		assert.Equal(t, exp.LastError, string(events.ErrorNone), exp.Name)
		assert.Zero(t, exp.UsageLost, exp.Name)
		assert.False(t, exp.ReadOnly, exp.Name)
	}
}
