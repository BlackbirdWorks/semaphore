package corehttp_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
)

// /info lists the exporters with their state and the usage counts they lost (0 for a kind that does not tell).
func TestInfo_ListsTheExportersWithTheirUsageLoss(t *testing.T) {
	t.Parallel()

	rig := newUsageRig(t, flagsYAML)

	cfg := infoOf(t, rig.v2)

	assert.Equal(t, []model.ExporterInfo{
		{Name: "tracked", Kind: "log", State: "running", LastError: "none"},
		{Name: "usage", Kind: "log", State: "running", LastError: "none"},
	}, cfg.Exporters)
}
