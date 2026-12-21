package docstest_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// The server.inProcessEvaluation examples of the endpoints page (the boolean and the object form with the bounds of the
// segments written into the rules) load with the validation of the relay and set what the comments next to them say.
func TestEndpointsPage_InProcessEvaluationExamplesLoad(t *testing.T) {
	t.Parallel()

	page := filepath.Join(guideRoot, "relay-proxy", "endpoints.md")

	var enabled, bounded int

	for _, block := range fences(t, page) {
		if block.lang != langYAML || !strings.Contains(block.body, "inProcessEvaluation") {
			continue
		}

		cfg, err := bootstrap.Parse([]byte("version: 2\n"+block.body), nil, loadOptions())
		require.NoError(t, err, block.name())

		setting := cfg.Server.InProcessEvaluation
		assert.True(t, setting.Enabled, block.name())

		enabled++

		if setting.MaxInlinedSegmentSize == nil {
			continue
		}

		bounded++

		require.NotNil(t, setting.MaxInlinedSegmentSize.IDs)
		assert.Equal(t, 2000, *setting.MaxInlinedSegmentSize.IDs)
		require.NotNil(t, setting.MaxInlinedSegmentSize.Bytes)
		assert.Equal(t, bootstrap.ByteSize(128<<10), *setting.MaxInlinedSegmentSize.Bytes)
		require.NotNil(t, setting.MaxInlinedFlagBytes)
		assert.Equal(t, bootstrap.ByteSize(512<<10), *setting.MaxInlinedFlagBytes)
		require.NotNil(t, setting.MaxInlinedFlagSetBytes)
		assert.Equal(t, bootstrap.ByteSize(16<<20), *setting.MaxInlinedFlagSetBytes)
	}

	assert.Equal(t, 2, enabled, "the page shows the boolean and the object form")
	assert.Equal(t, 1, bounded, "the object form sets the bounds")
}
