package exporter_test

import (
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers/zonetest"
)

// The FormattedDate of a template is the creation date in UTC, whatever the zone of the machine.
func TestFormattedDate_IsUTC(t *testing.T) {
	t.Parallel()

	zonetest.Each(t, func(t *testing.T) {
		t.Helper()

		const created = 1893499200 // 2030-01-01T12:00:00Z

		tmpl, err := template.New("t").Parse("{{ .FormattedDate }}")
		require.NoError(t, err)

		feature, err := (&exporter.FeatureEvent{
			Kind: "", ContextKind: "", UserKey: "", CreationDate: created, Key: "", Variation: "", Value: nil,
			Default: false, Version: "", Source: "", Metadata: nil,
		}).FormatInCSV(tmpl)
		require.NoError(t, err)
		assert.Equal(t, "2030-01-01T12:00:00Z", string(feature))

		tracking, err := (&exporter.TrackingEvent{
			Kind: "", ContextKind: "", UserKey: "", CreationDate: created, Key: "", EvaluationContext: nil,
			TrackingDetails: nil,
		}).FormatInCSV(tmpl)
		require.NoError(t, err)
		assert.Equal(t, "2030-01-01T12:00:00Z", string(tracking))
	})
}
