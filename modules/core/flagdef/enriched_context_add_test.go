package flagdef_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// An attribute added to an enriched view is read by IsAnonymous and ExtractProtectedFields, as one of the enrichment
// is.
func TestEnrichedContext_AddCustomAttribute(t *testing.T) {
	t.Parallel()

	date := time.Date(2030, time.January, 1, 0, 0, 0, 0, time.UTC)
	protected := ffcontext.ContextSpecifics{CurrentDateTime: &date}

	tests := []struct {
		value         any
		name          string
		attribute     string
		wantAnonymous bool
		wantDate      bool
	}{
		{name: "anonymous attribute", attribute: anonymousAttr, value: true, wantAnonymous: true},
		{name: "protected fields", attribute: ffcontext.ReservedKey, value: protected, wantDate: true},
		{name: "legacy protected fields", attribute: ffcontext.LegacyReservedKey, value: protected, wantDate: true},
		{name: "another attribute", attribute: planAttr, value: proPlan},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			view := flagdef.NewEnrichedContext(ffcontext.NewEvaluationContext("user"), map[string]any{"env": "prod"})
			view.AddCustomAttribute(tt.attribute, tt.value)

			assert.Equal(t, tt.wantAnonymous, view.IsAnonymous())
			assert.Equal(t, tt.wantDate, view.ExtractProtectedFields().CurrentDateTime != nil)
		})
	}
}
