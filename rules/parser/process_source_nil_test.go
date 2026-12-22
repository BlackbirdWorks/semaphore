package parser_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

func TestEvaluator_ProcessSource_Nil(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		rule      string
		wantMatch bool
		wantErr   bool
	}{
		{name: "plain rule with nil source", rule: `key eq "alice"`, wantMatch: false, wantErr: true},
		{name: "segment rule with nil source", rule: `key in segment("vip")`, wantMatch: false, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ev, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			require.NotPanics(t, func() {
				ok, evalErr := ev.ProcessSource(nil)
				assert.Equal(t, tt.wantMatch, ok)

				if tt.wantErr {
					assert.Error(t, evalErr)
				} else {
					assert.NoError(t, evalErr)
				}
			})
		})
	}
}
