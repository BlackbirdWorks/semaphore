package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

func TestUnmarshalFlags_YAMLAuditCases(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		fixture     string
		wantErrText string
		wantFlag    string
		wantVar     string
		opts        []flagspec.ReadOption
	}{
		{
			name:        "merge key alias DAG hits max steps limit",
			fixture:     "yaml_merge_dag.yaml",
			opts:        []flagspec.ReadOption{flagspec.WithMaxSteps(200)},
			wantErrText: "the document is too deep or too large",
		},
		{
			name:        "merge tag with non-merge scalar is not treated as a merge key",
			fixture:     "yaml_merge_literal_key.yaml",
			wantErrText: tkNotString,
		},
		{
			name:        "invalid !!timestamp scalar is rejected",
			fixture:     "yaml_bad_timestamp.yaml",
			wantErrText: "expected a timestamp:",
		},
		{
			name:        "out-of-range !!timestamp scalar is rejected",
			fixture:     "yaml_range_timestamp.yaml",
			wantErrText: "expected a timestamp:",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data := fixture.Read(t, fixturesFS, tt.fixture)
			flags, _, err := flagspec.UnmarshalFlags(data, flagspec.FormatYAML, tt.opts...)

			if tt.wantErrText != "" {
				var derr *flagspec.DecodeError

				require.ErrorAs(t, err, &derr)
				assert.Contains(t, derr.Reason, tt.wantErrText)

				return
			}

			require.NoError(t, err)
			require.Contains(t, flags, tt.wantFlag)
			assert.Contains(t, flags[tt.wantFlag].Variations, tt.wantVar)
		})
	}
}
