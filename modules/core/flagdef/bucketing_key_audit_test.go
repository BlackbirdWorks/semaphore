package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func TestInternalFlag_EmptyBucketingKeyChecksTargetingKey(t *testing.T) {
	t.Parallel()

	empty := ""
	custom := "org.id"
	percentage := float64(50)

	tests := []struct {
		bucketingKey  *string
		name          string
		wantErrSubstr string
	}{
		{name: "nil bucketing key checks targeting key", bucketingKey: nil, wantErrSubstr: targetingKey},
		{name: "explicit empty bucketing key checks targeting key", bucketingKey: &empty, wantErrSubstr: targetingKey},
		{name: "missing custom bucketing key fails lookup", bucketingKey: &custom, wantErrSubstr: "bucketingKey"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := &flagdef.InternalFlag{
				BucketingKey: tt.bucketingKey,
				Variations:   &map[string]*any{},
				DefaultRule: &flagdef.Rule{
					Percentages: &map[string]float64{"a": percentage, "b": percentage},
				},
			}

			ctx := ffcontext.NewEvaluationContextBuilder("").Build()
			_, err := flag.GetBucketingKeyValue(ctx)
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantErrSubstr)
		})
	}
}
