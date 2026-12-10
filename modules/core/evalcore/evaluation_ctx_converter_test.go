package evalcore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	companyID     = "company_id"
	companyName   = "company_name"
	goFeatureFlag = "go feature flag"
)

func Test_ConvertEvaluationCtxFromReq(t *testing.T) {
	t.Parallel()

	type fields struct {
		Custom map[string]any
		Key    string
	}

	tests := []struct {
		fields fields
		want   ffcontext.Context
		name   string
	}{
		{
			name: "simple case",
			fields: fields{
				Key: contextKeyUUID(),
				Custom: map[string]any{
					companyName: goFeatureFlag,
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextKeyUUID()).
				AddCustom(companyName, goFeatureFlag).
				Build(),
		},
		{
			name: "should return a float if the value is a float",
			fields: fields{
				Key: contextKeyUUID(),
				Custom: map[string]any{
					companyName: goFeatureFlag,
					companyID:   1.1,
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextKeyUUID()).
				AddCustom(companyName, goFeatureFlag).
				AddCustom(companyID, 1.1).
				Build(),
		},
		{
			name: "should return an int if the value is a float but without decimal",
			fields: fields{
				Key: contextKeyUUID(),
				Custom: map[string]any{
					companyName: goFeatureFlag,
					companyID:   1.0,
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextKeyUUID()).
				AddCustom(companyName, goFeatureFlag).
				AddCustom(companyID, 1).
				Build(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := evalcore.ConvertEvaluationCtxFromRequest(tt.fields.Key, tt.fields.Custom)
			assert.Equal(t, tt.want, got)
		})
	}
}

func contextKeyUUID() string {
	return testsecret.Decode("MjMyM2YzN2ItZWVmNy00YmJjLTg1NmYtN2QxNmM2N2RlM2Fl")
}
