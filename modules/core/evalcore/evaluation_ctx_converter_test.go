package evalcore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	companyID     = "company_id"
	companyName   = "company_name"
	contextUUID   = "2323f37b-eef7-4bbc-856f-7d16c67de3ae"
	goFeatureFlag = "go feature flag"
	bigKey        = "big"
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
				Key: contextUUID,
				Custom: map[string]any{
					companyName: goFeatureFlag,
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom(companyName, goFeatureFlag).
				Build(),
		},
		{
			name: "should return a float if the value is a float",
			fields: fields{
				Key: contextUUID,
				Custom: map[string]any{
					companyName: goFeatureFlag,
					companyID:   1.1,
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom(companyName, goFeatureFlag).
				AddCustom(companyID, 1.1).
				Build(),
		},
		{
			name: "should return an int if the value is a float but without decimal",
			fields: fields{
				Key: contextUUID,
				Custom: map[string]any{
					companyName: goFeatureFlag,
					companyID:   1.0,
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom(companyName, goFeatureFlag).
				AddCustom(companyID, 1).
				Build(),
		},
		{
			name: "should return an int in a nested map too, so that an in list rule reads it",
			fields: fields{
				Key: contextUUID,
				Custom: map[string]any{
					"user": map[string]any{"tier": 2.0, "ratio": 1.5, "deep": map[string]any{"n": 3.0}},
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom("user", map[string]any{"tier": 2, "ratio": 1.5, "deep": map[string]any{"n": 3}}).
				Build(),
		},
		{
			name: "should keep a float that no int holds",
			fields: fields{
				Key: contextUUID,
				Custom: map[string]any{
					bigKey: 0x1p63,
					"nest": map[string]any{bigKey: 0x1p63},
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom(bigKey, 0x1p63).
				AddCustom("nest", map[string]any{bigKey: 0x1p63}).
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
