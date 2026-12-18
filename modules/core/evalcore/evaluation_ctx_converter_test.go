package evalcore_test

import (
	"sync"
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
	tierKey       = "tier"
	userKey       = "user"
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
					userKey: map[string]any{tierKey: 2.0, "ratio": 1.5, "deep": map[string]any{"n": 3.0}},
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom(userKey, map[string]any{tierKey: 2, "ratio": 1.5, "deep": map[string]any{"n": 3}}).
				Build(),
		},
		{
			name: "should return an int in a list, and in a map in a list",
			fields: fields{
				Key: contextUUID,
				Custom: map[string]any{
					"ids":   []any{1.0, 2.5, "x", 3.0},
					"teams": []any{map[string]any{"id": 7.0}, []any{8.0}},
				},
			},
			want: ffcontext.
				NewEvaluationContextBuilder(contextUUID).
				AddCustom("ids", []any{1, 2.5, "x", 3}).
				AddCustom("teams", []any{map[string]any{"id": 7}, []any{8}}).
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

// A value below the depth bound stays as the request gave it, and the walk ends there.
func Test_ConvertEvaluationCtxFromReq_DepthBound(t *testing.T) {
	t.Parallel()

	const levels = 40

	deepest := map[string]any{"n": 5.0}

	var nested any = deepest

	for range levels {
		nested = map[string]any{"in": nested}
	}

	got := evalcore.ConvertEvaluationCtxFromRequest(contextUUID, map[string]any{"top": 1.0, "in": nested})

	assert.Equal(t, map[string]any{"n": 5.0}, deepest)
	assert.Equal(t, 1, evalcore.ContextToMap(got)["top"])
}

// Evaluations that share one flag set convert each its own request map: nothing the flag holds is written.
func Test_ConvertEvaluationCtxFromReq_Concurrent(t *testing.T) {
	t.Parallel()

	var wg sync.WaitGroup

	for range 16 {
		wg.Go(func() {
			ctx := evalcore.ConvertEvaluationCtxFromRequest(contextUUID, map[string]any{
				"ids": []any{1.0, 2.0}, "team": map[string]any{"id": 7.0},
			})
			assert.Equal(t, []any{1, 2}, evalcore.ContextToMap(ctx)["ids"])
		})
	}

	wg.Wait()
}
