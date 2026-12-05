package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

func spanFlag(lists *spanattr.AttributeLists) *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations:     &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
		DefaultRule:    &flagdef.Rule{VariationResult: new("on")},
		SpanAttributes: lists,
	}
}

func TestInternalFlag_IsValid_SpanAttributes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		lists   *spanattr.AttributeLists
		name    string
		wantErr string
	}{
		{name: "none"},
		{
			name:  "allowed",
			lists: &spanattr.AttributeLists{RequestHeaders: []string{"X-Tenant-Id"}, FlagMetadata: []string{teamPlan}},
		},
		{
			name:    "a credential header",
			lists:   &spanattr.AttributeLists{RequestHeaders: []string{"x-tenant-id", "Cookie"}},
			wantErr: `spanAttributes: requestHeaders[1] "Cookie": header is refused, it carries credentials`,
		},
		{
			name:    "a wildcard",
			lists:   &spanattr.AttributeLists{RequestHeaders: []string{"*"}},
			wantErr: `spanAttributes: requestHeaders[0] "*": not a header name: wildcards are not allowed`,
		},
		{
			name:    "an empty key",
			lists:   &spanattr.AttributeLists{FlagMetadata: []string{""}},
			wantErr: `spanAttributes: flagMetadata[0] "": empty metadata key`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			defer svc.Close()

			err := spanFlag(tt.lists).IsValid(svc)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestInternalFlag_DeepCopy_SpanAttributes(t *testing.T) {
	t.Parallel()

	orig := spanFlag(&spanattr.AttributeLists{RequestHeaders: []string{"x-a"}, FlagMetadata: []string{"k"}})
	cp := orig.DeepCopy()
	assert.Equal(t, orig, cp)

	cp.SpanAttributes.RequestHeaders[0] = "x-changed"
	cp.SpanAttributes.FlagMetadata[0] = changedName
	assert.Equal(t, []string{"x-a"}, orig.SpanAttributes.RequestHeaders)
	assert.Equal(t, []string{"k"}, orig.SpanAttributes.FlagMetadata)

	assert.Nil(t, spanFlag(nil).DeepCopy().SpanAttributes)
}
