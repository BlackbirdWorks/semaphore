package flagdef_test

import (
	jsonv2 "encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/pkgs/utctime"
)

const (
	hdrTenantName = "x-tenant-id"
	hdrAName      = "x-a"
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
			lists:   &spanattr.AttributeLists{RequestHeaders: []string{hdrTenantName, "Cookie"}},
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

// A header that the operator refuses makes the flag invalid; the error names the header and who refuses it.
func TestInternalFlag_IsValid_OperatorRefusedHeader(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService(flagdef.WithSpanRefusals(spanattr.NewRefusals([]string{"X-Internal"})))
	defer svc.Close()

	err := spanFlag(&spanattr.AttributeLists{RequestHeaders: []string{hdrTenantName, "x-INTERNAL"}}).IsValid(svc)
	require.ErrorIs(t, err, spanattr.ErrOperatorRefused)
	require.ErrorContains(t, err, `requestHeaders[1] "x-INTERNAL": header is refused by the operator`)

	require.NoError(t, spanFlag(&spanattr.AttributeLists{RequestHeaders: []string{hdrTenantName}}).IsValid(svc))

	// without the refusal the same header is allowed
	plain := flagdef.NewService()
	defer plain.Close()

	require.NoError(t, spanFlag(&spanattr.AttributeLists{RequestHeaders: []string{"x-internal"}}).IsValid(plain))
}

// A scheduled step cannot change the span attributes: a step that sets them makes the flag invalid, and names the step.
func TestInternalFlag_IsValid_StepSpanAttributes(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	defer svc.Close()

	date := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	step := func(lists *spanattr.AttributeLists) flagdef.ScheduledStep {
		return flagdef.ScheduledStep{SpanAttributes: lists, Date: utctime.Ptr(date)}
	}

	flag := spanFlag(nil)
	flag.Scheduled = &[]flagdef.ScheduledStep{
		step(nil), step(&spanattr.AttributeLists{RequestHeaders: []string{hdrAName}}),
	}

	err := flag.IsValid(svc)
	require.EqualError(t, err, "span attributes cannot change in a scheduled step: scheduledRollout[1]")

	flag.Scheduled = &[]flagdef.ScheduledStep{step(nil)}
	require.NoError(t, flag.IsValid(svc))
}

// The span attributes are a setting of the relay: the JSON form of the flag (the flag configuration, the hashes of the
// clients) is the same with and without them, and only SameForClients ignores a difference of them.
func TestInternalFlag_SpanAttributes_NotInTheClientForm(t *testing.T) {
	t.Parallel()

	plain := spanFlag(nil)
	spanned := spanFlag(&spanattr.AttributeLists{RequestHeaders: []string{hdrAName}, FlagMetadata: []string{"k"}})

	want, err := jsonv2.Marshal(plain, jsonkit.Wire())
	require.NoError(t, err)

	got, err := jsonv2.Marshal(spanned, jsonkit.Wire())
	require.NoError(t, err)

	assert.Equal(t, string(want), string(got))
	assert.NotContains(t, string(got), "spanAttributes")
	assert.NotContains(t, string(got), hdrAName)

	assert.True(t, plain.SameForClients(spanned))
	assert.False(t, plain.SameDefinition(spanned))
	assert.True(t, spanned.SameDefinition(spanned.DeepCopy()))

	other := spanFlag(nil)
	other.Disable = new(true)

	assert.False(t, plain.SameForClients(other))
	assert.False(t, spanned.SameForClients(nil))
}

func TestInternalFlag_DeepCopy_SpanAttributes(t *testing.T) {
	t.Parallel()

	orig := spanFlag(&spanattr.AttributeLists{RequestHeaders: []string{hdrAName}, FlagMetadata: []string{"k"}})
	cp := orig.DeepCopy()
	assert.Equal(t, orig, cp)

	cp.SpanAttributes.RequestHeaders[0] = "x-changed"
	cp.SpanAttributes.FlagMetadata[0] = changedName
	assert.Equal(t, []string{hdrAName}, orig.SpanAttributes.RequestHeaders)
	assert.Equal(t, []string{"k"}, orig.SpanAttributes.FlagMetadata)

	assert.Nil(t, spanFlag(nil).DeepCopy().SpanAttributes)
}
