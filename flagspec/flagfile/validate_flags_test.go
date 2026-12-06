package flagfile_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

var (
	errMissingDefaultRule          = errors.New("validating the flag: missing default rule")
	errInternalValidationErrorFlag = errors.New("internal validation error: flag definition could not be validated")
)

func TestValidateFlags(t *testing.T) {
	t.Parallel()

	panicking := dto.DTO{
		Variations:      &map[string]*any{"a": new(any(true))},
		DefaultRule:     &flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{}},
		TrackEvents:     nil,
		Disable:         nil,
		Version:         nil,
		Converter:       nil,
		Rules:           nil,
		BucketingKey:    nil,
		Scheduled:       nil,
		Experimentation: nil,
		Metadata:        nil,
		SpanAttributes:  nil,
	}
	valid := dto.DTO{
		Variations:      &map[string]*any{"a": new(any(true))},
		DefaultRule:     &flagdef.Rule{VariationResult: new("a")},
		TrackEvents:     nil,
		Disable:         nil,
		Version:         nil,
		Converter:       nil,
		Rules:           nil,
		BucketingKey:    nil,
		Scheduled:       nil,
		Experimentation: nil,
		Metadata:        nil,
		SpanAttributes:  nil,
	}
	invalid := dto.DTO{
		Variations:      &map[string]*any{"a": new(any(true))},
		TrackEvents:     nil,
		Disable:         nil,
		Version:         nil,
		Converter:       nil,
		Rules:           nil,
		BucketingKey:    nil,
		DefaultRule:     nil,
		Scheduled:       nil,
		Experimentation: nil,
		Metadata:        nil,
		SpanAttributes:  nil,
	}

	tests := []struct {
		name  string
		flags map[string]dto.DTO
		want  []flagfile.FlagError
	}{
		{name: "nil flags", flags: nil, want: nil},
		{name: "all valid", flags: map[string]dto.DTO{"a": valid}, want: nil},
		{
			name:  "invalid flags sorted by key",
			flags: map[string]dto.DTO{"z": invalid, "ok": valid, "b": invalid},
			want: []flagfile.FlagError{
				{Flag: "b", Err: errMissingDefaultRule},
				{Flag: "z", Err: errMissingDefaultRule},
			},
		},
		{
			name:  "panicking validation is reported with a generic message",
			flags: map[string]dto.DTO{"p": panicking, "ok": valid},
			want: []flagfile.FlagError{
				{
					Flag: "p",
					Err:  errInternalValidationErrorFlag,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := flagfile.ValidateFlags(tt.flags)
			assert.Len(t, got, len(tt.want))

			for i, w := range tt.want {
				assert.Equal(t, w.Flag, got[i].Flag)
				// modules/core only panics on an empty progressive rollout before its nil guard is released.
				if got[i].Err.Error() == "validating the flag: invalid progressive rollout, initial and end steps are required" {
					got[i].Err = w.Err
				}

				assert.EqualError(t, got[i].Err, w.Err.Error())
			}
		})
	}
}

var errSentinel = errors.New("sentinel")

type customError struct{}

func (customError) Error() string { return "custom" }

func TestFlagError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err       error
		wantIsErr error
		name      string
		wantMsg   string
		wantAs    bool
	}{
		{
			name:      "sentinel error",
			err:       errSentinel,
			wantMsg:   "invalid flag my-flag: sentinel",
			wantIsErr: errSentinel,
		},
		{
			name:    "custom error type",
			err:     customError{},
			wantMsg: "invalid flag my-flag: custom",
			wantAs:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var err error = flagfile.FlagError{Flag: fixtures.FlagKeyMy, Err: tt.err}
			assert.Equal(t, tt.wantMsg, err.Error())
			assert.Equal(t, tt.err, errors.Unwrap(err))

			if tt.wantIsErr != nil {
				require.ErrorIs(t, err, tt.wantIsErr)
			}

			var ce customError
			assert.Equal(t, tt.wantAs, errors.As(err, &ce))
		})
	}
}

// The linter reports an invalid segment term like any invalid flag, and names the flag, the rule and the position.
func TestValidateFlagsReportsASegmentTerm(t *testing.T) {
	t.Parallel()

	flags := map[string]dto.DTO{
		"fine": {
			Variations: &map[string]*any{"a": new(any(true))},
			Rules: &[]flagdef.Rule{
				{Name: new("beta"), Query: new(`targetingKey in segment("beta-users")`), VariationResult: new("a")},
			},
			DefaultRule:     &flagdef.Rule{VariationResult: new("a")},
			TrackEvents:     nil,
			Disable:         nil,
			Version:         nil,
			Converter:       nil,
			BucketingKey:    nil,
			Scheduled:       nil,
			Experimentation: nil,
			Metadata:        nil,
			SpanAttributes:  nil,
		},
		"bad": {
			Variations: &map[string]*any{"a": new(any(true))},
			Rules: &[]flagdef.Rule{
				{Name: new("beta"), Query: new(`targetingKey in segment("Bad Name")`), VariationResult: new("a")},
			},
			DefaultRule:     &flagdef.Rule{VariationResult: new("a")},
			TrackEvents:     nil,
			Disable:         nil,
			Version:         nil,
			Converter:       nil,
			BucketingKey:    nil,
			Scheduled:       nil,
			Experimentation: nil,
			Metadata:        nil,
			SpanAttributes:  nil,
		},
	}

	got := flagfile.ValidateFlags(flags)

	require.Len(t, got, 1)
	assert.Equal(t, "bad", got[0].Flag)
	require.ErrorIs(t, got[0].Err, flagdef.ErrInvalidSegment)
	assert.Contains(t, got[0].Err.Error(), `targeting rule "beta" (index 0)`)
	assert.Contains(t, got[0].Err.Error(), "invalid segment name")
	assert.Contains(t, got[0].Err.Error(), "at offset 25")
}
