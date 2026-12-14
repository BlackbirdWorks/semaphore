package dto_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/flagspec"
)

const (
	bucketKey     = "bucketKey"
	keyEqKeyTwo   = "key eq \"key2\""
	keyEqKeyThree = "key eq \"key3\""
	ruleThree     = "rule3"
)

// allRules are the three rules of the "all fields" rows: a percentage, a progressive rollout and a variation.
func allRules() *[]flagdef.Rule {
	return &[]flagdef.Rule{
		{
			Name:        new(fixtures.RuleOne),
			Query:       new(fixtures.QueryKeyEqKey),
			Percentages: &map[string]float64{fixtures.VarTrue: 100, fixtures.VarFalse: 0},
		},
		{
			Name:  new(fixtures.RuleTwo),
			Query: new(keyEqKeyTwo),
			ProgressiveRollout: &flagdef.ProgressiveRollout{
				Initial: &flagdef.ProgressiveRolloutStep{
					Variation:  new(fixtures.VarOne),
					Percentage: new(float64(30)),
					Date:       flagspec.UTCPtr(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
				},
				End: &flagdef.ProgressiveRolloutStep{
					Variation:  new(fixtures.VarTwo),
					Percentage: new(float64(70)),
					Date:       flagspec.UTCPtr(time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC)),
				},
			},
		},
		{
			Name:            new(ruleThree),
			Query:           new(keyEqKeyThree),
			VariationResult: new(fixtures.VarTwo),
		},
	}
}

// scheduledSteps is the one scheduled step of the "all fields" rows.
func scheduledSteps() *[]flagdef.ScheduledStep {
	return &[]flagdef.ScheduledStep{
		{
			Date: flagspec.UTCPtr(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
			DefaultRule: &flagdef.Rule{
				VariationResult: new(fixtures.VarTwo),
			},
		},
	}
}

func TestConvertV1DtoToInternalFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input    dto.DTO
		expected flagdef.InternalFlag
		name     string
	}{
		{
			name: "all fields set",
			input: dto.DTO{
				Converter:    nil,
				BucketingKey: new(bucketKey),
				Variations: &map[string]*any{
					fixtures.VarOne: new(any(fixtures.VarOne)),
					fixtures.VarTwo: new(any(fixtures.VarTwo)),
				},
				Rules: allRules(),
				DefaultRule: &flagdef.Rule{
					VariationResult: new(fixtures.VarOne),
				},
				Scheduled: scheduledSteps(),
				Experimentation: &dto.ExperimentationDto{
					Start: flagspec.UTCPtr(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
					End:   flagspec.UTCPtr(time.Date(2022, 1, 2, 0, 0, 0, 0, time.UTC)),
				},
				Metadata:       &map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
				TrackEvents:    new(true),
				Disable:        new(false),
				Version:        new("v1"),
				SpanAttributes: nil,
			},
			expected: flagdef.InternalFlag{
				BucketingKey: new(bucketKey),
				Variations: &map[string]*any{
					fixtures.VarOne: new(any(fixtures.VarOne)),
					fixtures.VarTwo: new(any(fixtures.VarTwo)),
				},
				Rules: allRules(),
				DefaultRule: &flagdef.Rule{
					VariationResult: new(fixtures.VarOne),
				},
				TrackEvents: new(true),
				Disable:     new(false),
				Version:     new("v1"),
				Scheduled:   scheduledSteps(),
				Experimentation: &flagdef.ExperimentationRollout{
					Start: flagspec.UTCPtr(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
					End:   flagspec.UTCPtr(time.Date(2022, 1, 2, 0, 0, 0, 0, time.UTC)),
				},
				Metadata: &map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
			},
		},
		{
			name: "nil input",
			input: dto.DTO{
				TrackEvents:     nil,
				Disable:         nil,
				Version:         nil,
				Converter:       nil,
				Variations:      nil,
				Rules:           nil,
				BucketingKey:    nil,
				DefaultRule:     nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			},
			expected: flagdef.InternalFlag{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := tt.input.Convert()
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestConvertInternalFlagToDto(t *testing.T) {
	t.Parallel()

	tests := []struct {
		expected dto.DTO
		input    flagdef.InternalFlag
		name     string
	}{
		{
			name: "all fields set",
			input: flagdef.InternalFlag{
				BucketingKey: new(bucketKey),
				Variations: &map[string]*any{
					fixtures.VarOne: new(any(fixtures.VarOne)),
					fixtures.VarTwo: new(any(fixtures.VarTwo)),
				},
				Rules: allRules(),
				DefaultRule: &flagdef.Rule{
					VariationResult: new(fixtures.VarOne),
				},
				Scheduled: scheduledSteps(),
				Experimentation: &flagdef.ExperimentationRollout{
					Start: flagspec.UTCPtr(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
					End:   flagspec.UTCPtr(time.Date(2022, 1, 2, 0, 0, 0, 0, time.UTC)),
				},
				Metadata:    &map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
				TrackEvents: new(true),
				Disable:     new(false),
				Version:     new("v1"),
			},
			expected: dto.DTO{
				Converter:    nil,
				BucketingKey: new(bucketKey),
				Variations: &map[string]*any{
					fixtures.VarOne: new(any(fixtures.VarOne)),
					fixtures.VarTwo: new(any(fixtures.VarTwo)),
				},
				Rules: allRules(),
				DefaultRule: &flagdef.Rule{
					VariationResult: new(fixtures.VarOne),
				},
				Scheduled: scheduledSteps(),
				Experimentation: &dto.ExperimentationDto{
					Start: flagspec.UTCPtr(time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)),
					End:   flagspec.UTCPtr(time.Date(2022, 1, 2, 0, 0, 0, 0, time.UTC)),
				},
				Metadata:       &map[string]any{fixtures.MetadataKey: fixtures.MetadataValue},
				TrackEvents:    new(true),
				Disable:        new(false),
				Version:        new("v1"),
				SpanAttributes: nil,
			},
		},
		{
			name: "nil experimentation",
			input: flagdef.InternalFlag{
				Experimentation: nil,
				Version:         new("v1"),
			},
			expected: dto.DTO{
				Version:         new("v1"),
				TrackEvents:     nil,
				Disable:         nil,
				Converter:       nil,
				Variations:      nil,
				Rules:           nil,
				BucketingKey:    nil,
				DefaultRule:     nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			},
		},
		{
			name:  "empty input",
			input: flagdef.InternalFlag{},
			expected: dto.DTO{
				TrackEvents:     nil,
				Disable:         nil,
				Version:         nil,
				Converter:       nil,
				Variations:      nil,
				Rules:           nil,
				BucketingKey:    nil,
				DefaultRule:     nil,
				Scheduled:       nil,
				Experimentation: nil,
				Metadata:        nil,
				SpanAttributes:  nil,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := dto.ConvertInternalFlagToDto(&tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}
