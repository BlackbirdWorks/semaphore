package exporter_test

import (
	"testing"
	"text/template"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	floatName                           = "float"
	kindFeatureContextKindAnonymousUser = `{"kind":"feature","contextKind":"anonymousUser","u` +
		`serKey":"ABCD","creationDate":1617970547,"key":"ra`
	randomKeyDefaultVariationJSON = `ndom-key","variation":"Default","value":{"bool":true,` +
		`"float":1.23,"int":1,"string":"string"},"default":fals`
	returnExistingKey = "return existing key"
)

func TestNewFeatureEvent(t *testing.T) {
	t.Parallel()

	type args struct {
		user             ffcontext.Context
		value            any
		exporterMetadata exporter.FeatureEventMetadata
		flagKey          string
		variation        string
		version          string
		source           string
		failed           bool
	}

	tests := []struct {
		want *exporter.FeatureEvent
		name string
		args args
	}{
		{
			name: "anonymous user",
			args: args{
				user: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
					AddCustom(fixtures.Anonymous, true).
					Build(),
				flagKey:   fixtures.UserKeyRandom,
				value:     "YO",
				variation: fixtures.VariationDefault,
				failed:    false,
				version:   "",
				source:    fixtures.SourceServer,
			},
			want: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: clocktest.Instant().Unix(),
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value:        "YO",
				Default:      false,
				Source:       fixtures.SourceServer,
				Version:      "",
				Metadata:     nil,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := clocktest.Instant().Unix()
			got := exporter.NewFeatureEvent(&exporter.FeatureEventParams{
				Context:   tt.args.user,
				FlagKey:   tt.args.flagKey,
				Value:     tt.args.value,
				Variation: tt.args.variation,
				Failed:    tt.args.failed,
				Version:   tt.args.version,
				Source:    tt.args.source,
				Metadata:  tt.args.exporterMetadata,
			})
			after := clocktest.Instant().Unix()

			// The creation date is the wall clock at call time: check the window, then compare the rest.
			assert.GreaterOrEqual(t, got.CreationDate, before)
			assert.LessOrEqual(t, got.CreationDate, after)

			want := *tt.want
			want.CreationDate = got.CreationDate
			gotVal := *got
			assert.Equalf(
				t,
				want,
				gotVal,
				"NewFeatureEvent(%v, %v, %v, %v, %v, %v, %v)",
				tt.args.user,
				tt.args.flagKey,
				tt.args.value,
				tt.args.variation,
				tt.args.failed,
				tt.args.version,
				tt.args.source,
			)
		})
	}
}

func TestFeatureEvent_MarshalInterface(t *testing.T) {
	t.Parallel()

	tests := []struct {
		featureEvent *exporter.FeatureEvent
		want         *exporter.FeatureEvent
		name         string
		wantErr      bool
	}{
		{
			name: "happy path",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value: map[string]any{
					fixtures.StringType: fixtures.StringType,
					fixtures.BoolType:   true,
					floatName:           1.23,
					fixtures.IntType:    1,
				},
				Default:  false,
				Version:  "",
				Source:   "",
				Metadata: nil,
			},
			want: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value:        `{"bool":true,"float":1.23,"int":1,"string":"string"}`,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			},
		},
		{
			name: "marshal failed",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value:        make(chan int),
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			},
			wantErr: true,
		},
		{
			name: "nil value",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			},
			want: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value:        "null",
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			val, err := tt.featureEvent.ConvertValueForParquet()
			if (err != nil) != tt.wantErr {
				assert.Failf(
					t,
					"unexpected error",
					"FeatureEvent.MarshalInterface() error = %v, wantErr %v",
					err,
					tt.wantErr,
				)

				return
			}

			if tt.want != nil {
				assert.Equal(t, tt.want.Value, val)
			}
		})
	}
}

func TestFeatureEvent_FormatInJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		featureEvent *exporter.FeatureEvent
		wantErr      assert.ErrorAssertionFunc
		name         string
		want         string
	}{
		{
			name: "Should not return a metadata field if metadata is empty",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value: map[string]any{
					fixtures.StringType: fixtures.StringType,
					fixtures.BoolType:   true,
					floatName:           1.23,
					fixtures.IntType:    1,
				},
				Default:  false,
				Metadata: map[string]any{},
				Version:  "",
				Source:   "",
			},
			want: kindFeatureContextKindAnonymousUser +
				randomKeyDefaultVariationJSON +
				`e,"version":"","source":""}`,
			wantErr: assert.NoError,
		},
		{
			name: "Should not return a metadata field if metadata is nil",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value: map[string]any{
					fixtures.StringType: fixtures.StringType,
					fixtures.BoolType:   true,
					floatName:           1.23,
					fixtures.IntType:    1,
				},
				Default:  false,
				Version:  "",
				Source:   "",
				Metadata: nil,
			},
			want: kindFeatureContextKindAnonymousUser +
				randomKeyDefaultVariationJSON +
				`e,"version":"","source":""}`,
			wantErr: assert.NoError,
		},
		{
			name: "Should return a metadata field if metadata is not empty",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value: map[string]any{
					fixtures.StringType: fixtures.StringType,
					fixtures.BoolType:   true,
					floatName:           1.23,
					fixtures.IntType:    1,
				},
				Default: false,
				Metadata: map[string]any{
					"metadata1": "metadata1",
					"metadata2": 24,
					"metadata3": true,
				},
				Version: "",
				Source:  "",
			},
			want: kindFeatureContextKindAnonymousUser +
				randomKeyDefaultVariationJSON +
				`e,"version":"","source":"","metadata":{"metadata1":"metadata1","metadata2":24,"metadata3":true}}`,
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.featureEvent.FormatInJSON()
			tt.wantErr(t, err)

			if err == nil {
				assert.JSONEq(t, tt.want, string(got))
			}
		})
	}
}

func TestFeatureEvent_GetKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		featureEvent *exporter.FeatureEvent
		want         string
	}{
		{
			name: returnExistingKey,
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value: map[string]any{
					fixtures.StringType: fixtures.StringType,
					fixtures.BoolType:   true,
					floatName:           1.23,
					fixtures.IntType:    1,
				},
				Default:  false,
				Version:  "",
				Source:   "",
				Metadata: nil,
			},
			want: fixtures.UserKeyRandom,
		},
		{
			name: "empty key",
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          "",
				Variation:    fixtures.VariationDefault,
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			},
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.featureEvent.GetKey())
		})
	}
}

func TestFeatureEvent_GetUserKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		featureEvent *exporter.FeatureEvent
		want         string
	}{
		{
			name: returnExistingKey,
			featureEvent: &exporter.FeatureEvent{
				Kind:         fixtures.KindFeature,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				Variation:    fixtures.VariationDefault,
				Value: map[string]any{
					fixtures.StringType: fixtures.StringType,
					fixtures.BoolType:   true,
					floatName:           1.23,
					fixtures.IntType:    1,
				},
				Default:  false,
				Version:  "",
				Source:   "",
				Metadata: nil,
			},
			want: fixtures.UserKeyABCD,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.featureEvent.GetUserKey())
		})
	}
}

const (
	eventName = "event"
)

func TestTrackingEvent_FormatInCSV(t *testing.T) {
	t.Parallel()

	tests := []struct {
		trackingEvent *exporter.TrackingEvent
		wantErr       assert.ErrorAssertionFunc
		name          string
		template      string
		want          string
	}{
		{
			name: "Should return a marshalled JSON string of the tracking event",
			trackingEvent: &exporter.TrackingEvent{
				Kind:              fixtures.KindTracking,
				ContextKind:       fixtures.UserKeyAnonymous,
				UserKey:           fixtures.UserKeyABCD,
				CreationDate:      1617970547,
				Key:               fixtures.UserKeyRandom,
				EvaluationContext: map[string]any{fixtures.TargetingKeyAttribute: fixtures.UserKeyABCD},
				TrackingDetails: map[string]any{
					eventName: fixtures.Numeric123,
				},
			},
			template: `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .EvaluationContext}};{{ .TrackingD` +
				`etails}}`,
			want:    `tracking;anonymousUser;ABCD;1617970547;map[targetingKey:ABCD];map[event:123]`,
			wantErr: assert.NoError,
		},
		{
			name: "Should return a marshalled JSON string of the tracking event with evaluation context attributes",
			trackingEvent: &exporter.TrackingEvent{
				Kind:         fixtures.KindTracking,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				EvaluationContext: map[string]any{
					fixtures.TargetingKeyAttribute: fixtures.UserKeyABCD,
					fixtures.PlaceholderToto:       123,
				},
				TrackingDetails: map[string]any{
					eventName: fixtures.Numeric123,
				},
			},
			template: `{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .EvaluationContext}};{{ .TrackingD` +
				`etails}}`,
			want:    `tracking;anonymousUser;ABCD;1617970547;map[targetingKey:ABCD toto:123];map[event:123]`,
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			csvTemplate, err := template.New("test").Parse(tt.template)
			require.NoError(t, err)
			got, err := tt.trackingEvent.FormatInCSV(csvTemplate)
			tt.wantErr(t, err)

			if err == nil {
				assert.Equal(t, tt.want, string(got))
			}
		})
	}
}

func TestTrackingEvent_FormatInJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		trackingEvent *exporter.TrackingEvent
		wantErr       assert.ErrorAssertionFunc
		name          string
		want          string
	}{
		{
			name: "Should return a marshalled JSON string of the tracking event",
			trackingEvent: &exporter.TrackingEvent{
				Kind:              fixtures.KindTracking,
				ContextKind:       fixtures.UserKeyAnonymous,
				UserKey:           fixtures.UserKeyABCD,
				CreationDate:      1617970547,
				Key:               fixtures.UserKeyRandom,
				EvaluationContext: map[string]any{fixtures.TargetingKeyAttribute: fixtures.UserKeyABCD},
				TrackingDetails: map[string]any{
					eventName: fixtures.Numeric123,
				},
			},
			want: `{"kind":"tracking","contextKind":"anonymousUser","userKey":"ABCD","creationDate":1617970547,"key":"r` +
				`andom-key","evaluationContext":{"targetingKey":"ABCD"},"trackingEventDetails":{"event":"123"}}`,
			wantErr: assert.NoError,
		},
		{
			name: "Should return a marshalled JSON string of the tracking event with evaluation context attributes",
			trackingEvent: &exporter.TrackingEvent{
				Kind:         fixtures.KindTracking,
				ContextKind:  fixtures.UserKeyAnonymous,
				UserKey:      fixtures.UserKeyABCD,
				CreationDate: 1617970547,
				Key:          fixtures.UserKeyRandom,
				EvaluationContext: map[string]any{
					fixtures.TargetingKeyAttribute: fixtures.UserKeyABCD,
					fixtures.PlaceholderToto:       123,
				},
				TrackingDetails: map[string]any{
					eventName: fixtures.Numeric123,
				},
			},
			want: `{"kind":"tracking","contextKind":"anonymousUser","userKey":"ABCD","creationDate":1617970547,"key":"r` +
				`andom-key","evaluationContext":{"targetingKey":"ABCD","toto":123},"trackingEventDetails":{"event":"123"}}`,
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.trackingEvent.FormatInJSON()
			tt.wantErr(t, err)

			if err == nil {
				assert.JSONEq(t, tt.want, string(got))
			}
		})
	}
}

func TestTrackingEvent_GetKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		trackingEvent *exporter.TrackingEvent
		want          string
	}{
		{
			name: returnExistingKey,
			trackingEvent: &exporter.TrackingEvent{
				Kind:              fixtures.KindTracking,
				ContextKind:       fixtures.UserKeyAnonymous,
				UserKey:           fixtures.UserKeyABCD,
				CreationDate:      1617970547,
				Key:               fixtures.UserKeyRandom,
				EvaluationContext: nil,
				TrackingDetails:   nil,
			},
			want: fixtures.UserKeyRandom,
		},
		{
			name: "empty key",
			trackingEvent: &exporter.TrackingEvent{
				Kind:              fixtures.KindTracking,
				ContextKind:       fixtures.UserKeyAnonymous,
				UserKey:           fixtures.UserKeyABCD,
				CreationDate:      1617970547,
				Key:               "",
				EvaluationContext: nil,
				TrackingDetails:   nil,
			},
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.trackingEvent.GetKey())
		})
	}
}

func TestTrackingEvent_GetUserKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		trackingEvent *exporter.TrackingEvent
		want          string
	}{
		{
			name: returnExistingKey,
			trackingEvent: &exporter.TrackingEvent{
				Kind:              fixtures.KindTracking,
				ContextKind:       fixtures.UserKeyAnonymous,
				UserKey:           fixtures.UserKeyABCD,
				CreationDate:      1617970547,
				Key:               fixtures.UserKeyRandom,
				EvaluationContext: nil,
				TrackingDetails:   nil,
			},
			want: fixtures.UserKeyABCD,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.trackingEvent.GetUserKey())
		})
	}
}
