package flagcheck_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	layoutKeys    = "keys"
	connAudiences = "audiences"
	segBeta       = "beta"
)

// definition converts a segment of a segments document to the definition of the engine. A segment with a
// connection is dynamic and gets the type of a Redis store, which the engine validates like the other store
// types; a static segment is of the type file. The second result is false when a duration does not parse: the
// document validation reports it.
func definition(seg *controlplane.SegmentDefinition) (segment.Definition, bool) {
	def := segment.Definition{
		Name:       seg.Name,
		Type:       segment.TypeFile,
		OnError:    segment.OnError(seg.OnError),
		Mode:       segment.Mode(seg.Mode),
		MissingKey: segment.MissingKey(seg.MissingKey),
		Layout:     segment.Layout(seg.Layout),
	}

	if seg.Connection != "" {
		def.Type = segment.TypeRedis
	}

	if seg.Version == nil {
		return def, true
	}

	spec := &segment.VersionSpec{Value: seg.Version.Value, Key: seg.Version.Key}

	if seg.Version.Interval != "" {
		interval, err := time.ParseDuration(seg.Version.Interval)
		if err != nil {
			return def, false
		}

		spec.Interval = interval
	}

	def.Version = spec

	return def, true
}

// TestSegmentValidationParity runs one table of segments through the validation of the controlplane package and
// through the validation of the engine's definition, so the two cannot drift apart: for the fields that both know,
// both accept or both reject.
func TestSegmentValidationParity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		seg  controlplane.SegmentDefinition
		name string
		want bool
	}{
		{name: "static", seg: controlplane.SegmentDefinition{Name: segBeta, Members: []string{"a"}}, want: true},
		{
			name: "dynamic default",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences},
			want: true,
		},
		{
			name: "lookup keys",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Mode:       "lookup",
				Layout:     layoutKeys,
			},
			want: true,
		},
		{
			name: "snapshot keys",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Mode:       "snapshot",
				Layout:     layoutKeys,
			},
		},
		{
			name: "default mode keys",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, Layout: layoutKeys},
		},
		{
			name: "bad mode",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, Mode: "stream"},
		},
		{
			name: "bad layout",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, Layout: "tree"},
		},
		{
			name: "bad missingKey",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, MissingKey: "empty"},
		},
		{
			name: "missingKey unknown",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, MissingKey: "unknown"},
			want: true,
		},
		{
			name: "bad onError",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, OnError: "maybe"},
		},
		{
			name: "onError member",
			seg:  controlplane.SegmentDefinition{Name: segBeta, Connection: connAudiences, OnError: "member"},
			want: true,
		},
		{name: "upper case name", seg: controlplane.SegmentDefinition{Name: "Beta", Members: []string{}}},
		{name: "empty name", seg: controlplane.SegmentDefinition{Members: []string{}}},
		{
			name: "name with underscore and dash",
			seg:  controlplane.SegmentDefinition{Name: "a_b-c", Members: []string{}},
			want: true,
		},
		{
			name: "version value",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Value: "v1"},
			},
			want: true,
		},
		{
			name: "version key interval",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Key: "k", Interval: "5s"},
			},
			want: true,
		},
		{
			name: "version both",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Value: "v", Key: "k"},
			},
		},
		{
			name: "interval without key",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Interval: "5s"},
			},
		},
		{
			name: "interval too short",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Key: "k", Interval: "1ms"},
			},
		},
		{
			name: "interval too long",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Key: "k", Interval: "48h"},
			},
		},
		{
			name: "interval at the lower bound",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Key: "k", Interval: "100ms"},
			},
			want: true,
		},
		{
			name: "interval at the upper bound",
			seg: controlplane.SegmentDefinition{
				Name:       segBeta,
				Connection: connAudiences,
				Version:    &controlplane.SegmentVersion{Key: "k", Interval: "24h"},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			docErr := controlplane.ValidateSegments(
				&controlplane.SegmentsDocument{Segments: []controlplane.SegmentDefinition{tt.seg}},
			)

			def, ok := definition(&tt.seg)
			engineErr := def.Validate()

			assert.Equal(t, tt.want, docErr == nil, "the controlplane validation: %v", docErr)
			assert.Equal(t, tt.want, ok && engineErr == nil, "the engine validation: %v", engineErr)
		})
	}
}
