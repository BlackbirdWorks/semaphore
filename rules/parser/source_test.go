package parser_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	rulePlanPro        = `plan eq "pro"`
	rulePlanAndSegment = `plan eq "pro" and targetingKey in segment("s")`
	planFree           = "free"
)

// layeredSource is a Source that is not a map: it answers a name from its own values first, then from the base.
type layeredSource struct {
	top  map[string]any
	base map[string]any
}

func (s layeredSource) Attribute(name string) any {
	if value, ok := s.top[name]; ok {
		return value
	}

	return s.base[name]
}

func TestSource_ProcessSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		source parser.Source
		name   string
		rule   string
		want   bool
	}{
		{
			name: "map source hit", rule: rulePlanPro, want: true,
			source: parser.MapSource{attrPlan: planPro},
		},
		{
			name: "map source miss", rule: rulePlanPro, want: false,
			source: parser.MapSource{attrPlan: planFree},
		},
		{
			name: "nil map source", rule: rulePlanPro, want: false,
			source: parser.MapSource(nil),
		},
		{
			name: "layered source reads the top first", rule: `plan eq "pro" and age gt 18`, want: true,
			source: layeredSource{
				top: map[string]any{attrPlan: planPro}, base: map[string]any{attrAge: 30, attrPlan: "x"},
			},
		},
		{
			name: "layered source falls to the base", rule: rulePlanPro, want: true,
			source: layeredSource{top: map[string]any{}, base: map[string]any{attrPlan: planPro}},
		},
		{
			name: "nested map is read from the first segment", rule: `user.plan eq "pro"`, want: true,
			source: layeredSource{top: map[string]any{attrUser: map[string]any{attrPlan: planPro}}},
		},
		{
			name: "int and float compare equal", rule: `age eq 30`, want: true,
			source: parser.MapSource{attrAge: 30.0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			got, err := eval.ProcessSource(tt.source)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSource_ProcessSegmentsSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		source parser.Source
		name   string
		rule   string
		states []parser.SegmentState
		want   parser.Match
	}{
		{
			name: "member", rule: ruleSegmentS, want: parser.MatchYes,
			source: layeredSource{top: map[string]any{attrTargetingKey: "k"}},
			states: []parser.SegmentState{parser.SegmentMember},
		},
		{
			name: "not member", rule: ruleSegmentS, want: parser.MatchNo,
			source: parser.MapSource{attrTargetingKey: "k"},
			states: []parser.SegmentState{parser.SegmentNotMember},
		},
		{
			name: "unknown", rule: ruleSegmentS, want: parser.MatchUnknown,
			source: parser.MapSource{attrTargetingKey: "k"},
			states: []parser.SegmentState{parser.SegmentUnknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			got, err := eval.ProcessSegmentsSource(tt.source, tt.states)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			// the map form of the same attributes gives the same answer
			if items, ok := tt.source.(parser.MapSource); ok {
				again, mapErr := eval.ProcessSegments(items, tt.states)
				require.NoError(t, mapErr)
				assert.Equal(t, tt.want, again)
			}
		})
	}
}

func TestSource_ProcessUntilSegmentSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		source      parser.Source
		name        string
		rule        string
		wantMatch   bool
		wantReached bool
	}{
		{
			name: "no segment term: decided", rule: rulePlanPro, wantMatch: true, wantReached: false,
			source: layeredSource{top: map[string]any{attrPlan: planPro}},
		},
		{
			name: "no segment term: false", rule: rulePlanPro, wantMatch: false, wantReached: false,
			source: parser.MapSource{attrPlan: planFree},
		},
		{
			name: "segment term reached", rule: ruleSegmentS, wantMatch: false, wantReached: true,
			source: parser.MapSource{attrTargetingKey: "k"},
		},
		{
			name: "segment term skipped by an earlier false", rule: rulePlanAndSegment,
			wantMatch: false, wantReached: false, source: parser.MapSource{attrPlan: planFree},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			match, reached, err := eval.ProcessUntilSegmentSource(tt.source)
			require.NoError(t, err)
			assert.Equal(t, tt.wantReached, reached)

			if !reached {
				assert.Equal(t, tt.wantMatch, match)
			}

			if items, ok := tt.source.(parser.MapSource); ok {
				match2, reached2, mapErr := eval.ProcessUntilSegment(items)
				require.NoError(t, mapErr)
				assert.Equal(t, reached, reached2)
				assert.Equal(t, match, match2)
			}
		})
	}
}

func TestSource_ProcessDebugReadsAMap(t *testing.T) {
	t.Parallel()

	eval, err := parser.NewEvaluator(rulePlanPro)
	require.NoError(t, err)

	match, debug, err := eval.ProcessDebug(map[string]any{attrPlan: planPro})
	require.NoError(t, err)
	assert.True(t, match)
	assert.Nil(t, debug)
}

func TestMapSource_Attribute(t *testing.T) {
	t.Parallel()

	source := parser.MapSource{attrPlan: planPro}

	assert.Equal(t, planPro, source.Attribute(attrPlan))
	assert.Nil(t, source.Attribute("missing"))
}
