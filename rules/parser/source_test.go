package parser_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	customValue        = "custom"
	rulePlanPro        = `plan eq "pro"`
	rulePlanAndSegment = `plan eq "pro" and targetingKey in segment("s")`
	planFree           = "free"
	ruleKeyK1          = `key eq "k1"`
)

func TestSource_ProcessSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		rule   string
		source parser.Source
		want   bool
	}{
		{
			name: "map source hit", rule: rulePlanPro, want: true,
			source: parser.Source{Attrs: map[string]any{attrPlan: planPro}},
		},
		{
			name: "map source miss", rule: rulePlanPro, want: false,
			source: parser.Source{Attrs: map[string]any{attrPlan: planFree}},
		},
		{
			name: "nil map source", rule: rulePlanPro, want: false,
			source: parser.Source{},
		},
		{
			name: "layered source reads the top first", rule: `plan eq "pro" and age gt 18`, want: true,
			source: parser.Source{Attrs: map[string]any{attrPlan: planPro, attrAge: 30}},
		},
		{
			name: "map source of one name", rule: rulePlanPro, want: true,
			source: parser.Source{Attrs: map[string]any{attrPlan: planPro}},
		},
		{
			name: "nested map is read from the first segment", rule: `user.plan eq "pro"`, want: true,
			source: parser.Source{Attrs: map[string]any{attrUser: map[string]any{attrPlan: planPro}}},
		},
		{
			name: "int and float compare equal", rule: `age eq 30`, want: true,
			source: parser.Source{Attrs: map[string]any{attrAge: 30.0}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			got, err := eval.ProcessSource(&tt.source)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSource_ProcessSegmentsSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		attrs  map[string]any
		name   string
		rule   string
		states []parser.SegmentState
		want   parser.Match
	}{
		{
			name: "member", rule: ruleSegmentS, want: parser.MatchYes,
			attrs:  map[string]any{attrTargetingKey: "k"},
			states: []parser.SegmentState{parser.SegmentMember},
		},
		{
			name: "not member", rule: ruleSegmentS, want: parser.MatchNo,
			attrs:  map[string]any{attrTargetingKey: "k"},
			states: []parser.SegmentState{parser.SegmentNotMember},
		},
		{
			name: "unknown", rule: ruleSegmentS, want: parser.MatchUnknown,
			attrs:  map[string]any{attrTargetingKey: "k"},
			states: []parser.SegmentState{parser.SegmentUnknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := parser.MapSource(tt.attrs)

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			got, err := eval.ProcessSegmentsSource(&source, tt.states)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			// the map form of the same attributes gives the same answer
			if items := tt.attrs; items != nil {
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
		name        string
		rule        string
		source      parser.Source
		wantMatch   bool
		wantReached bool
	}{
		{
			name: "no segment term: decided", rule: rulePlanPro, wantMatch: true, wantReached: false,
			source: parser.Source{Attrs: map[string]any{attrPlan: planPro}},
		},
		{
			name: "no segment term: false", rule: rulePlanPro, wantMatch: false, wantReached: false,
			source: parser.Source{Attrs: map[string]any{attrPlan: planFree}},
		},
		{
			name: "segment term reached", rule: ruleSegmentS, wantMatch: false, wantReached: true,
			source: parser.Source{Attrs: map[string]any{attrTargetingKey: "k"}},
		},
		{
			name: "segment term skipped by an earlier false", rule: rulePlanAndSegment,
			wantMatch: false, wantReached: false, source: parser.Source{Attrs: map[string]any{attrPlan: planFree}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			match, reached, err := eval.ProcessUntilSegmentSource(&tt.source)
			require.NoError(t, err)
			assert.Equal(t, tt.wantReached, reached)

			if !reached {
				assert.Equal(t, tt.wantMatch, match)
			}

			if items := tt.source.Attrs; items != nil {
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

func TestSource_Attribute(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   any
		name   string
		attr   string
		source parser.Source
	}{
		{name: "map hit", source: parser.MapSource(map[string]any{attrPlan: planPro}), attr: attrPlan, want: planPro},
		{name: "map miss", source: parser.MapSource(map[string]any{attrPlan: planPro}), attr: "missing", want: nil},
		{name: "nil map", source: parser.Source{}, attr: attrPlan, want: nil},
		{
			name: "reserved key", attr: attrKey, want: "k1",
			source: parser.Source{Attrs: map[string]any{attrKey: customValue}, Key: "k1", Reserved: true},
		},
		{
			name: "reserved targetingKey", attr: attrTargetingKey, want: "k1",
			source: parser.Source{Key: "k1", Reserved: true},
		},
		{
			name: "reserved anonymous", attr: "anonymous", want: true,
			source: parser.Source{Anonymous: true, Reserved: true},
		},
		{
			name: "reserved other name reads the map", attr: attrPlan, want: planPro,
			source: parser.Source{Attrs: map[string]any{attrPlan: planPro}, Key: "k1", Reserved: true},
		},
		{
			name: "reserved key through a shared box", attr: attrTargetingKey, want: "k1",
			source: parser.Source{Key: "k1", Reserved: true, Box: &parser.KeyBox{}},
		},
		{
			name: "not reserved: key is read from the map", attr: attrKey, want: customValue,
			source: parser.Source{Attrs: map[string]any{attrKey: customValue}, Key: "k1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.source.Attribute(tt.attr))
		})
	}
}

// TestSource_RulesInTurnReadTheSameKey evaluates several rules over one Source, as the rules of a flag are: each reads
// the key, whether or not an earlier rule did.
func TestSource_RulesInTurnReadTheSameKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		rules []string
		want  []bool
	}{
		{name: "key then targetingKey", rules: []string{ruleKeyK1, `targetingKey eq "k1"`}, want: []bool{true, true}},
		{
			name: "miss then hit", rules: []string{`key eq "other"`, ruleKeyK1, ruleKeyK1},
			want: []bool{false, true, true},
		},
		{
			name: "a rule that reads no key between", rules: []string{`plan eq "pro"`, ruleKeyK1},
			want: []bool{true, true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := parser.Source{
				Attrs: map[string]any{attrPlan: planPro}, Key: "k1", Reserved: true,
			}

			for i, rule := range tt.rules {
				eval, err := parser.NewEvaluator(rule)
				require.NoError(t, err)

				got, err := eval.ProcessSource(&source)
				require.NoError(t, err)
				assert.Equal(t, tt.want[i], got, rule)
			}
		})
	}
}

// TestKeyBox_SharedBySources evaluates one rule over Sources that share a KeyBox, at the same time, as the flags of a
// request are.
func TestKeyBox_SharedBySources(t *testing.T) {
	t.Parallel()

	eval, err := parser.NewEvaluator(ruleKeyK1)
	require.NoError(t, err)

	box := &parser.KeyBox{}
	results := make(chan bool, 8)

	for range cap(results) {
		go func() {
			source := parser.Source{Key: "k1", Reserved: true, Box: box}
			got, evalErr := eval.ProcessSource(&source)
			assert.NoError(t, evalErr)

			results <- got
		}()
	}

	for range cap(results) {
		assert.True(t, <-results)
	}
}

// wantNilSourceError is the text of the error that a nil Source gets from the two entry points that recover: the
// recovered nil dereference, as it has been since the recover was added.
const wantNilSourceError = `"runtime error: invalid memory address or nil pointer dereference"`

// wantNoRootError is the error of an Evaluator without a rule, which a call gets before it reads the Source.
const wantNoRootError = "Invalid rule"

// nilSourceResult is what a call with a nil Source gives back.
type nilSourceResult struct {
	err     error
	match   parser.Match
	reached bool
}

func TestSource_NilSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call      func(eval *parser.Evaluator, out *nilSourceResult)
		wantIs    error
		name      string
		wantError string
		noRoot    bool
	}{
		{
			name: "ProcessSegmentsSource wrong number of states first", wantIs: parser.ErrSegmentStates,
			call: func(eval *parser.Evaluator, out *nilSourceResult) {
				out.match, out.err = eval.ProcessSegmentsSource(nil, nil)
			},
		},
		{
			name: "ProcessUntilSegmentSource no root first", noRoot: true, wantError: wantNoRootError,
			call: func(eval *parser.Evaluator, out *nilSourceResult) {
				_, out.reached, out.err = eval.ProcessUntilSegmentSource(nil)
			},
		},
		{
			name: "ProcessSegmentsSource no root first", noRoot: true, wantError: wantNoRootError,
			call: func(eval *parser.Evaluator, out *nilSourceResult) {
				out.match, out.err = eval.ProcessSegmentsSource(nil, nil)
			},
		},
		{
			name: "ProcessUntilSegmentSource", wantError: wantNilSourceError,
			call: func(eval *parser.Evaluator, out *nilSourceResult) {
				_, out.reached, out.err = eval.ProcessUntilSegmentSource(nil)
			},
		},
		{
			name: "ProcessSegmentsSource", wantError: wantNilSourceError,
			call: func(eval *parser.Evaluator, out *nilSourceResult) {
				out.match, out.err = eval.ProcessSegmentsSource(nil, []parser.SegmentState{parser.SegmentMember})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval := &parser.Evaluator{}

			if !tt.noRoot {
				var err error

				eval, err = parser.NewEvaluator(ruleSegmentS)
				require.NoError(t, err)
			}

			got := nilSourceResult{match: parser.MatchUnknown}

			require.NotPanics(t, func() { tt.call(eval, &got) })

			if tt.wantIs != nil {
				require.ErrorIs(t, got.err, tt.wantIs)
			} else {
				require.EqualError(t, got.err, tt.wantError)
			}

			assert.False(t, got.reached)
			assert.Equal(t, parser.MatchUnknown, got.match)
		})
	}
}
