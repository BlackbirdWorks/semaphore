package parser_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const dottedName = "x.y"

var errSomeRandomError = errors.New("some random error")

func TestNestedError(t *testing.T) {
	t.Parallel()

	base := errSomeRandomError
	wrapper := fmt.Errorf("wrapped: %w", nested(base, "a"))

	tests := []struct {
		original error
		err      *parser.NestedError
		wantVals parser.ErrVals
		name     string
		want     string
	}{
		{
			name:     fixtures.NestedKey,
			err:      nested(nested(base, "a"), "b"),
			original: base,
			want:     `{"err":"{\"err\":\"some random error\",\"msg\":\"a\"}","msg":"b"}`,
		},
		{
			name:     "an error wrapping a nested error is the original",
			err:      nested(wrapper, "b"),
			original: wrapper,
			want:     `{"err":"wrapped: {\"err\":\"some random error\",\"msg\":\"a\"}","msg":"b"}`,
		},
		{
			name: "vals",
			err: nested(
				base,
				"m",
			).Set(parser.ErrVals{"attr_path": dottedName, "rule_operand": []int{1, 2}}),
			original: base,
			want:     `{"attr_path":"x.y","err":"some random error","msg":"m","rule_operand":[1,2]}`,
			wantVals: parser.ErrVals{"attr_path": dottedName, "rule_operand": []int{1, 2}},
		},
		{
			name:     "vals named err and msg are overridden",
			err:      nested(base, "m").Set(parser.ErrVals{"err": "e", "msg": "x"}),
			original: base,
			want:     `{"err":"some random error","msg":"m"}`,
			wantVals: parser.ErrVals{"err": "e", "msg": "x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.original, tt.err.Original())

			m := make(map[string]any)
			require.NoError(t, json.Unmarshal([]byte(tt.err.Error()), &m))
			// concurrent Error calls must not race (run with -race) and
			// must not write to Vals
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for range 100 {
						assert.Equal(t, tt.want, tt.err.Error())
					}
				})
			}

			wg.Wait()
			assert.Equal(t, tt.wantVals, tt.err.Vals)
		})
	}
}

type panickingStringer struct{}

func (panickingStringer) String() string { panic("wait what") }

// TestEvaluatorProcessPanic checks that a panic of the evaluation, here of a value that the rule renders as a
// string, is an error of the call and leaves no debug error.
func TestEvaluatorProcessPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		items     map[string]any
		name      string
		rule      string
		wantError string
	}{
		{
			name:      "compiled rule",
			rule:      `s eq "x"`,
			items:     map[string]any{"s": panickingStringer{}},
			wantError: `"wait what"`,
		},
		{
			name:      "in list",
			rule:      `s in ["x", "y"]`,
			items:     map[string]any{"s": panickingStringer{}},
			wantError: `"wait what"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			for range 2 {
				got, processErr := eval.Process(tt.items)
				assert.False(t, got)
				require.EqualError(t, processErr, tt.wantError)
				assert.NoError(t, eval.LastDebugErr())
			}
		})
	}
}

func nested(err error, msg string) *parser.NestedError {
	return &parser.NestedError{Err: err, Msg: msg}
}

// TestEvaluatorSegmentPassesPanic checks that a panic of the evaluation in either pass of a rule with segment terms
// is an error of the call.
func TestEvaluatorSegmentPassesPanic(t *testing.T) {
	t.Parallel()

	items := map[string]any{"s": panickingStringer{}}
	states := []parser.SegmentState{parser.SegmentMember}

	tests := []struct {
		call func(eval *parser.Evaluator) error
		name string
	}{
		{
			name: "first pass",
			call: func(eval *parser.Evaluator) error {
				match, reached, err := eval.ProcessUntilSegment(items)
				assert.False(t, match)
				assert.False(t, reached)

				return err
			},
		},
		{
			name: "second pass",
			call: func(eval *parser.Evaluator) error {
				match, err := eval.ProcessSegments(items, states)
				assert.Equal(t, parser.MatchUnknown, match)

				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(`s eq "x" and k in segment("a")`)
			require.NoError(t, err)

			require.EqualError(t, tt.call(eval), `"wait what"`)
			assert.NoError(t, eval.LastDebugErr())
		})
	}
}
