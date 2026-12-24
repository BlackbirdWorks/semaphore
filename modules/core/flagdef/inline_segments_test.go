package flagdef_test

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// inlineMembers are the segments of the equality rows.
const testInlineBytes = 256 << 10

const (
	inlQuoted   = `say "hi"`
	inlUID      = "uid"
	inlContact  = "contact"
	inlPlatinum = "platinum"
	inlRobert   = "robert"
)

func inlineMembers() map[string][]string {
	return map[string][]string{
		"beta": {
			keyAlice,
			inlRobert,
			inlSayHi,
			inlUnicode,
			inlBracket,
			"O'Neil",
			"or",
			"in",
			"007",
			"x]",
			"",
		},
		"nobody": {},
		segOther: {keyCarol, keyAlice},
	}
}

func inlineCatalog(t *testing.T) *segment.Catalog {
	t.Helper()

	sets := map[string]*segment.MemberSet{}
	defs := make([]segment.Definition, 0, len(inlineMembers()))

	for name, ids := range inlineMembers() {
		sets[name] = segment.NewMemberSet(ids)
		defs = append(defs, segment.Definition{Name: name})
	}

	catalog, err := segment.NewCatalogWithSets(sets, defs...)
	require.NoError(t, err)

	return catalog
}

func lookupInline(name string) ([]string, error) {
	ids, ok := inlineMembers()[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", flagdef.ErrNotInlinable, name)
	}

	return slices.Sorted(slices.Values(ids)), nil
}

// The inlined flag, evaluated by the evaluator that has no segment function, answers as the relay answers the flag
// with the segments.
func TestInternalFlag_InlineSegments_EqualsTheRelayAnswer(t *testing.T) {
	t.Parallel()

	queries := map[string]string{
		"member":           `targetingKey in segment("beta")`,
		"negated":          `not (targetingKey in segment("beta"))`,
		"or":               `plan eq "platinum" or targetingKey in segment("beta")`,
		"and not two":      `targetingKey in segment("beta") and not (contact in segment("other"))`,
		"or not":           `not (targetingKey in segment("other")) or contact in segment("beta")`,
		"nobody":           `targetingKey in segment("nobody")`,
		"not empty":        `not (targetingKey in segment("nobody"))`,
		"attribute":        `uid in segment("beta")`,
		"not attribute":    `not (uid in segment("beta"))`,
		"nested group":     `(plan eq "platinum" and (uid in segment("beta") or uid in segment("other"))) or not (uid pr)`,
		"unicode before":   `note eq "ünï ☃ ñandú" or targetingKey in segment("beta")`,
		"spaced":           "targetingKey   in  segment( \"beta\" )",
		"mixed in group":   `not (plan eq "platinum" and not (targetingKey in segment("beta")))`,
		"or over lines":    "plan eq \"platinum\" or\ntargetingKey in segment(\"beta\")\n",
		"term split":       "targetingKey in\r\n  segment(\"beta\")",
		"group over lines": "not (\n  plan eq \"platinum\"\n  and uid in segment(\"beta\")\n)",
	}

	keys := []string{
		keyAlice, inlRobert, "mallory", inlSayHi, inlUnicode, inlBracket, "O'Neil", inlQuoted, `back\slash`, "or",
		"in",
		"x]",
		"42", "007", "-5", "Alice",
	}
	extras := []map[string]any{
		nil,
		{planAttr: inlPlatinum},
		{inlUID: int64(42)}, {inlUID: float64(42)}, {inlUID: "42"}, {inlUID: 42.0}, {inlUID: 42.5},
		{inlUID: inlExp}, {inlUID: "-0"}, {inlUID: math.Copysign(0, -1)},
		{inlUID: int64(-5)}, {inlUID: "007"}, {inlUID: int64(7)},
		{inlUID: keyAlice}, {inlUID: ""}, {inlUID: true}, {inlUID: keyCarol, inlContact: keyCarol},
		{inlContact: keyAlice}, {inlContact: inlRobert, planAttr: inlPlatinum},
		{ownedUserKey: map[string]any{"id": inlRobert}},
		{ownedUserKey: map[string]any{"id": float64(42)}}, {ownedUserKey: map[string]any{}},
	}

	rows := 0

	for name, query := range queries {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			original := onOffFlag(queryRule("r", query))
			require.NoError(t, original.IsValid(svc))

			inlined, err := original.InlineSegments(lookupInline, testInlineBytes)
			require.NoError(t, err)
			require.NoError(t, inlined.IsValid(svc))
			assert.Empty(t, inlined.SegmentNames(svc), "no segment term is left")
			assert.NotEqual(t, *original.GetRules()[0].Query, *inlined.GetRules()[0].Query)

			catalog := inlineCatalog(t)

			for _, key := range keys {
				for _, extra := range extras {
					builder := ffcontext.NewEvaluationContextBuilder(key)
					for attr, value := range extra {
						builder.AddCustom(attr, value)
					}

					evalCtx := builder.Build()

					_, want := original.Value("f", evalCtx, flagdef.Context{Service: svc, SegmentCatalog: catalog})
					_, got := inlined.Value("f", evalCtx, flagdef.Context{Service: svc})

					assert.Equal(t, want.Variant, got.Variant, "key %q attributes %v", key, extra)
				}
			}
		})

		rows += len(keys) * len(extras)
	}

	assert.Positive(t, rows)
	t.Logf("equality rows: %d", rows)
}

// The rewrite goes through the query tree: text that looks like a segment call, in a string, stays as it is.
func TestInternalFlag_InlineSegments_LeavesStringsAlone(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flag := onOffFlag(queryRule("r", `note eq "segment(\"beta\")" or targetingKey in segment("nobody")`))
	require.NoError(t, flag.IsValid(svc))

	inlined, err := flag.InlineSegments(lookupInline, testInlineBytes)
	require.NoError(t, err)
	assert.Contains(t, *inlined.GetRules()[0].Query, `note eq "segment(\"beta\")"`)
	assert.Contains(t, *flag.GetRules()[0].Query, `segment("nobody")`, "the flag it is called on is not changed")
}

func TestInternalFlag_InlineSegments_Refuses(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		flag     *flagdef.InternalFlag
		lookup   flagdef.MemberLookup
		wantErr  error
		wantMsg  string
		wantNot  string
		maxBytes int
	}{
		"over the bound of bytes": {
			flag:     onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup:   func(string) ([]string, error) { return []string{keyAlice, inlRobert}, nil },
			maxBytes: 10,
			wantErr:  flagdef.ErrInlineBudget,
			wantMsg:  "more than 10 bytes of ids",
		},
		"a scheduled step is refused too": {
			flag: inlineScheduledFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup: func(string) ([]string, error) {
				return []string{inlQuoted}, nil
			},
			wantErr: flagdef.ErrNotInlinable,
			wantMsg: "cannot be written into a rule",
		},
		"the rewritten rule is over a limit of the query language": {
			flag: onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup: func(string) ([]string, error) {
				ids := make([]string, 2100)
				for i := range ids {
					ids[i] = strings.Repeat("a", 4000)
				}

				return ids, nil
			},
			maxBytes: 16 << 20,
			wantErr:  flagdef.ErrNotInlinable,
			wantMsg:  "over a limit of the query language",
		},
		"over the bound by the parentheses": {
			flag:     onOffFlag(queryRule("r", `uid in segment("beta")`)),
			lookup:   func(string) ([]string, error) { return []string{"a"}, nil },
			maxBytes: len(`(uid in ["a"])`) - 1,
			wantErr:  flagdef.ErrInlineBudget,
			wantMsg:  "more than 13 bytes of ids",
		},
		inlNested: {
			flag:    onOffFlag(queryRule("r", `user.id in segment("beta")`)),
			lookup:  lookupInline,
			wantErr: flagdef.ErrNotInlinable,
			wantMsg: inlNested,
		},
		"fraction": {
			flag:    onOffFlag(queryRule("r", `uid in segment("beta")`)),
			lookup:  func(string) ([]string, error) { return []string{inlFrac}, nil },
			wantErr: flagdef.ErrNotInlinable,
		},
		"json logic": {
			flag:    onOffFlag(queryRule("r", `{"inSegment": [{"var": "targetingKey"}, "beta"]}`)),
			lookup:  lookupInline,
			wantErr: flagdef.ErrNotInlinable,
		},
		"lookup says no": {
			flag:    onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup:  func(string) ([]string, error) { return nil, fmt.Errorf("big: %w", flagdef.ErrNotInlinable) },
			wantErr: flagdef.ErrNotInlinable,
		},
		"quote": {
			flag:    onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup:  func(string) ([]string, error) { return []string{inlQuoted}, nil },
			wantErr: flagdef.ErrNotInlinable,
		},
		"backslash": {
			flag:    onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup:  func(string) ([]string, error) { return []string{inlBackslash}, nil },
			wantErr: flagdef.ErrNotInlinable,
		},
		"whole number": {
			flag:    onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup:  func(string) ([]string, error) { return []string{"3000000000"}, nil },
			wantErr: flagdef.ErrNotInlinable,
		},
		"line feed": {
			flag:    onOffFlag(queryRule("r", `targetingKey in segment("beta")`)),
			lookup:  func(string) ([]string, error) { return []string{inlLineFeed}, nil },
			wantErr: flagdef.ErrNotInlinable,
		},
		"a disabled rule that does not parse is refused without its text": {
			flag: onOffFlag(
				queryRule("r", `targetingKey in segment("beta")`),
				disabledRule("off", `targetingKey eq "user-4711" or targetingKey in segment("beta") and`),
			),
			lookup:  lookupInline,
			wantErr: flagdef.ErrNotInlinable,
			wantMsg: "rule 1 is not accepted by the query language",
			wantNot: "user-4711",
		},
		"a bad segment name is not quoted": {
			flag:    onOffFlag(disabledRule("off", `targetingKey in segment("user-4711 x")`)),
			lookup:  lookupInline,
			wantErr: flagdef.ErrNotInlinable,
			wantMsg: "rule 0 is not accepted by the query language",
			wantNot: "user-4711",
		},
		"a line end left in a quoted value": {
			flag:    onOffFlag(queryRule("r", "note eq \"two\rwords\" or targetingKey in segment(\"beta\")")),
			lookup:  lookupInline,
			wantErr: flagdef.ErrNotInlinable,
			wantMsg: "rule 0 holds a line end",
			wantNot: "words",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			maxBytes := tt.maxBytes
			if maxBytes == 0 {
				maxBytes = testInlineBytes
			}

			_, err := tt.flag.InlineSegments(tt.lookup, maxBytes)
			require.Error(t, err)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Contains(t, err.Error(), tt.wantMsg)

			if tt.wantNot != "" {
				assert.NotContains(t, err.Error(), tt.wantNot)
			}
		})
	}
}

func disabledRule(name, query string) flagdef.Rule {
	rule := queryRule(name, query)
	rule.Disable = new(true)

	return rule
}

func inlineScheduledFlag(rules ...flagdef.Rule) *flagdef.InternalFlag {
	flag := onOffFlag()
	flag.Scheduled = &[]flagdef.ScheduledStep{{InternalFlag: *onOffFlag(rules...)}}

	return flag
}

func TestInternalFlag_InlineLists_CountsTheBytesOfAScheduledStep(t *testing.T) {
	t.Parallel()

	flag := inlineScheduledFlag(queryRule("r", `targetingKey in segment("beta")`))

	list, err := flagdef.NewMemberList([]string{keyAlice})
	require.NoError(t, err)

	inlined, bytes, err := flag.InlineLists(
		func(string) (*flagdef.MemberList, error) { return list, nil },
		testInlineBytes,
	)
	require.NoError(t, err)

	step := (*inlined.Scheduled)[0]
	assert.Equal(t, `(targetingKey in ["`+keyAlice+`"])`, *(*step.Rules)[0].Query)
	assert.Equal(t, len(`(targetingKey in ["`+keyAlice+`"])`), bytes, "the parentheses of the parser are counted")
	assert.Contains(
		t,
		*(*(*flag.Scheduled)[0].Rules)[0].Query,
		`segment("beta")`,
		"the flag it is called on is not changed",
	)
}

// The bytes counted are the bytes written: a flag that ends exactly at the bound is accepted, one byte less is not.
func TestInternalFlag_InlineLists_BoundIsInclusive(t *testing.T) {
	t.Parallel()

	const written = `(uid in ["a"]) or (uid in ["a"])`

	flag := onOffFlag(queryRule("r", `uid in segment("beta") or uid in segment("beta")`))
	lookup := func(string) ([]string, error) { return []string{"a"}, nil }
	exact := len(`(uid in ["a"])`) * 2

	inlined, err := flag.InlineSegments(lookup, exact)
	require.NoError(t, err)
	assert.Equal(t, written, *inlined.GetRules()[0].Query)

	_, err = flag.InlineSegments(lookup, exact-1)
	require.ErrorIs(t, err, flagdef.ErrInlineBudget)
}
