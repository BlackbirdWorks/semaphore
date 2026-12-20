package parser_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	ruleProTierEq = `plan eq "pro" and org.tier eq "pro"`
	ruleProTierNe = `plan eq "pro" and org.tier ne "free"`
	ruleProTierPr = `plan eq "pro" and org.tier pr`
	ruleProDeepNe = `plan eq "pro" and a.b.c ne "x"`
	// ruleOrgTierPrNotFree is repeated across the rows that pin a missing parent under pr and not.
	ruleOrgTierPrNotFree = `org.tier pr and not (org.tier eq "free")`
	attrPlanName         = "plan"
	attrOrgName          = "org"
	attrTierName         = "tier"
	valuePro             = "pro"
)

// TestProcess_MissingParent pins #805: a path whose parent is absent resolves as an absent attribute, as a missing
// top-level attribute does, and the term before it leaves nothing behind for it to read. A row with a flatRule says
// that the flat rule gives the same answer on the same item.
func TestProcess_MissingParent(t *testing.T) {
	t.Parallel()

	pro := map[string]any{attrPlanName: valuePro}
	proOrg := map[string]any{attrPlanName: valuePro, attrOrgName: map[string]any{attrTierName: valuePro}}
	emptyOrg := map[string]any{attrPlanName: valuePro, attrOrgName: map[string]any{}}
	scalarOrg := map[string]any{attrPlanName: valuePro, attrOrgName: valuePro}
	deepPro := map[string]any{attrPlanName: valuePro, "a": map[string]any{"b": map[string]any{"c": valuePro}}}
	typedOrg := map[string]any{attrPlanName: valuePro, attrOrgName: map[string]string{attrTierName: valuePro}}
	deepGap := map[string]any{attrPlanName: valuePro, "a": map[string]any{}}
	deepNil := map[string]any{attrPlanName: valuePro, "a": map[string]any{"b": nil}}

	tests := []struct {
		item      map[string]any
		name      string
		rule      string
		flatRule  string
		wantDebug string
		// wantErr is a rule that fails when it runs: a parent that is present and is not a map.
		want    bool
		wantErr bool
		// noDebug is a call that has no debug error: no term failed. The others fail on an operand that is not present,
		// or on the type that the operation does not take (wantDebug, when it is set).
		noDebug bool
	}{
		{name: "the issue", rule: ruleProTierEq, item: pro},
		{name: "the issue, ne", rule: ruleProTierNe, item: pro},
		{name: "the issue, pr", noDebug: true, rule: ruleProTierPr, item: pro},
		{name: "the issue, numbers", rule: `x eq 1 and a.b gt 0`, item: map[string]any{"x": 1}},
		{name: "the issue, first term", rule: `org.tier eq "pro" and plan eq "pro"`, item: pro},
		{name: "the issue, ne alone", rule: `org.tier ne "free"`, item: pro},
		{name: "parent present, leaf missing", rule: ruleProTierNe, item: emptyOrg},
		{name: "present nested value", noDebug: true, rule: ruleProTierEq, item: proOrg, want: true},
		{
			name:    "present nested value, first",
			noDebug: true,
			rule:    `org.tier eq "pro" and plan eq "pro"`,
			item:    proOrg,
			want:    true,
		},
		{name: "present nested value, ne", noDebug: true, rule: ruleProTierNe, item: proOrg, want: true},
		{name: "present nested value, pr", noDebug: true, rule: ruleProTierPr, item: proOrg, want: true},
		{name: "eq", rule: ruleProTierEq, flatRule: `plan eq "pro" and tier eq "pro"`, item: pro},
		{name: "ne", rule: ruleProTierNe, flatRule: `plan eq "pro" and tier ne "free"`, item: pro},
		{name: "lt", rule: `x eq 1 and a.b lt 5`, flatRule: `x eq 1 and b lt 5`, item: map[string]any{"x": 1}},
		{name: "gt", rule: `x eq 1 and a.b gt 0`, flatRule: `x eq 1 and b gt 0`, item: map[string]any{"x": 1}},
		{name: "le", rule: `x eq 1 and a.b le 5`, flatRule: `x eq 1 and b le 5`, item: map[string]any{"x": 1}},
		{name: "ge", rule: `x eq 1 and a.b ge 0`, flatRule: `x eq 1 and b ge 0`, item: map[string]any{"x": 1}},
		{name: "co", rule: `plan eq "pro" and org.tier co "p"`, flatRule: `plan eq "pro" and tier co "p"`, item: pro},
		{name: "sw", rule: `plan eq "pro" and org.tier sw "p"`, flatRule: `plan eq "pro" and tier sw "p"`, item: pro},
		{name: "ew", rule: `plan eq "pro" and org.tier ew "o"`, flatRule: `plan eq "pro" and tier ew "o"`, item: pro},
		{
			name: "in", wantDebug: "is not the correct type", rule: `plan eq "pro" and org.tier in ["pro", "free"]`,
			flatRule: `plan eq "pro" and tier in ["pro", "free"]`, item: pro,
		},
		{
			name: "in ints", wantDebug: "is not the correct type",
			rule:     `x eq 1 and a.b in [1, 2]`,
			flatRule: `x eq 1 and b in [1, 2]`,
			item:     map[string]any{"x": 1},
		},
		{name: "pr", noDebug: true, rule: ruleProTierPr, flatRule: `plan eq "pro" and tier pr`, item: pro},
		{
			name: "not eq", rule: `plan eq "pro" and not (org.tier eq "pro")`,
			flatRule: `plan eq "pro" and not (tier eq "pro")`, item: pro, want: true,
		},
		{
			name: "not ne", rule: `plan eq "pro" and not (org.tier ne "free")`,
			flatRule: `plan eq "pro" and not (tier ne "free")`, item: pro, want: true,
		},
		{
			name: "not pr", noDebug: true, rule: `plan eq "pro" and not (org.tier pr)`,
			flatRule: `plan eq "pro" and not (tier pr)`, item: pro, want: true,
		},
		{name: "not alone", rule: `not (org.tier eq "pro")`, flatRule: `not (tier eq "pro")`, item: pro, want: true},
		{name: "or, nested missing", rule: `plan eq "free" or org.tier eq "pro"`, item: pro},
		{name: "or, ne", rule: `plan eq "free" or org.tier ne "free"`, item: pro},
		{name: "or, nested first", rule: `org.tier eq "pro" or plan eq "pro"`, item: pro, want: true},
		{
			name:    "or, nested present",
			noDebug: true,
			rule:    `plan eq "free" or org.tier eq "pro"`,
			item:    proOrg,
			want:    true,
		},
		{name: "not around and", rule: `not (plan eq "pro" and org.tier eq "pro")`, item: pro, want: true},
		{name: "not around or", rule: `not (plan eq "free" or org.tier ne "free")`, item: pro, want: true},
		{name: "two missing parents", rule: `plan eq "pro" and org.tier ne "free" and team.name ne "x"`, item: pro},
		{
			name: "missing parent then another nested term", rule: `a.b eq "x" or c.d.e eq "y"`,
			item: map[string]any{"c": map[string]any{"d": map[string]any{"e": "y"}}}, want: true,
		},
		{name: "missing parent between present terms", rule: `a.b eq "x" or plan eq "pro"`, item: pro, want: true},
		{
			name:    "three levels, all present",
			noDebug: true,
			rule:    `plan eq "pro" and a.b.c eq "pro"`,
			item:    deepPro,
			want:    true,
		},
		{name: "three levels, first parent missing", rule: ruleProDeepNe, item: pro},
		{name: "three levels, middle parent missing", rule: ruleProDeepNe, item: deepGap},
		{name: "three levels, middle parent nil", rule: ruleProDeepNe, item: deepNil},
		{name: "three levels, pr", noDebug: true, rule: `plan eq "pro" and a.b.c pr`, item: deepGap},
		{name: "three levels, not", rule: `plan eq "pro" and not (a.b.c eq "pro")`, item: deepGap, want: true},
		{name: "parent is a scalar", noDebug: true, rule: ruleProTierEq, item: scalarOrg, wantErr: true},
		{name: "parent is a scalar, first", noDebug: true, rule: `org.tier ne "free"`, item: scalarOrg, wantErr: true},
		// not (...) around a missing parent matches, as around a missing top-level attribute; around a parent that is
		// present and is not a map the rule fails with an error and does not match.
		{
			name:     "not, missing parent",
			rule:     `not (org.tier eq "free")`,
			flatRule: `not (tier eq "free")`,
			item:     pro,
			want:     true,
		},
		{name: "not, scalar parent", noDebug: true, rule: `not (org.tier eq "free")`, item: scalarOrg, wantErr: true},
		{
			name: "pr and not, missing parent", noDebug: true, rule: ruleOrgTierPrNotFree,
			item: pro,
		},
		{name: "pr and not, present", noDebug: true, rule: ruleOrgTierPrNotFree, item: proOrg, want: true},
		{
			name: "pr and not, excluded value", noDebug: true, rule: ruleOrgTierPrNotFree,
			item: map[string]any{attrOrgName: map[string]any{attrTierName: "free"}},
		},
		// a parent of another Go map type is not a map[string]any: an error, as for a scalar
		{name: "parent is a typed map", noDebug: true, rule: ruleProTierEq, item: typedOrg, wantErr: true},
		{
			name:    "parent is a typed map, not",
			noDebug: true,
			rule:    `not (org.tier eq "pro")`,
			item:    typedOrg,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rules := []string{tt.rule}
			if tt.flatRule != "" {
				rules = append(rules, tt.flatRule)
			}

			for _, rule := range rules {
				eval, err := parser.NewEvaluator(rule)
				require.NoError(t, err, rule)

				got, debug, err := eval.ProcessDebug(tt.item)
				if tt.wantErr {
					require.Error(t, err, rule)
				} else {
					require.NoError(t, err, rule)
				}

				assert.Equal(t, tt.want, got, rule)

				if tt.noDebug {
					assert.Nil(t, debug, rule)

					continue
				}

				wantDebug := tt.wantDebug
				if wantDebug == "" {
					wantDebug = "Operand not present"
				}

				require.NotNil(t, debug, rule)
				require.ErrorContains(t, debug.Err, wantDebug, rule)
			}
		})
	}
}
