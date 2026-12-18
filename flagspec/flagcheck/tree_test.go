package flagcheck_test

import (
	"reflect"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
)

// DecodeTree and Check of the result give the answer of Check on the text: the same flags pass, the same flags are
// refused, with the same message.
func TestDecodeTree_AgreesWithCheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
	}{
		{name: "one good flag", text: "a: {variations: {v: 1}, defaultRule: {variation: v}}\n"},
		{
			name: "a query that does not parse",
			text: "a: {variations: {v: 1}, defaultRule: {variation: v}, targeting: [{query: 'a ===', variation: v}]}\n",
		},
		{
			name: "two flags, one refused",
			text: "a: {variations: {v: 1}, defaultRule: {variation: v}}\nb: {variations: {v: 1}, defaultRule: {variation: w}}\n",
		},
		{
			name: "a percentage that is too large",
			text: "a: {variations: {v: 1, w: 2}, defaultRule: {percentage: {v: 80, w: 50}}}\n",
		},
		{name: "an unknown field", text: "a: {variations: {v: 1}, defaultRule: {variation: v}, note: x}\n"},
		{name: "a flag that is not a mapping", text: "a: 5\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := flagcheck.Check([]byte(tt.text), "yaml")

			tree, err := flagspec.ParseFlagsTree([]byte(tt.text))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.True(t, plain)

			decoded, err := flagcheck.DecodeTree(tree, entries)
			if err != nil {
				require.Error(t, want, "the decode of the tree refuses what Check accepts")
				assert.ErrorIs(t, err, flagcheck.ErrInvalid)

				return
			}

			got := decoded.Check()

			if want == nil {
				assert.NoError(t, got)

				return
			}

			require.Error(t, got)
			assert.Equal(t, want.Error(), got.Error())
		})
	}
}

// Check validates copies: the flags that [flagcheck.Decoded.Flags] gives are the plain decode after the check, with no
// compiled query and no hash on any rule, so that the build that takes them resolves its rules against its own service
// and not against the throwaway service of the validation.
func TestDecoded_Check_LeavesTheFlagsAsDecoded(t *testing.T) {
	t.Parallel()

	const head = "a:\n  variations: {v: 1, w: 2}\n"

	tests := []struct {
		name string
		text string
	}{
		{
			name: "nikunjy rule",
			text: head + "  targeting: [{query: 'key eq \"a\"', variation: v}]\n  defaultRule: {variation: w}\n",
		},
		{
			name: "JsonLogic rule",
			text: head + "  targeting: [{query: '{\"==\":[{\"var\":\"key\"},\"a\"]}', variation: v}]\n" +
				"  defaultRule: {variation: w}\n",
		},
		{
			name: "segment rule",
			text: head + "  targeting: [{query: 'key in segment(\"s\")', variation: v}]\n  defaultRule: {variation: w}\n",
		},
		{
			name: "scheduled step with rules",
			text: head + "  defaultRule: {variation: w}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n" +
				"      targeting: [{query: 'key eq \"b\"', variation: v}]\n",
		},
		{name: "no rule", text: head + "  defaultRule: {variation: w}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			decode := func() *flagcheck.Decoded {
				tree, err := flagspec.ParseFlagsTree([]byte(tt.text))
				require.NoError(t, err)

				entries, plain := tree.Entries()
				require.True(t, plain)

				decoded, err := flagcheck.DecodeTree(tree, entries)
				require.NoError(t, err)

				return decoded
			}

			checked, pristine := decode(), decode()
			require.NoError(t, checked.Check())

			for name, def := range checked.Flags() {
				if def.Rules != nil {
					for i, rule := range *def.Rules {
						assert.Nil(t, rule.Resolved, "%s rule %d keeps a query compiled by the check", name, i)
					}
				}

				if def.DefaultRule != nil {
					assert.Nil(t, def.DefaultRule.Resolved, name)
				}
			}

			everyField := cmp.Exporter(func(reflect.Type) bool { return true })
			assert.Empty(t, cmp.Diff(pristine.Flags(), checked.Flags(), everyField))
		})
	}
}

// Checking a decoded file leaves no state of the check in its flags: the rules of the scheduled steps, as those of the
// flag, carry no compiled query, so that the service that serves them resolves them itself.
func TestDecoded_CheckLeavesScheduledRulesUntouched(t *testing.T) {
	t.Parallel()

	body := `f:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  targeting:
    - {name: r, query: 'key eq "x"', variation: b}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      targeting:
        - {name: s, query: 'key eq "y"', variation: b}
      defaultRule: {variation: b}
`

	tree, err := flagspec.ParseFlagsTree([]byte(body))
	require.NoError(t, err)

	entries, _ := tree.Entries()

	decoded, err := flagcheck.DecodeTree(tree, entries)
	require.NoError(t, err)
	require.NoError(t, decoded.Check())

	def := decoded.Flags()["f"]
	step := (*def.Scheduled)[0]

	assert.Nil(t, (*def.Rules)[0].Resolved)
	assert.Nil(t, (*step.Rules)[0].Resolved)
	assert.Nil(t, step.DefaultRule.Resolved)
}
