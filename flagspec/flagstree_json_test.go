package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func TestParseJSONFlagsTree(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		text      string
		wantNames []string
		wantPlain bool
		wantErr   bool
	}{
		{
			name: "plain unique keys sorted",
			text: `{"b":{"variations":{"on":true},"defaultRule":{"variation":"on"}},` +
				`"a":{"variations":{"off":false},"defaultRule":{"variation":"off"},"bogus":1}}`,
			wantPlain: true,
			wantNames: []string{"a", "b"},
		},
		{
			name:      "empty object",
			text:      `{}`,
			wantPlain: true,
			wantNames: []string{},
		},
		{
			name:      "duplicate top-level key yields non-plain",
			text:      `{"a":{"variations":{"x":1}},"a":{"variations":{"y":2}}}`,
			wantPlain: false,
		},
		{
			name:      "non-object top-level yields non-plain",
			text:      `[1,2,3]`,
			wantPlain: false,
		},
		{
			name:    "non-object invalid json errors",
			text:    `[1] garbage`,
			wantErr: true,
		},
		{
			name:    "duplicate top-level key invalid json errors",
			text:    `{"a":1,"a":2 bad`,
			wantErr: true,
		},
		{
			name:    "invalid json errors",
			text:    `{"a":`,
			wantErr: true,
		},
		{
			name:    "trailing tokens error",
			text:    `{"a":{}} {}`,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := flagspec.ParseJSONFlagsTree([]byte(tt.text))
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, tree)

				return
			}

			require.NoError(t, err)
			require.NotNil(t, tree)
			assert.True(t, tree.IsJSON())
			assert.True(t, tree.Single())

			entries, plain := tree.Entries()
			assert.Equal(t, tt.wantPlain, plain)

			if !plain {
				return
			}

			gotNames := make([]string, len(entries))
			for i := range entries {
				gotNames[i] = entries[i].Name
			}

			assert.Equal(t, tt.wantNames, gotNames)
		})
	}
}

func TestFlagsTree_JSONOperations(t *testing.T) {
	t.Parallel()

	const text = `{"b":{"variations":{"v":2},"defaultRule":{"variation":"v"}},` +
		`"a":{"variations":{"v":1},"defaultRule":{"variation":"v"},"bogus":1,` +
		`"scheduledRollout":[{"date":"2030-01-01T12:00:00Z","variations":{"v":2}}]}}`

	tree, err := flagspec.ParseJSONFlagsTree([]byte(text))
	require.NoError(t, err)

	entries, plain := tree.Entries()
	require.True(t, plain)
	require.Len(t, entries, 2)

	encoded := flagspec.EncodeJSONEntries(entries[:1])
	assert.Contains(t, string(encoded), `"a":`)
	assert.NotContains(t, string(encoded), `"b":`)

	flags, steps, err := tree.ReadEntries(entries)
	require.NoError(t, err)
	assert.Len(t, flags, 2)
	assert.Len(t, steps, 2)

	checked, ok := tree.Checked(&entries[0])
	require.True(t, ok)
	assert.Equal(t, []string{"a.bogus"}, checked.Unknown)

	singleCheck, err := tree.CheckEntry(&entries[0])
	require.NoError(t, err)
	assert.Equal(t, checked.Unknown, singleCheck.Unknown)

	var decoded flagspec.Flags
	require.NoError(t, tree.Decode(&decoded))
	assert.Len(t, decoded, 2)

	var subset flagspec.Flags
	require.NoError(t, tree.DecodeEntries(entries[:1], &subset))
	assert.Len(t, subset, 1)

	badNameEntries := []flagspec.FlagEntry{{Name: "bad\xffname"}}
	assert.Equal(t, "{\"bad\ufffdname\":}", string(flagspec.EncodeJSONEntries(badNameEntries)))

	info, err := tree.UnknownFields()
	require.NoError(t, err)
	assert.Equal(t, []string{"a.bogus"}, info.UnknownFields)

	assert.True(t, tree.Take())
	assert.False(t, tree.Take())

	tree.Release()
	assert.False(t, tree.IsJSON())

	afterEntries, afterPlain := tree.Entries()
	assert.Empty(t, afterEntries)
	assert.False(t, afterPlain)
}
