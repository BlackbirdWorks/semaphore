package flagspec_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

const (
	// treeWithDates holds a quoted time and a plain one: the strict read takes the quoted one for a timestamp.
	treeWithDates = "a:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n  scheduledRollout:\n" +
		"    - {date: \"2030-01-01T12:00:00Z\", variations: {v: 2}}\n" +
		"    - {date: 2031-01-01T12:00:00Z, variations: {v: 3}}\n" +
		"b:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n"
)

// freshText is what a new parse of treeWithDates decodes to, as text.
func freshText(t *testing.T) string {
	t.Helper()

	tree, err := flagspec.ParseFlagsTree([]byte(treeWithDates))
	require.NoError(t, err)

	return decodedText(t, tree)
}

// decodedText is what the whole tree decodes to, as text.
func decodedText(t *testing.T, tree *flagspec.FlagsTree) string {
	t.Helper()

	var out map[string]any

	require.NoError(t, tree.Decode(&out))

	return fmt.Sprint(out)
}

func readAll(t *testing.T, tree *flagspec.FlagsTree) {
	t.Helper()

	entries, plain := tree.Entries()
	require.True(t, plain)

	_, _, err := tree.ReadEntries(entries)
	require.NoError(t, err)
}

// The strict read turns a quoted time into a timestamp node. Nobody puts it back: the builder decodes a [time.Time]
// from either node (see TestBuilder_Build_HandedTree in the flagruntime package).
func TestFlagsTree_ReadEntries_RewritesTimes(t *testing.T) {
	t.Parallel()

	tree, err := flagspec.ParseFlagsTree([]byte(treeWithDates))
	require.NoError(t, err)

	readAll(t, tree)

	assert.NotEqual(t, freshText(t), decodedText(t, tree))
}

func TestFlagsTree_Entries_AfterChecks(t *testing.T) {
	t.Parallel()

	tree, err := flagspec.ParseFlagsTree([]byte(treeWithDates))
	require.NoError(t, err)

	first, _ := tree.Entries()
	digests := make([][32]byte, len(first))

	for i := range first {
		digests[i] = first[i].Digest
	}

	readAll(t, tree)

	second, plain := tree.Entries()
	require.True(t, plain)
	require.Len(t, second, len(first))

	fresh, err := flagspec.ParseFlagsTree([]byte(treeWithDates))
	require.NoError(t, err)

	want, _ := fresh.Entries()

	for i := range second {
		assert.Equal(t, digests[i], second[i].Digest, "the list is the one made before the checks")
		assert.Equal(t, want[i].Digest, second[i].Digest, "the digest is the one of a new parse")
	}
}

func TestFlagsTree_Take(t *testing.T) {
	t.Parallel()

	tree, err := flagspec.ParseFlagsTree([]byte(flagAX))
	require.NoError(t, err)

	assert.True(t, tree.Take(), "the first reader gets the tree")
	assert.False(t, tree.Take(), "the second does not")
	assert.False(t, tree.Take(), "nor does a third")
}

func TestUnmarshalFlagsTree(t *testing.T) {
	t.Parallel()

	const (
		jsonText = `{"a": {"variations": {"v": 1}, "defaultRule": {"variation": "v"}, "bogus": 1,` +
			` "scheduledRollout": [{"date": "2030-01-01T12:00:00Z", "variations": {"v": 2}}]}}`
		yamlText = "a:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n  bogus: 1\n"
		asJSON   = "json"
		asYAML   = "yaml"
	)

	tests := []struct {
		name     string
		text     string
		format   string
		wantTree bool
		wantErr  bool
	}{
		{name: "JSON", text: jsonText, format: asJSON, wantTree: true},
		{name: "JSON text in a YAML file", text: jsonText, format: asYAML, wantTree: true},
		{name: "YAML", text: yamlText, format: asYAML},
		{name: "not JSON, in a JSON file", text: yamlText, format: asJSON, wantErr: true},
		{name: "a format that is not read", text: yamlText, format: "toml", wantErr: true},
		{name: "a JSON text that does not decode", text: `{"a": 3}`, format: asJSON, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wantFlags, wantInfo, wantErr := flagspec.UnmarshalFlags([]byte(tt.text), tt.format)
			flags, tree, err := flagspec.UnmarshalFlagsTree([]byte(tt.text), tt.format)

			assert.Equal(t, tt.wantErr, err != nil)
			assert.Equal(t, wantErr == nil, err == nil)
			assert.Equal(t, wantFlags, flags)
			assert.Equal(t, tt.wantTree, tree != nil)

			if tree == nil {
				return
			}

			// the unknown fields of the tree are the ones of the text, now and after the strict read has run once
			for range 2 {
				info, infoErr := tree.UnknownFields()
				require.NoError(t, infoErr)
				assert.Equal(t, wantInfo, info)
				assert.NotEmpty(t, info.UnknownFields)
			}
		})
	}
}

func TestFlagsTree_Release(t *testing.T) {
	t.Parallel()

	tree, err := flagspec.ParseFlagsTree([]byte(treeWithDates))
	require.NoError(t, err)

	entries, plain := tree.Entries()
	require.True(t, plain)
	require.NotEmpty(t, entries)

	tree.Release()

	entries, plain = tree.Entries()
	assert.Empty(t, entries)
	assert.False(t, plain)
	assert.True(t, tree.Single())
}

func TestUnmarshalFlagsTree_Entries(t *testing.T) {
	t.Parallel()

	const text = `{"b": {"variations": {"v": 1}}, "a": {"variations": {"v": 2}}}`

	_, tree, err := flagspec.UnmarshalFlagsTree([]byte(text), "json")
	require.NoError(t, err)
	require.NotNil(t, tree)

	entries, plain := tree.Entries()
	assert.True(t, plain)
	assert.Equal(t, []string{"a", "b"}, entryNames(entries))
	assert.True(t, tree.Single())
}
