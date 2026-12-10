package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// uuidKey is an API key in the shape of a UUID. The owner's keys are plain strings that happen to be UUIDs, so the
// parser must keep one exactly as written in every spelling a document can use. The key is built at run time: no
// UUID is written in a committed file.
func uuidKey() string {
	return testsecret.Decode("NWUxYzdhOTAtM2IyZC00ZjY4LTlhMTQtNmMwZDhlMmI3ZjM1")
}

const uuidSetHead = "apiVersion: semaphore/v1\nkind: FlagSet\nflagSets:\n  - name: checkout\n    sources: [flags]\n"

// TestUnmarshalFlagSetUUIDKeys: a key in the shape of a UUID is read as the plain string it is, in a YAML block list
// or flow list (unquoted or quoted) and in a JSON array, and the document validates.
func TestUnmarshalFlagSetUUIDKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		doc  string
	}{
		{"yaml block list, unquoted", uuidSetHead + "    apiKeys:\n      - " + uuidKey() + "\n"},
		{"yaml block list, quoted", uuidSetHead + "    apiKeys:\n      - \"" + uuidKey() + "\"\n"},
		{"yaml flow list, unquoted", uuidSetHead + "    apiKeys: [" + uuidKey() + "]\n"},
		{"yaml flow list, quoted", uuidSetHead + "    apiKeys: ['" + uuidKey() + "']\n"},
		{
			"json array",
			`{"apiVersion":"semaphore/v1","kind":"FlagSet","flagSets":[{"name":"checkout","sources":["flags"],` +
				`"apiKeys":["` + uuidKey() + `"]}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, _, err := flagspec.UnmarshalFlagSet([]byte(tt.doc))
			require.NoError(t, err)
			require.Len(t, got.FlagSets, 1)
			assert.Equal(t, []string{uuidKey()}, got.FlagSets[0].APIKeys)
			require.NoError(t, flagspec.ValidateFlagSet(got, nil))
		})
	}
}

// TestValidateFlagSetUUIDKeyDuplicate: the same UUID-shaped key in two flag sets is a duplicate key, and the error
// names the position, never the key.
func TestValidateFlagSetUUIDKeyDuplicate(t *testing.T) {
	t.Parallel()

	doc := uuidSetHead + "    apiKeys: [" + uuidKey() + "]\n" +
		"  - name: other\n    sources: [flags]\n    apiKeys: [" + uuidKey() + "]\n"

	got, _, err := flagspec.UnmarshalFlagSet([]byte(doc))
	require.NoError(t, err)

	err = flagspec.ValidateFlagSet(got, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "flagSets[1].apiKeys[0]: duplicate of flagSets[0].apiKeys[0]")
	assert.NotContains(t, err.Error(), uuidKey())
}
