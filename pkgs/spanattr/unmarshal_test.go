package spanattr_test

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

func TestAttributeLists_Unmarshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		yaml        string
		json        string
		wantErr     string
		wantLists   spanattr.AttributeLists
		wantUnknown bool
	}{
		{
			name: "both keys", yaml: "requestHeaders: [x-a]\nflagMetadata: [team]\n",
			json:      `{"requestHeaders":["x-a"],"flagMetadata":["team"]}`,
			wantLists: spanattr.AttributeLists{RequestHeaders: []string{"x-a"}, FlagMetadata: []string{"team"}},
		},
		{name: "empty", yaml: "{}\n", json: `{}`},
		{
			name: "a misspelled key", yaml: "requestHeader: [x-a]\n", json: `{"requestHeader":["x-a"]}`,
			wantErr: "requestHeader", wantUnknown: true,
		},
		{name: "a wrong type", yaml: "requestHeaders: 5\n", json: `{"requestHeaders":5}`, wantErr: "unmarshal"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var fromYAML, fromJSON spanattr.AttributeLists

			errYAML := yaml.Unmarshal([]byte(tt.yaml), &fromYAML)
			errJSON := jsonv2.Unmarshal([]byte(tt.json), &fromJSON, jsonkit.Lenient())

			if tt.wantErr != "" {
				require.Error(t, errYAML)
				require.Error(t, errJSON)
				assert.Contains(t, errYAML.Error(), tt.wantErr)
				assert.Contains(t, errJSON.Error(), tt.wantErr)
				assert.Equal(t, tt.wantUnknown, errors.Is(errYAML, spanattr.ErrUnknownKey))

				return
			}

			require.NoError(t, errYAML)
			require.NoError(t, errJSON)
			assert.Equal(t, tt.wantLists, fromYAML)
			assert.Equal(t, tt.wantLists, fromJSON)
		})
	}
}
