package connection_test

import (
	jsonv2 "encoding/json/v2"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// iamBlock is a JSON code block of the page that holds a statement.
var iamBlock = regexp.MustCompile("(?s)```json\n(.*?)```")

// The permissions of the user guide list the dax: actions that the relay sends and no other. The relay sends
// BatchGetItem only through the DAX client (the lookups and the start-up check); the fake cluster of the provider
// tests records any Query as a request of -1 keys, and its routing rows compare every request.
func TestDAXActions_UserGuide(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		page        string
		wantActions []string
	}{
		{
			name:        "the segments page",
			page:        filepath.Join("..", "..", "docs", "userguide", "configure-flags", "segments-dynamic.md"),
			wantActions: []string{"dax:BatchGetItem"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			page, err := os.ReadFile(tt.page)
			require.NoError(t, err)

			var got []string

			for _, match := range iamBlock.FindAllSubmatch(page, -1) {
				var statement struct {
					Action []string `json:"action"`
				}

				require.NoError(t, jsonv2.Unmarshal(match[1], &statement, jsonkit.Lenient()))

				for _, action := range statement.Action {
					if strings.HasPrefix(action, "dax:") {
						got = append(got, action)
					}
				}
			}

			assert.Equal(t, tt.wantActions, got)
		})
	}
}
