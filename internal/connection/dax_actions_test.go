package connection_test

import (
	jsonv2 "encoding/json/v2"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// iamBlock is a JSON code block of the page that holds a statement.
var iamBlock = regexp.MustCompile("(?s)```json\n(.*?)```")

// The permissions of the user guide list the dax: actions that the relay can send and no other: the page cannot drift
// from the client.
func TestDAXActions_UserGuide(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "userguide", "configure-flags", "segments-dynamic.md"))
	require.NoError(t, err)

	var got []string

	for _, match := range iamBlock.FindAllSubmatch(page, -1) {
		var statement struct {
			Action []string `json:"action"`
		}

		require.NoError(t, jsonv2.Unmarshal(match[1], &statement, jsonkit.Lenient()))

		for _, action := range statement.Action {
			if len(action) > 4 && action[:4] == "dax:" {
				got = append(got, action)
			}
		}
	}

	assert.Equal(t, connection.DAXActions(), got)
	assert.Equal(t, []string{"dax:BatchGetItem"}, connection.DAXActions())
}
