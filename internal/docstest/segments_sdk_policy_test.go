package docstest_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	jsonv2 "encoding/json/v2"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
)

var jsonBlock = regexp.MustCompile("(?s)```json\n(.*?)```")

// policy is the shape of the IAM policy that the page shows.
type policy struct {
	Statement []struct {
		Action   []string `json:"Action"`
		Resource []string `json:"Resource"`
	} `json:"Statement"`
}

// The IAM policy on the DynamoDB section of the segments SDK page allows the actions that the adapter uses, and no
// other, on the table and on its index members_idx.
func TestSegmentsSDKPage_DynamoDBPolicyMatchesTheAdapter(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join(guideRoot, "configure-flags", "segments-sdk.md"))
	require.NoError(t, err)

	blocks := jsonBlock.FindAllSubmatch(page, -1)
	require.Len(t, blocks, 1, "the page shows one JSON policy")

	var doc policy

	require.NoError(t, jsonv2.Unmarshal(blocks[0][1], &doc, jsonkit.Lenient()))
	require.Len(t, doc.Statement, 1)

	assert.ElementsMatch(t, dynamostore.RequiredActions(), doc.Statement[0].Action)
	require.Len(t, doc.Statement[0].Resource, 2)
	assert.Contains(t, doc.Statement[0].Resource[1], "/index/members_idx")
}
