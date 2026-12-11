package docstest_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
)

var jsonBlock = regexp.MustCompile("(?s)```json\n(.*?)```")

// policy is the shape of the IAM policy that the page shows.
type policy struct {
	Statement []struct {
		Action   []string `json:"action"`
		Resource []string `json:"resource"`
	} `json:"statement"`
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

// The set size estimate and its two examples on the DynamoDB section are computed with the same function that the writer
// uses, so a change of the rule or of the limit fails here.
func TestSegmentsSDKPage_DynamoDBSetEstimate(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join(guideRoot, "configure-flags", "segments-sdk.md"))
	require.NoError(t, err)

	const headroom = 1024 // the room that the writer keeps for the other attributes of the item

	overhead := dynamoproto.SetItemBytes("vip", nil)
	fit := func(idBytes int) int { return (dynamoproto.MaxItemBytes - headroom - overhead) / idBytes }

	tests := []struct {
		name    string
		idBytes int
		want    string
	}{
		{name: "a UUID", idBytes: 36, want: "at most 11,348 ids"},
		{name: "twenty bytes", idBytes: 20, want: "at most 20,428 ids"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, fmt.Sprintf("at most %s ids", thousands(fit(tt.idBytes))))
			assert.Contains(t, string(page), tt.want)
		})
	}

	assert.Contains(t, string(page), fmt.Sprintf("(%d - %d - %d - length of the segment name)",
		dynamoproto.MaxItemBytes, headroom, overhead-len("vip")))
	assert.Contains(t, string(page), fmt.Sprintf("at most %d bytes", dynamoproto.MaxIndexedIDBytes))
}

// thousands writes n with a comma between the thousands.
func thousands(n int) string {
	text := strconv.Itoa(n)
	if len(text) <= 3 {
		return text
	}

	return text[:len(text)-3] + "," + text[len(text)-3:]
}
