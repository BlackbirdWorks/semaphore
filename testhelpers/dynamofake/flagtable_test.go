package dynamofake_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

func TestServer_FlagTable(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.CreateFlagTable(flagsTable)

	require.NoError(t, srv.PutFlag(flagsTable, "f", "a", `{"v":{"S":"x"}}`, 5))
	require.NoError(t, srv.PutTombstone(flagsTable, "f", "b", 6))
	require.Error(t, srv.PutFlag("missing", "f", "a", `{}`, 1))

	query := queryOf(changed)
	query.ExpressionAttributeValues = map[string]types.AttributeValue{valPK: str("v1#f")}

	out, err := clientOn(t, srv).Query(t.Context(), query)
	require.NoError(t, err)

	assert.Equal(t, []string{"flag#a", "flag#b"}, sortKeys(out.Items), "both items are in the index")
}
