//go:build docker

package dynamodbstore_test

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

// The limit of the writer on the id of a member of the keys layout (dynamoproto.MaxIndexedIDBytes) is the limit of the
// service on the sort key of the index of the members: a member item whose id has that many bytes is stored, one byte
// more is refused by the service, and the check of the writer draws the line at the same byte. The emulator accepted
// any length until gopherstack 1.10.2 (https://github.com/BlackbirdWorks/gopherstack/issues/2579).
func TestEmulator_indexSortKeyLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		idBytes     int
		wantStored  bool
		wantChecked bool
	}{
		{name: "at the limit", idBytes: dynamoproto.MaxIndexedIDBytes, wantStored: true, wantChecked: true},
		{name: "one byte over", idBytes: dynamoproto.MaxIndexedIDBytes + 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, table := newClient(t)
			id := strings.Repeat("k", tt.idBytes)

			partition, err := dynamoproto.MemberPK(segKeys, id)
			require.NoError(t, err)

			key := map[string]types.AttributeValue{
				dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: partition},
				dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: dynamoproto.SKMember},
			}
			item := map[string]types.AttributeValue{
				dynamoproto.AttrSeg: &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(segKeys)},
				dynamoproto.AttrMID: &types.AttributeValueMemberS{Value: id},
			}

			maps.Copy(item, key)

			_, err = client.PutItem(instantCtx(t), &dynamodb.PutItemInput{TableName: aws.String(table), Item: item})

			if tt.wantStored {
				require.NoError(t, err)
			} else {
				apiErr, ok := errors.AsType[smithy.APIError](err)
				require.True(t, ok, "an API error of the service: %v", err)
				assert.Equal(t, "ValidationException", apiErr.ErrorCode())
			}

			got, err := client.GetItem(instantCtx(t), &dynamodb.GetItemInput{
				TableName: aws.String(table), Key: key, ConsistentRead: aws.Bool(true),
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantStored, len(got.Item) > 0, "the item is stored only when the service accepted it")

			assert.Equal(t, tt.wantChecked, dynamoproto.CheckIndexedID(id) == nil, "the check of the writer agrees")
		})
	}
}
