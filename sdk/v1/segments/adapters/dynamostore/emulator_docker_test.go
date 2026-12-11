//go:build docker

package dynamostore_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// immediate is the pause of a test: none.
func immediate(context.Context, time.Duration) error { return nil }

func TestStore_contract(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	client, table := srv.CreateSegmentTable(t, "writer")

	segmentstest.RunContract(t, func(t *testing.T) (store.Store, segmentstest.ExpireFunc) {
		t.Helper()

		backend, err := dynamostore.New(client, table, dynamostore.WithWait(immediate))
		require.NoError(t, err)

		return backend, func(ctx context.Context, t *testing.T, ref *store.Ref) {
			t.Helper()

			_, expireErr := client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
				TableName: aws.String(table),
				Key: map[string]types.AttributeValue{
					dynamoproto.AttrPK: &types.AttributeValueMemberS{Value: dynamoproto.MetaPK(ref.Name)},
					dynamoproto.AttrSK: &types.AttributeValueMemberS{Value: dynamoproto.SKMeta},
				},
				UpdateExpression: aws.String("SET " + dynamoproto.AttrLockExp + " = :past"),
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":past": &types.AttributeValueMemberN{Value: "0"},
				},
			})
			require.NoError(t, expireErr)
		}
	}, segmentstest.WithReplaceWrites(1))
}
