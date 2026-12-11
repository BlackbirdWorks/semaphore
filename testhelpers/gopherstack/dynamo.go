package gopherstack

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

// DynamoClient returns a DynamoDB client on the emulator.
func (s *Server) DynamoClient(tb testing.TB) *dynamodb.Client {
	tb.Helper()

	return dynamodb.NewFromConfig(s.MustAwsConfig(tb))
}

// CreateSegmentTable creates a table named UniqueName(t, prefix) as the user guide says for flags and segments: keys
// pk and sk, the index changed of the flags, and the sparse index members_idx of the segment writer. It returns the
// client and the name.
func (s *Server) CreateSegmentTable(tb testing.TB, prefix string) (*dynamodb.Client, string) {
	tb.Helper()

	client := s.DynamoClient(tb)
	name := UniqueName(tb, prefix)

	stringAttr := func(attr string) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: types.ScalarAttributeTypeS}
	}
	keySchema := func(hash, rng string) []types.KeySchemaElement {
		return []types.KeySchemaElement{
			{AttributeName: aws.String(hash), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(rng), KeyType: types.KeyTypeRange},
		}
	}

	_, err := client.CreateTable(tb.Context(), &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			stringAttr(dynamoproto.AttrPK), stringAttr(dynamoproto.AttrSK),
			{AttributeName: aws.String("upd"), AttributeType: types.ScalarAttributeTypeN},
			stringAttr(dynamoproto.AttrSeg), stringAttr(dynamoproto.AttrMID),
		},
		KeySchema: keySchema(dynamoproto.AttrPK, dynamoproto.AttrSK),
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName:  aws.String("changed"),
				KeySchema:  keySchema(dynamoproto.AttrPK, "upd"),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
			},
			{
				IndexName:  aws.String(dynamoproto.IndexMembers),
				KeySchema:  keySchema(dynamoproto.AttrSeg, dynamoproto.AttrMID),
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeKeysOnly},
			},
		},
	})
	require.NoError(tb, err)

	return client, name
}
