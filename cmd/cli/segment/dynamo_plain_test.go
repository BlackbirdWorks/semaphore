package segment_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
)

// fpAPI is a table that holds the fingerprint items only: the part of the client that the plain connection uses.
type fpAPI struct {
	dynamodbstore.API

	items map[string]string
	fail  error
}

var errTable = errors.New("table failed")

func (f *fpAPI) GetItem(
	_ context.Context, input *dynamodb.GetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.GetItemOutput, error) {
	if f.fail != nil {
		return nil, f.fail
	}

	out := &dynamodb.GetItemOutput{}

	part, isS := input.Key[dynamoproto.AttrPK].(*types.AttributeValueMemberS)
	if !isS {
		return out, nil
	}

	if stamp, ok := f.items[part.Value]; ok {
		out.Item = map[string]types.AttributeValue{
			dynamoproto.AttrFingerprint: &types.AttributeValueMemberS{Value: stamp},
		}
	}

	return out, nil
}

func (f *fpAPI) UpdateItem(
	_ context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	if f.fail != nil {
		return nil, f.fail
	}

	part, isS := input.Key[dynamoproto.AttrPK].(*types.AttributeValueMemberS)
	if !isS {
		return nil, errTable
	}

	if strings.HasPrefix(*input.UpdateExpression, "REMOVE") {
		if _, ok := f.items[part.Value]; !ok {
			return nil, &types.ConditionalCheckFailedException{}
		}

		delete(f.items, part.Value)

		return &dynamodb.UpdateItemOutput{}, nil
	}

	stamp, isStamp := input.ExpressionAttributeValues[":f"].(*types.AttributeValueMemberS)
	if !isStamp {
		return nil, errTable
	}

	f.items[part.Value] = stamp.Value

	return &dynamodb.UpdateItemOutput{}, nil
}

// The fingerprint of a segment is kept in its own item: set, read, forgotten. A forgotten one that is not there is no
// error, and a table that fails makes each call fail.
func TestNewDynamoBackend_fingerprint(t *testing.T) {
	t.Parallel()

	api := &fpAPI{items: map[string]string{}}

	back, err := segment.NewDynamoBackend(api, "seg_table")
	require.NoError(t, err)
	require.NotNil(t, back.Plain)
	require.NoError(t, back.Plain.Ping(t.Context()))

	_, ok, err := back.Plain.Fingerprint(t.Context(), "vip")
	require.NoError(t, err)
	assert.False(t, ok)

	require.NoError(t, back.Plain.SetFingerprint(t.Context(), "vip", "3|abc"))

	stamp, ok, err := back.Plain.Fingerprint(t.Context(), "vip")
	require.NoError(t, err)
	assert.Equal(t, [2]any{"3|abc", true}, [2]any{stamp, ok})

	require.NoError(t, back.Plain.ForgetFingerprint(t.Context(), "vip"))
	require.NoError(t, back.Plain.ForgetFingerprint(t.Context(), "vip"), "a fingerprint that is not there is no error")
	assert.Empty(t, api.items)

	api.fail = errTable

	require.ErrorIs(t, back.Plain.Ping(t.Context()), errTable)
	require.ErrorIs(t, back.Plain.SetFingerprint(t.Context(), "vip", "x"), errTable)
	require.ErrorIs(t, back.Plain.ForgetFingerprint(t.Context(), "vip"), errTable)

	back.Plain.Close()
}

func TestNewDynamoBackend_refusals(t *testing.T) {
	t.Parallel()

	_, err := segment.NewDynamoBackend(nil, "seg_table")
	require.ErrorIs(t, err, dynamodbstore.ErrNilClient)

	_, err = segment.NewDynamoBackend(&fpAPI{}, "")
	require.ErrorIs(t, err, dynamodbstore.ErrBadOptions)
}

// The real connector builds the client of the connection and fails at the first call when the table cannot be reached:
// the command ends with the error of the connection, and writes nothing.
func TestRun_dynamoConnectorUnreachable(t *testing.T) {
	t.Parallel()

	boot := `version: 2
connections:
  ddb:
    type: dynamodb
    region: us-east-1
    endpoint: http://127.0.0.1:1
    table: seg_table
    timeouts: {request: 1s}
    retry: {maxAttempts: 1}
    credentials: {type: static, accessKeyId: {fromEnv: DDB_AK}, secretAccessKey: {fromEnv: DDB_SK}}
`
	skValue := testsecret.Value(t, "Zml4dHVyZS1zay12YWx1ZQ==")
	env := map[string]string{"DDB_AK": "access", "DDB_SK": skValue}

	var out, errOut bytes.Buffer

	deps := segment.Deps{
		LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
		ReadFile: func(name string) ([]byte, error) {
			switch name {
			case ddbBootFile:
				return []byte(boot), nil
			case ddbSegFile:
				return []byte(ddbSegments), nil
			}

			return nil, io.ErrUnexpectedEOF
		},
		Connect: segment.NewConnector(),
	}

	err := segment.Run(t.Context(), []string{cmdStat, flagSegment, ddbSnap, "--config", ddbBootFile, "--segments",
		ddbSegFile}, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	require.Error(t, err)
	assert.Contains(t, err.Error(), `connection "ddb"`)
	assert.Empty(t, out.String())
	// the secret key never shows in the error, in what the command prints, or in its log lines
	assert.NotContains(t, err.Error(), skValue)
	assert.NotContains(t, out.String(), skValue)
	assert.NotContains(t, errOut.String(), skValue)
}
