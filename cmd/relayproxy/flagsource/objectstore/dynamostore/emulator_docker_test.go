//go:build docker

package dynamostore_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const attrFlag = "flag"

// emulatorAttempts is the number of attempts of a request to the emulator, the first one included. The default of the
// relay is 3. TODO: remove the raise (the default is enough) when BlackbirdWorks/gopherstack issue 2568 is fixed.
const emulatorAttempts = 10

// emulator is a table of the shared gopherstack emulator, with a store on it.
type emulator struct {
	admin *dynamodb.Client
	store *dynamostore.Store
	table string
}

func startEmulator(t *testing.T, name string) *emulator {
	t.Helper()

	srv := gopherstack.Connect(t)
	table := gopherstack.UniqueName(t, name)

	admin := dynamodb.NewFromConfig(srv.MustAwsConfig(t))

	_, err := admin.CreateTable(t.Context(), &dynamodb.CreateTableInput{
		TableName:   aws.String(table),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String(attrFlag), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{{AttributeName: aws.String(attrFlag), KeyType: types.KeyTypeHash}},
	})
	require.NoError(t, err)

	fac := connection.New()
	require.NoError(t, fac.Set(connName, &connection.AWSSpec{
		Type: connection.KindDynamoDB,
		// A 1 MB scan fails now and then on a loaded host, and the three attempts of the SDK default can fail
		// together (BlackbirdWorks/gopherstack issue 2568, reproduced with a bare SDK client). The tests raise the
		// setting `retry.maxAttempts` (default 3) to tolerate the emulator dropping connections: a store that cannot
		// read the table at all still fails them. TODO: remove the raise when that issue is fixed.
		Region: gopherstack.Region, Endpoint: srv.Endpoint, Retry: connection.Retry{MaxAttempts: emulatorAttempts},
		Credentials: connection.Credentials{
			Type:            connection.CredentialsStatic,
			AccessKeyID:     connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}))

	return &emulator{admin: admin, store: dynamostore.New(fac, connName, nil), table: table}
}

func (e *emulator) put(t *testing.T, item map[string]types.AttributeValue) {
	t.Helper()

	_, err := e.admin.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String(e.table), Item: item})
	require.NoError(t, err)
}

func (e *emulator) get(t *testing.T) (objectstore.Object, error) {
	t.Helper()

	return read(t.Context(), e.store, e.table+".json", "")
}

func str(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}
func num(value string) *types.AttributeValueMemberN {
	return &types.AttributeValueMemberN{Value: value}
}

// typesBody is the flag set file of the items of TestEmulator_Types: a number has the digits DynamoDB sends.
func typesBody() string {
	return `{"alpha":{},"zeta":{"big":123456789012345678901234567890,"none":null,"on":true,"pct":12.5,` +
		`"rule":{"a":1,"variation":"on"},"steps":[1,"two"],"tags":["a","b"]}}`
}

func okBody() string { return `{"ok":{}}` }

func emptyBody() string { return `{}` }

// The items of a table of flags, with every attribute type the store reads, come out as the flag set file.
func TestEmulator_Types(t *testing.T) {
	t.Parallel()

	emu := startEmulator(t, "types")

	emu.put(t, map[string]types.AttributeValue{
		attrFlag: str("zeta"),
		"on":     &types.AttributeValueMemberBOOL{Value: true},
		"none":   &types.AttributeValueMemberNULL{Value: true},
		"pct":    num("12.50"),
		"big":    num("123456789012345678901234567890"),
		"steps":  &types.AttributeValueMemberL{Value: []types.AttributeValue{num("1"), str("two")}},
		"rule": &types.AttributeValueMemberM{
			Value: map[string]types.AttributeValue{"variation": str("on"), "a": num("1")},
		},
		"tags": &types.AttributeValueMemberSS{Value: []string{"b", "a"}},
	})
	emu.put(t, map[string]types.AttributeValue{attrFlag: str("alpha")})

	obj, err := emu.get(t)
	require.NoError(t, err)
	assert.Equal(t, typesBody(), string(obj.Bytes))
}

func TestEmulator_Binary(t *testing.T) {
	t.Parallel()

	emu := startEmulator(t, "binary")

	emu.put(t, map[string]types.AttributeValue{attrFlag: str("ok")})
	emu.put(t, map[string]types.AttributeValue{
		attrFlag: str("blob"), "bytes": &types.AttributeValueMemberB{Value: []byte{1, 2}},
	})

	obj, err := emu.get(t)
	require.NoError(t, err)
	assert.Equal(t, okBody(), string(obj.Bytes))
}

// A table of more than one page of a scan (1 MB) is read whole, and the same table gives the same ETag again.
func TestEmulator_Pages(t *testing.T) {
	t.Parallel()

	emu := startEmulator(t, "pages")

	filler := strings.Repeat("x", 100_000)

	var want strings.Builder

	want.WriteString("{")

	const items = 25 // 2.5 MB of items: three pages at least

	for i := range items {
		name := "flag-" + strconv.Itoa(1000+i)
		emu.put(t, map[string]types.AttributeValue{attrFlag: str(name), "note": str(filler)})

		if i > 0 {
			want.WriteString(",")
		}

		want.WriteString(`"` + name + `":{"note":"` + filler + `"}`)
	}

	want.WriteString("}")

	const big = 16 << 20

	first, err := emu.store.Get(t.Context(), objectstore.GetRequest{Key: emu.table + ".json", Limit: big})
	require.NoError(t, err)
	assert.Equal(t, want.String(), string(first.Bytes))

	again, err := emu.store.Get(t.Context(), objectstore.GetRequest{Key: emu.table + ".json", Limit: big})
	require.NoError(t, err)
	assert.Equal(t, first.ETag, again.ETag)

	_, err = emu.store.Get(t.Context(), objectstore.GetRequest{Key: emu.table + ".json", ETag: first.ETag, Limit: big})
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	_, err = emu.store.Get(t.Context(), objectstore.GetRequest{Key: emu.table + ".json", Limit: 150_000})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
}

func TestEmulator_Tables(t *testing.T) {
	t.Parallel()

	emu := startEmulator(t, "empty")

	obj, err := emu.get(t)
	require.NoError(t, err)
	assert.Equal(t, emptyBody(), string(obj.Bytes), "an empty table is the empty flag set")

	_, err = read(t.Context(), emu.store, emu.table+"-missing.json", "")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}
