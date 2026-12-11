//go:build docker

package dynamosegment_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// emulatorTable is a table of the shared gopherstack emulator created as the user guide says: keys pk and sk, the index
// changed of the flags, and the sparse index segmembers that only the writer queries.
type emulatorTable struct {
	client *dynamodb.Client
	name   string
}

func newEmulatorTable(t *testing.T) *emulatorTable {
	t.Helper()

	srv := gopherstack.Connect(t)
	client := dynamodb.NewFromConfig(srv.MustAwsConfig(t))
	name := gopherstack.UniqueName(t, "segments")

	stringAttr := func(attr string) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(attr), AttributeType: types.ScalarAttributeTypeS}
	}
	keySchema := func(hash, rng string) []types.KeySchemaElement {
		return []types.KeySchemaElement{
			{AttributeName: aws.String(hash), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(rng), KeyType: types.KeyTypeRange},
		}
	}

	_, err := client.CreateTable(t.Context(), &dynamodb.CreateTableInput{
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
	require.NoError(t, err)

	return &emulatorTable{client: client, name: name}
}

func strAttr(value string) types.AttributeValue { return &types.AttributeValueMemberS{Value: value} }

func (e *emulatorTable) key(partition, sortKey string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{dynamoproto.AttrPK: strAttr(partition), dynamoproto.AttrSK: strAttr(sortKey)}
}

// putMember writes a member item of the keys layout with a plain PutItem, as a hand-managed segment does.
func (e *emulatorTable) putMember(t *testing.T, name, id string) {
	t.Helper()

	partition, err := dynamoproto.MemberPK(name, id)
	require.NoError(t, err)

	_, err = e.client.PutItem(t.Context(), &dynamodb.PutItemInput{
		TableName: aws.String(e.name), Item: e.key(partition, dynamoproto.SKMember),
	})
	require.NoError(t, err)
}

// addToSet adds ids to the set item of a segment with UpdateItem ADD, as the user guide shows.
func (e *emulatorTable) addToSet(t *testing.T, name string, ids ...string) {
	t.Helper()

	_, err := e.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:                 aws.String(e.name),
		Key:                       e.key(dynamoproto.MetaPK(name), dynamoproto.SKSet),
		UpdateExpression:          aws.String("ADD ids :ids"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":ids": &types.AttributeValueMemberSS{Value: ids}},
	})
	require.NoError(t, err)
}

// removeFromSet deletes ids from the set with UpdateItem DELETE.
func (e *emulatorTable) removeFromSet(t *testing.T, name string, ids ...string) {
	t.Helper()

	_, err := e.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:                 aws.String(e.name),
		Key:                       e.key(dynamoproto.MetaPK(name), dynamoproto.SKSet),
		UpdateExpression:          aws.String("DELETE ids :ids"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":ids": &types.AttributeValueMemberSS{Value: ids}},
	})
	require.NoError(t, err)
}

// raiseVersion is what the writer does to announce a change: ADD version 1 and set the time.
func (e *emulatorTable) raiseVersion(t *testing.T, name string, now int) {
	t.Helper()

	_, err := e.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:        aws.String(e.name),
		Key:              e.key(dynamoproto.MetaPK(name), dynamoproto.SKMeta),
		UpdateExpression: aws.String("SET updatedAt = :now ADD version :one"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":now": &types.AttributeValueMemberN{Value: strconv.Itoa(now)},
			":one": &types.AttributeValueMemberN{Value: "1"},
		},
	})
	require.NoError(t, err)
}

func (e *emulatorTable) provider(
	t *testing.T, segs map[string]dynamosegment.SegmentOptions, missing dynamosegment.MissingKey,
) (*dynamosegment.Provider, *dynamosegment.Counters) {
	t.Helper()

	counters := &dynamosegment.Counters{}

	prov, err := dynamosegment.New(e.client, &dynamosegment.Options{
		Table: e.name, Segments: segs, MissingKey: missing, Observer: counters, ConsistentRead: true,
	})
	require.NoError(t, err)

	return prov, counters
}

func contains(t *testing.T, prov *dynamosegment.Provider, lookups ...segment.Lookup) []segment.State {
	t.Helper()

	require.NoError(t, prov.Contains(t.Context(), lookups))

	return states(lookups)
}

func look(name, id string) segment.Lookup { return segment.Lookup{Segment: name, ID: id} }

func TestEmulator_LookupKeys(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.putMember(t, "vip", "alice")
	tbl.putMember(t, "vip", "ünï code")

	prov, counters := tbl.provider(t, keysOnly("vip"), "")

	got := contains(t, prov, look("vip", "alice"), look("vip", "bob"), look("vip", "ünï code"), look("vip", ""))

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.Member, segment.NotMember}, got)
	assert.Equal(t, uint64(1), counters.Snapshot().RoundTrips, "one BatchGetItem")
}

func TestEmulator_LookupSet(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.addToSet(t, "vip", "alice")
	tbl.addToSet(t, "vip", "bob", "carol")

	prov, counters := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		"vip": {Layout: dynamosegment.LayoutSet},
	}, "")

	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.NotMember},
		contains(t, prov, look("vip", "alice"), look("vip", "carol"), look("vip", "dave")))

	tbl.removeFromSet(t, "vip", "carol")

	assert.Equal(t, []segment.State{segment.NotMember}, contains(t, prov, look("vip", "carol")))
	assert.Equal(t, uint64(2), counters.Snapshot().RoundTrips)
}

func TestEmulator_Snapshot(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.addToSet(t, "vip", "alice", "bob")

	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		"vip": {Layout: dynamosegment.LayoutSet, MetaVersion: true},
	}, "")

	ids, err := collect(prov, "vip")
	require.NoError(t, err)
	slices.Sort(ids)
	assert.Equal(t, []string{"alice", "bob"}, ids)

	size, err := prov.Size(t.Context(), "vip")
	require.NoError(t, err)
	assert.Equal(t, 2, size)

	_, err = collect(prov, "none")
	require.ErrorIs(t, err, segment.ErrSegmentMissing)
}

func TestEmulator_MetadataVersion(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		"vip": {Layout: dynamosegment.LayoutSet, MetaVersion: true},
	}, "")

	require.NoError(t, prov.Init(t.Context()), "the table can be read")
	require.NoError(t, prov.RefreshMeta(t.Context()))

	_, err := prov.Version(t.Context(), "vip")
	require.ErrorIs(t, err, segment.ErrNoVersion, "no metadata item")

	tokens := make([]string, 0, 3)

	for i := range 3 {
		tbl.raiseVersion(t, "vip", 1_796_000_000_000+i)
		require.NoError(t, prov.RefreshMeta(t.Context()))

		token, verr := prov.Version(t.Context(), "vip")
		require.NoError(t, verr)

		tokens = append(tokens, token)
	}

	require.Len(t, tokens, 3)

	for i, token := range tokens {
		assert.True(t, strings.HasPrefix(token, "m:"+strconv.Itoa(i+1)+":"), "the token carries the version: %s", token)
	}

	assert.Len(t, slices.Compact(slices.Clone(tokens)), 3, "every raise is a new token")

	meta, ok := prov.MetaOf("vip")
	require.True(t, ok)
	assert.Equal(t, int64(3), meta.Version)
}

func TestEmulator_ExplicitVersionKey(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		"vip": {VersionKey: "ver#vip"},
	}, "")

	token, err := prov.Version(t.Context(), "vip")
	require.NoError(t, err)
	assert.Equal(t, segment.AbsentVersion, token, "no item")

	_, err = tbl.client.PutItem(t.Context(), &dynamodb.PutItemInput{
		TableName: aws.String(tbl.name),
		Item: map[string]types.AttributeValue{
			dynamoproto.AttrPK: strAttr("ver#vip"), dynamoproto.AttrSK: strAttr(dynamoproto.SKMeta),
			dynamoproto.AttrVersion: strAttr("r7"),
		},
	})
	require.NoError(t, err)

	token, err = prov.Version(t.Context(), "vip")
	require.NoError(t, err)
	assert.Equal(t, "v:r7", token)
}

func TestEmulator_MissingKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		missing dynamosegment.MissingKey
		want    segment.State
	}{
		{name: "notMember", missing: dynamosegment.MissingNotMember, want: segment.NotMember},
		{name: "unknown", missing: dynamosegment.MissingUnknown, want: segment.Unknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tbl := newEmulatorTable(t)
			prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
				"vip": {Layout: dynamosegment.LayoutSet},
			}, tt.missing)

			lookups := []segment.Lookup{look("vip", "alice")}

			// a segment that is not there is not a failure of the call: the policy says what the lookup becomes
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.Equal(t, tt.want, lookups[0].State)
		})
	}
}

func TestEmulator_IDOverTheLimit(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.putMember(t, "vip", "alice")

	prov, counters := tbl.provider(t, keysOnly("vip"), "")

	lookups := []segment.Lookup{look("vip", strings.Repeat("a", dynamoproto.MaxIDBytes+1)), look("vip", "alice")}
	require.NoError(t, prov.Contains(t.Context(), lookups))

	assert.Equal(t, []segment.State{segment.Unknown, segment.Member}, states(lookups))
	assert.Equal(t, uint64(1), counters.Snapshot().Oversized)

	longest := strings.Repeat("b", dynamoproto.MaxIDBytes)
	tbl.putMember(t, "vip", longest)
	assert.Equal(t, []segment.State{segment.Member}, contains(t, prov, look("vip", longest)),
		"the longest id the service accepts is a member")
}

func TestEmulator_MoreThanAHundredKeys(t *testing.T) {
	t.Parallel()

	const total = 250

	tbl := newEmulatorTable(t)
	prov, counters := tbl.provider(t, keysOnly("vip"), "")

	lookups := make([]segment.Lookup, total)
	want := make([]segment.State, total)

	for i := range total {
		id := "m" + strconv.Itoa(i)
		lookups[i] = look("vip", id)
		want[i] = segment.NotMember

		if i%3 == 0 {
			tbl.putMember(t, "vip", id)

			want[i] = segment.Member
		}
	}

	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, want, states(lookups))
	assert.Equal(t, uint64(3), counters.Snapshot().RoundTrips, "250 distinct keys are three requests of at most 100")
}

func TestEmulator_TableDoesNotExist(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.name += "-gone"

	prov, counters := tbl.provider(t, keysOnly("vip"), "")

	lookups := []segment.Lookup{look("vip", "alice")}
	err := prov.Contains(t.Context(), lookups)

	require.ErrorIs(t, err, dynamosegment.ErrServer, "the service refused: no such table")
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	assert.Equal(t, uint64(1), counters.Snapshot().Failures[dynamosegment.ClassServer.String()])

	require.Error(t, prov.Init(context.Background()), "the check at the start fails the same way")
	assert.NotContains(t, err.Error(), tbl.name, "the table name is not in the error")
}
