//go:build docker

package dynamosegment_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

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
// changed of the flags, and the sparse index members_idx that only the writer queries.
type emulatorTable struct {
	client *dynamodb.Client
	name   string
}

func newEmulatorTable(t *testing.T) *emulatorTable {
	t.Helper()

	return newEmulatorTableOn(t, gopherstack.Connect(t))
}

// newEmulatorTableOn makes the table on the emulator srv.
func newEmulatorTableOn(t *testing.T, srv *gopherstack.Server) *emulatorTable {
	t.Helper()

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

func strAttr(value string) *types.AttributeValueMemberS {
	return &types.AttributeValueMemberS{Value: value}
}

func itemKey(partition, sortKey string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{dynamoproto.AttrPK: strAttr(partition), dynamoproto.AttrSK: strAttr(sortKey)}
}

// putMember writes a member item of the keys layout with a plain PutItem, as a hand-managed segment does.
func (e *emulatorTable) putMember(t *testing.T, id string) {
	t.Helper()

	partition, err := dynamoproto.MemberPK(segVIP, id)
	require.NoError(t, err)

	_, err = e.client.PutItem(t.Context(), &dynamodb.PutItemInput{
		TableName: aws.String(e.name), Item: itemKey(partition, dynamoproto.SKMember),
	})
	require.NoError(t, err)
}

// addToSet adds ids to the set item of the segment vip with UpdateItem ADD, as the user guide shows.
func (e *emulatorTable) addToSet(t *testing.T, ids ...string) {
	t.Helper()

	_, err := e.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:                 aws.String(e.name),
		Key:                       itemKey(dynamoproto.MetaPK(segVIP), dynamoproto.SKSet),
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
		Key:                       itemKey(dynamoproto.MetaPK(name), dynamoproto.SKSet),
		UpdateExpression:          aws.String("DELETE ids :ids"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":ids": &types.AttributeValueMemberSS{Value: ids}},
	})
	require.NoError(t, err)
}

// raiseVersion is what the writer does to announce a change: ADD version 1 and set the time.
func (e *emulatorTable) raiseVersion(t *testing.T, now int) {
	t.Helper()

	_, err := e.client.UpdateItem(t.Context(), &dynamodb.UpdateItemInput{
		TableName:        aws.String(e.name),
		Key:              itemKey(dynamoproto.MetaPK(segVIP), dynamoproto.SKMeta),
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
		LookupTimeout: 10 * time.Second,
	})
	require.NoError(t, err)

	return prov, counters
}

func contains(t *testing.T, prov *dynamosegment.Provider, lookups ...segment.Lookup) []segment.State {
	t.Helper()

	require.NoError(t, prov.Contains(t.Context(), lookups))

	return states(lookups)
}

func look(id string) segment.Lookup { return segment.Lookup{Segment: segVIP, ID: id} }

func TestEmulator_LookupKeys(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.putMember(t, memAlice)
	tbl.putMember(t, "ünï code")

	prov, counters := tbl.provider(t, keysOnly(segVIP), "")

	got := contains(t, prov, look(memAlice), look(memBob), look("ünï code"), look(""))

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.Member, segment.NotMember}, got)
	assert.Equal(t, uint64(1), counters.Snapshot().RoundTrips, "one BatchGetItem")
}

func TestEmulator_LookupSet(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.addToSet(t, memAlice)
	tbl.addToSet(t, memBob, "carol")

	prov, counters := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		segVIP: {Layout: dynamosegment.LayoutSet},
	}, "")

	assert.Equal(t, []segment.State{segment.Member, segment.Member, segment.NotMember},
		contains(t, prov, look(memAlice), look("carol"), look("dave")))

	tbl.removeFromSet(t, segVIP, "carol")

	assert.Equal(t, []segment.State{segment.NotMember}, contains(t, prov, look("carol")))
	assert.Equal(t, uint64(2), counters.Snapshot().RoundTrips)
}

func TestEmulator_Snapshot(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.addToSet(t, memAlice, memBob)

	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		segVIP: {Layout: dynamosegment.LayoutSet, MetaVersion: true},
	}, "")

	ids, err := collect(prov, segVIP)
	require.NoError(t, err)
	slices.Sort(ids)
	assert.Equal(t, []string{memAlice, memBob}, ids)

	size, err := prov.Size(t.Context(), segVIP)
	require.NoError(t, err)
	assert.Equal(t, 2, size)

	_, err = collect(prov, "none")
	require.ErrorIs(t, err, segment.ErrSegmentMissing)
}

func TestEmulator_MetadataVersion(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		segVIP: {Layout: dynamosegment.LayoutSet, MetaVersion: true},
	}, "")

	require.NoError(t, prov.Init(t.Context()), "the table can be read")
	require.NoError(t, prov.RefreshMeta(t.Context()))

	_, err := prov.Version(t.Context(), segVIP)
	require.ErrorIs(t, err, segment.ErrNoVersion, "no metadata item")

	tokens := make([]string, 0, 3)

	for i := range 3 {
		tbl.raiseVersion(t, 1_796_000_000_000+i)
		require.NoError(t, prov.RefreshMeta(t.Context()))

		token, verr := prov.Version(t.Context(), segVIP)
		require.NoError(t, verr)

		tokens = append(tokens, token)
	}

	require.Len(t, tokens, 3)

	for i, token := range tokens {
		assert.True(t, strings.HasPrefix(token, "m:"+strconv.Itoa(i+1)+":"), "the token carries the version: %s", token)
	}

	assert.Len(t, slices.Compact(slices.Clone(tokens)), 3, "every raise is a new token")

	meta, ok := prov.MetaOf(segVIP)
	require.True(t, ok)
	assert.Equal(t, int64(3), meta.Version)
}

func TestEmulator_ExplicitVersionKey(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		segVIP: {VersionKey: "ver#vip"},
	}, "")

	token, err := prov.Version(t.Context(), segVIP)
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

	token, err = prov.Version(t.Context(), segVIP)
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
				segVIP: {Layout: dynamosegment.LayoutSet},
			}, tt.missing)

			lookups := []segment.Lookup{look(memAlice)}

			// a segment that is not there is not a failure of the call: the policy says what the lookup becomes
			require.NoError(t, prov.Contains(t.Context(), lookups))
			assert.Equal(t, tt.want, lookups[0].State)
		})
	}
}

func TestEmulator_IDOverTheLimit(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	tbl.putMember(t, memAlice)

	prov, counters := tbl.provider(t, keysOnly(segVIP), "")

	lookups := []segment.Lookup{look(strings.Repeat("a", dynamoproto.MaxIDBytes+1)), look(memAlice)}
	require.NoError(t, prov.Contains(t.Context(), lookups))

	assert.Equal(t, []segment.State{segment.Unknown, segment.Member}, states(lookups))
	assert.Equal(t, uint64(1), counters.Snapshot().Oversized)

	longest := strings.Repeat("b", dynamoproto.MaxIDBytes)
	tbl.putMember(t, longest)
	assert.Equal(t, []segment.State{segment.Member}, contains(t, prov, look(longest)),
		"the longest id the service accepts is a member")
}

func TestEmulator_MoreThanAHundredKeys(t *testing.T) {
	t.Parallel()

	const total = 250

	tbl := newEmulatorTable(t)
	prov, counters := tbl.provider(t, keysOnly(segVIP), "")

	lookups := make([]segment.Lookup, total)
	want := make([]segment.State, total)

	for i := range total {
		id := "m" + strconv.Itoa(i)
		lookups[i] = look(id)
		want[i] = segment.NotMember

		if i%3 == 0 {
			tbl.putMember(t, id)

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

	prov, counters := tbl.provider(t, keysOnly(segVIP), "")

	lookups := []segment.Lookup{look(memAlice)}
	err := prov.Contains(t.Context(), lookups)

	require.ErrorIs(t, err, dynamosegment.ErrServer, "the service refused: no such table")
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	assert.Equal(t, uint64(1), counters.Snapshot().Failures[dynamosegment.ClassServer.String()])

	require.Error(t, prov.Init(context.Background()), "the check at the start fails the same way")
	assert.NotContains(t, err.Error(), tbl.name, "the table name is not in the error")
}

// An ids that is not a String Set is an error on lookup and on the snapshot pull; an item that DELETE emptied (the
// service removes the attribute) is an empty set.
func TestEmulator_IDsOfAnotherTypeAndAnEmptiedSet(t *testing.T) {
	t.Parallel()

	tbl := newEmulatorTable(t)
	prov, _ := tbl.provider(t, map[string]dynamosegment.SegmentOptions{
		segVIP: {Layout: dynamosegment.LayoutSet, MetaVersion: true},
	}, "")
	key := itemKey(dynamoproto.MetaPK(segVIP), dynamoproto.SKSet)

	tests := []struct {
		ids  types.AttributeValue
		name string
	}{
		{name: nameString, ids: strAttr(memAlice)},
		{name: nameList, ids: &types.AttributeValueMemberL{Value: []types.AttributeValue{strAttr(memAlice)}}},
		{name: nameNumberSet, ids: &types.AttributeValueMemberNS{Value: []string{"1"}}},
		{name: "an empty list", ids: &types.AttributeValueMemberL{}},
	}

	for _, tt := range tests {
		item := itemKey(dynamoproto.MetaPK(segVIP), dynamoproto.SKSet)
		item[dynamoproto.AttrIDs] = tt.ids

		_, err := tbl.client.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String(tbl.name), Item: item})
		require.NoError(t, err, tt.name)

		lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}
		err = prov.Contains(t.Context(), lookups)

		require.ErrorIs(t, err, dynamosegment.ErrServer, tt.name)
		assert.Equal(t, segment.Unknown, lookups[0].State, tt.name)

		_, err = collect(prov, segVIP)
		require.ErrorIs(t, err, dynamosegment.ErrServer, tt.name)
	}

	_, err := tbl.client.DeleteItem(t.Context(), &dynamodb.DeleteItemInput{TableName: aws.String(tbl.name), Key: key})
	require.NoError(t, err)

	// the set item as the writer leaves it after the last member goes: DELETE ids of the last element removes the
	// attribute and keeps the item (the emulator refused that DELETE until gopherstack 1.10.2, #2576)
	tbl.addToSet(t, memAlice)
	tbl.removeFromSet(t, segVIP, memAlice)

	gone, err := tbl.client.GetItem(t.Context(), &dynamodb.GetItemInput{
		TableName: aws.String(tbl.name), Key: key, ConsistentRead: aws.Bool(true),
	})
	require.NoError(t, err)
	require.NotEmpty(t, gone.Item, "the item is kept")
	assert.NotContains(t, gone.Item, dynamoproto.AttrIDs, "the attribute is removed with its last member")

	lookups := []segment.Lookup{{Segment: segVIP, ID: memAlice}}

	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, segment.NotMember, lookups[0].State, "an emptied set has no member")

	ids, err := collect(prov, segVIP)
	assert.Empty(t, ids)
	require.NotErrorIs(t, err, dynamosegment.ErrServer, "empty or missing, never an error of type")

	// NULL is absent: a writer or a hand edit may store it for an emptied set
	nullItem := itemKey(dynamoproto.MetaPK(segVIP), dynamoproto.SKSet)
	nullItem[dynamoproto.AttrIDs] = &types.AttributeValueMemberNULL{Value: true}

	_, err = tbl.client.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String(tbl.name), Item: nullItem})
	require.NoError(t, err)

	lookups = []segment.Lookup{{Segment: segVIP, ID: memAlice}}

	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, segment.NotMember, lookups[0].State, "a NULL ids is an empty set")

	ids, err = collect(prov, segVIP)
	require.NoError(t, err)
	assert.Empty(t, ids)

	size, err := prov.Size(t.Context(), segVIP)
	require.NoError(t, err)
	assert.Zero(t, size)
}
