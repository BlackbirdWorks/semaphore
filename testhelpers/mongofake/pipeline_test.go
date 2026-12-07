package mongofake_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	typeOperator = "$type"
	nowField     = "now"
	matchStage   = "$match"
	fieldUpdated = "updatedAt"
	nowVariable  = "$$NOW"
	clockMs      = int64(1_800_000_000_000)
	collName     = "flags"
	fieldFlag    = "flag"
)

func stampedDoc(id int, flag string, ms int64) bson.D {
	return bson.D{
		{Key: fieldID, Value: id},
		{Key: fieldFlag, Value: flag},
		{Key: fieldUpdated, Value: bson.DateTime(ms)},
	}
}

// facet is the delta statement of the flag source.
func facet(since int64) mongo.Pipeline {
	return mongo.Pipeline{
		{{Key: "$facet", Value: bson.D{
			{Key: "count", Value: bson.A{
				bson.D{
					{
						Key:   matchStage,
						Value: bson.D{{Key: fieldFlag, Value: bson.D{{Key: typeOperator, Value: "string"}}}},
					},
				},
				bson.D{{Key: "$group", Value: bson.D{{Key: fieldID, Value: "$" + fieldFlag}}}},
				bson.D{{Key: "$count", Value: "n"}},
			}},
			{Key: "changed", Value: bson.A{
				bson.D{{Key: matchStage, Value: bson.D{{Key: fieldUpdated, Value: bson.D{
					{Key: "$gte", Value: bson.DateTime(since)}}}}}},
			}},
		}}},
		{{Key: "$addFields", Value: bson.D{{Key: nowField, Value: nowVariable}}}},
	}
}

type facetAnswer struct {
	Count []struct {
		N int32 `bson:"n"`
	} `bson:"count"`
	Changed []bson.D      `bson:"changed"`
	Now     bson.DateTime `bson:"now"`
}

func aggregateOne(t *testing.T, coll *mongo.Collection, pipeline mongo.Pipeline) (facetAnswer, error) {
	t.Helper()

	cursor, err := coll.Aggregate(t.Context(), pipeline)
	if err != nil {
		return facetAnswer{}, fmt.Errorf("aggregate: %w", err)
	}

	var out []facetAnswer

	require.NoError(t, cursor.All(t.Context(), &out))
	require.Len(t, out, 1)

	return out[0], nil
}

func TestServer_Pipeline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		docs      []bson.D
		wantIDs   []any
		since     int64
		wantCount int
	}{
		{name: "empty collection", wantCount: 0},
		{
			name:      "all changed",
			docs:      []bson.D{stampedDoc(1, "a", 100), stampedDoc(2, "b", 200)},
			since:     100,
			wantCount: 2, wantIDs: []any{int32(1), int32(2)},
		},
		{
			name:      "the bound is included",
			docs:      []bson.D{stampedDoc(1, "a", 99), stampedDoc(2, "b", 100)},
			since:     100,
			wantCount: 2, wantIDs: []any{int32(2)},
		},
		{
			name: "names count once, a document without a string name is no flag, no date is in no delta",
			docs: []bson.D{
				stampedDoc(1, "a", 500), stampedDoc(2, "a", 600), {{Key: fieldID, Value: 3}},
				{{Key: fieldID, Value: 4}, {Key: fieldFlag, Value: true}},
				{{Key: fieldID, Value: 5}, {Key: fieldFlag, Value: "c"}, {Key: fieldUpdated, Value: "text"}},
			},
			since:     0,
			wantCount: 2, wantIDs: []any{int32(1), int32(2)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.SetClock(clockMs)
			srv.Set(database, collName, tt.docs...)

			coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

			got, err := aggregateOne(t, coll, facet(tt.since))
			require.NoError(t, err)

			count := 0
			if len(got.Count) > 0 {
				count = int(got.Count[0].N)
			}

			assert.Equal(t, tt.wantCount, count)
			assert.Equal(t, bson.DateTime(clockMs), got.Now)
			assert.Equal(t, len(tt.wantIDs), srv.Reads())

			var ids []any

			for _, doc := range got.Changed {
				ids = append(ids, doc[0].Value)
			}

			assert.Equal(t, tt.wantIDs, ids)
		})
	}
}

func TestServer_Pipeline_Clock(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

	cursor, err := coll.Aggregate(t.Context(), mongo.Pipeline{
		{{Key: "$limit", Value: 1}},
		{{Key: "$project", Value: bson.D{{Key: fieldID, Value: 0}, {Key: nowField, Value: nowVariable}}}},
	})
	require.NoError(t, err)

	var out []struct {
		Now bson.DateTime `bson:"now"`
	}

	require.NoError(t, cursor.All(t.Context(), &out))
	require.Len(t, out, 1)
	assert.Positive(t, int64(out[0].Now), "the clock of the process when none is set")

	srv.SetClock(clockMs)

	cursor, err = coll.Aggregate(t.Context(), mongo.Pipeline{{{Key: "$limit", Value: 1}},
		{{Key: "$project", Value: bson.D{{Key: fieldID, Value: 0}, {Key: nowField, Value: nowVariable}}}}})
	require.NoError(t, err)
	require.NoError(t, cursor.All(t.Context(), &out))
	assert.Equal(t, bson.DateTime(clockMs), out[0].Now)
}

func TestServer_Pipeline_Refusals(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

	_, err := coll.Aggregate(t.Context(), mongo.Pipeline{{{Key: "$sort", Value: bson.D{{Key: fieldID, Value: 1}}}}})
	require.Error(t, err, "a stage the fake does not know")

	srv.SetMaxDocument(10)

	_, err = coll.Aggregate(t.Context(), facet(0))

	var command mongo.CommandError

	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(4031700), command.Code, "an answer over the limit of a document")
}

func TestServer_UpsertRemove(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))
	srv.Upsert(database, collName, stampedDoc(2, "b", 2))
	srv.Upsert(database, collName, stampedDoc(1, "a2", 3))
	srv.Remove(database, collName, 2)

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

	cursor, err := coll.Find(t.Context(), bson.D{})
	require.NoError(t, err)

	var out []bson.D

	require.NoError(t, cursor.All(t.Context(), &out))
	require.Len(t, out, 1)
	assert.Equal(t, "a2", out[0][1].Value)
}

func TestServer_Pipeline_Match(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1),
		bson.D{{Key: fieldID, Value: 2}, {Key: fieldFlag, Value: "b"}},
		bson.D{{Key: fieldID, Value: 3}, {Key: fieldFlag, Value: "c"}, {Key: fieldUpdated, Value: "text"}})

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

	tests := []struct {
		name   string
		filter bson.D
		want   []any
	}{
		{
			name: "not a date",
			filter: bson.D{
				{Key: fieldUpdated, Value: bson.D{{Key: "$not", Value: bson.D{{Key: typeOperator, Value: "date"}}}}},
			},
			want: []any{int32(2), int32(3)},
		},
		{
			name:   "an operator the fake does not know matches nothing",
			filter: bson.D{{Key: fieldUpdated, Value: bson.D{{Key: "$lt", Value: 5}}}},
		},
		{
			name:   "a type the fake does not name matches nothing",
			filter: bson.D{{Key: fieldFlag, Value: bson.D{{Key: typeOperator, Value: "int"}}}},
		},
		{name: "equality", filter: bson.D{{Key: fieldFlag, Value: "b"}}, want: []any{int32(2)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cursor, err := coll.Aggregate(t.Context(), mongo.Pipeline{{{Key: matchStage, Value: tt.filter}}})
			require.NoError(t, err)

			var got []any

			for cursor.Next(t.Context()) {
				got = append(got, cursor.Current.Lookup(fieldID).Int32())
			}

			assert.Equal(t, tt.want, got)
		})
	}
}
