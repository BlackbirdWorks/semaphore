package mongofake_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"

	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	typeOperator   = "$type"
	nowField       = "now"
	matchStage     = "$match"
	groupStage     = "$group"
	fieldDocs      = "docs"
	fieldUnstamped = "unstamped"
	projectStage   = "$project"
	opEq           = "$eq"
	typeString     = "string"
	fieldTotal     = "total"
	opSum          = "$sum"
	stageLimit     = "$limit"
	stageCount     = "$count"
	refFlag        = "$flag"
	fieldText      = "text"
	fieldSame      = "same"
	fieldUpdated   = "updatedAt"
	nowVariable    = "$$NOW"
	clockMs        = int64(1_800_000_000_000)
	collName       = "flags"
	fieldFlag      = "flag"
	marker         = "semaphoreCount"
)

func stampedDoc(id int, flag string, ms int64) bson.D {
	return bson.D{
		{Key: fieldID, Value: id},
		{Key: fieldFlag, Value: flag},
		{Key: fieldUpdated, Value: bson.DateTime(ms)},
	}
}

// statement is the delta statement of the flag source.
func statement(since int64) mongo.Pipeline { return statementOn(collName, since) }

// statementOn is the statement for the collection.
func statementOn(coll string, since int64) mongo.Pipeline {
	isString := bson.D{{Key: opEq, Value: bson.A{bson.D{{Key: typeOperator, Value: "$" + fieldFlag}}, typeString}}}
	isDate := bson.D{{Key: opEq, Value: bson.A{bson.D{{Key: typeOperator, Value: "$" + fieldUpdated}}, "date"}}}

	return mongo.Pipeline{
		{{Key: projectStage, Value: bson.D{
			{Key: fieldID, Value: 0},
			{Key: fieldFlag, Value: 1},
			{Key: "isName", Value: isString},
			{Key: "isStamped", Value: isDate},
		}}},
		{{Key: matchStage, Value: bson.D{{Key: "isName", Value: true}}}},
		{{Key: groupStage, Value: bson.D{
			{Key: fieldID, Value: "$" + fieldFlag},
			{Key: fieldDocs, Value: bson.D{{Key: opSum, Value: 1}}},
			{
				Key:   fieldUnstamped,
				Value: bson.D{{Key: opSum, Value: bson.D{{Key: "$cond", Value: bson.A{"$isStamped", 0, 1}}}}},
			},
		}}},
		{{Key: groupStage, Value: bson.D{
			{Key: fieldID, Value: nil},
			{Key: "names", Value: bson.D{{Key: opSum, Value: 1}}},
			{Key: fieldDocs, Value: bson.D{{Key: opSum, Value: "$docs"}}},
			{Key: fieldUnstamped, Value: bson.D{{Key: opSum, Value: "$unstamped"}}},
		}}},
		{{Key: projectStage, Value: bson.D{
			{Key: fieldID, Value: 0},
			{Key: fieldDocs, Value: 1},
			{Key: fieldUnstamped, Value: 1},
			{Key: "names", Value: 1},
		}}},
		{{Key: "$addFields", Value: bson.D{{Key: nowField, Value: nowVariable}, {Key: marker, Value: true}}}},
		{{Key: "$unionWith", Value: bson.D{{Key: "coll", Value: coll}, {Key: "pipeline", Value: mongo.Pipeline{
			{
				{
					Key:   matchStage,
					Value: bson.D{{Key: fieldUpdated, Value: bson.D{{Key: "$gte", Value: bson.DateTime(since)}}}},
				},
			},
		}}}}},
	}
}

// answer is what the statement gives: the changed documents, and the count document when there is one.
type answer struct {
	Counts *struct {
		Names     int32         `bson:"names"`
		Docs      int32         `bson:"docs"`
		Unstamped int32         `bson:"unstamped"`
		Now       bson.DateTime `bson:"now"`
	}
	Changed []any
}

func aggregateOne(t *testing.T, coll *mongo.Collection, pipeline mongo.Pipeline) (answer, error) {
	t.Helper()

	cursor, err := coll.Aggregate(t.Context(), pipeline)
	if err != nil {
		return answer{}, fmt.Errorf("aggregate: %w", err)
	}

	var (
		out []bson.Raw
		got answer
	)

	require.NoError(t, cursor.All(t.Context(), &out))

	for _, raw := range out {
		if raw.Lookup(marker).Type == 0 {
			got.Changed = append(got.Changed, raw.Lookup(fieldID).Int32())

			continue
		}

		got.Counts = &struct {
			Names     int32         `bson:"names"`
			Docs      int32         `bson:"docs"`
			Unstamped int32         `bson:"unstamped"`
			Now       bson.DateTime `bson:"now"`
		}{}

		require.NoError(t, bson.Unmarshal(raw, got.Counts))
	}

	return got, nil
}

// shape is one collection content with what the statement answers over it.
type shape struct {
	name         string
	docs         []bson.D
	wantChanged  []any
	wantNames    int32
	wantDocs     int32
	wantUnstamp  int32
	wantNoCounts bool
	since        int64
}

// shapes are the shapes of document that a real server was measured on. The docker test runs the same table against a
// real server.
func shapes() []shape {
	plain := func(id int, fields ...bson.E) bson.D {
		return append(bson.D{{Key: fieldID, Value: id}}, fields...)
	}

	date := bson.E{Key: fieldUpdated, Value: bson.DateTime(500)}
	named := bson.E{Key: fieldFlag, Value: "a"}

	return []shape{
		{name: "empty collection", wantNoCounts: true},
		{
			name:        "one stamped",
			docs:        []bson.D{plain(1, named, date)},
			wantNames:   1,
			wantDocs:    1,
			wantChanged: []any{int32(1)},
		},
		{
			name: "the bound is included", docs: []bson.D{plain(1, named, date)}, since: 500,
			wantNames: 1, wantDocs: 1, wantChanged: []any{int32(1)},
		},
		{
			name:      "the bound is excluded below",
			docs:      []bson.D{plain(1, named, date)},
			since:     501,
			wantNames: 1,
			wantDocs:  1,
		},
		{name: "no updatedAt", docs: []bson.D{plain(1, named)}, wantNames: 1, wantDocs: 1, wantUnstamp: 1},
		{
			name: "null updatedAt", docs: []bson.D{plain(1, named, bson.E{Key: fieldUpdated, Value: nil})},
			wantNames: 1, wantDocs: 1, wantUnstamp: 1,
		},
		{
			name: "string updatedAt", docs: []bson.D{plain(1, named, bson.E{Key: fieldUpdated, Value: "x"})},
			wantNames: 1, wantDocs: 1, wantUnstamp: 1,
		},
		{
			name: "int updatedAt", docs: []bson.D{plain(1, named, bson.E{Key: fieldUpdated, Value: int64(5)})},
			wantNames: 1, wantDocs: 1, wantUnstamp: 1,
		},
		{
			name:      "two documents of one name",
			docs:      []bson.D{plain(1, named, date), plain(2, named, date)},
			wantNames: 1, wantDocs: 2, wantChanged: []any{int32(1), int32(2)},
		},
		{
			name:      "names that differ in case are two",
			docs:      []bson.D{plain(1, named, date), plain(2, bson.E{Key: fieldFlag, Value: "A"}, date)},
			wantNames: 2, wantDocs: 2, wantChanged: []any{int32(1), int32(2)},
		},
		{
			name: "a flag that is no string is no name: array, null, number, bool, missing",
			docs: []bson.D{
				plain(
					1,
					bson.E{Key: fieldFlag, Value: bson.A{"a"}},
					date,
				), plain(2, bson.E{Key: fieldFlag, Value: nil}, date),
				plain(3, bson.E{Key: fieldFlag, Value: 5}, date), plain(4, bson.E{Key: fieldFlag, Value: true}, date),
				plain(5, date), plain(6, named, date),
			},
			wantNames: 1, wantDocs: 1,
			wantChanged: []any{int32(1), int32(2), int32(3), int32(4), int32(5), int32(6)},
		},
		{
			name:         "only documents that are no flag",
			docs:         []bson.D{plain(1, bson.E{Key: fieldFlag, Value: bson.A{"a"}}, date)},
			wantNoCounts: true,
			wantChanged:  []any{int32(1)},
		},
	}
}

// assertShape checks the answer of the statement against the shape: the changed documents and the three counts.
func assertShape(t *testing.T, want *shape, got answer) {
	t.Helper()

	assert.Equal(t, want.wantChanged, got.Changed)

	if want.wantNoCounts {
		assert.Nil(t, got.Counts)

		return
	}

	require.NotNil(t, got.Counts)
	assert.Equal(t, want.wantNames, got.Counts.Names)
	assert.Equal(t, want.wantDocs, got.Counts.Docs)
	assert.Equal(t, want.wantUnstamp, got.Counts.Unstamped)
}

// TestServer_Pipeline runs the statement over the shapes.
func TestServer_Pipeline(t *testing.T) {
	t.Parallel()

	for _, tt := range shapes() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.SetClock(clockMs)
			srv.Set(database, collName, tt.docs...)

			coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

			got, err := aggregateOne(t, coll, statement(tt.since))
			require.NoError(t, err)

			assert.Equal(t, len(tt.wantChanged), srv.Reads(), "the changed documents are the reads")
			assertShape(t, &tt, got)

			if got.Counts != nil {
				assert.Equal(t, bson.DateTime(clockMs), got.Counts.Now)
			}
		})
	}
}

func TestServer_Hint(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)
	hinted := options.Aggregate().SetHint("semaphore_updated_at")

	_, err := coll.Aggregate(t.Context(), statement(0), hinted)

	var command mongo.CommandError

	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(2), command.Code, "a hint that names no index is refused with BadValue")

	_, err = coll.Indexes().CreateOne(t.Context(), mongo.IndexModel{
		Keys: bson.D{{Key: fieldUpdated, Value: 1}}, Options: options.Index().SetName("semaphore_updated_at"),
	})
	require.NoError(t, err)

	_, err = coll.Aggregate(t.Context(), statement(0), hinted)
	require.NoError(t, err)

	require.NoError(t, coll.Indexes().DropOne(t.Context(), "semaphore_updated_at"))
	require.Error(t, coll.Indexes().DropOne(t.Context(), "semaphore_updated_at"), "an index that is not there")

	_, err = coll.Aggregate(t.Context(), statement(0), hinted)
	require.Error(t, err)

	srv.AddIndex(database, collName, "semaphore_updated_at", bson.D{{Key: fieldUpdated, Value: 1}})
	srv.DropIndex(database, collName, "semaphore_updated_at")

	_, err = coll.Aggregate(t.Context(), statement(0), hinted)
	require.Error(t, err)
}

func TestServer_ReadConcern(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))

	snapshot := connect(t, srv.URI(), nil).Database(database).
		Collection(collName, options.Collection().SetReadConcern(readconcern.Snapshot()))

	_, err := snapshot.Aggregate(t.Context(), statement(0))

	var command mongo.CommandError

	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(123), command.Code, "a standalone server refuses snapshot")
	assert.Zero(t, srv.Snapshots())

	srv.AllowSnapshot(true)

	_, err = snapshot.Aggregate(t.Context(), statement(0))
	require.NoError(t, err)
	assert.Equal(t, 1, srv.Snapshots())
}

func TestServer_Pipeline_Clock(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)

	cursor, err := coll.Aggregate(t.Context(), mongo.Pipeline{
		{{Key: stageLimit, Value: 1}},
		{{Key: projectStage, Value: bson.D{{Key: fieldID, Value: 0}, {Key: nowField, Value: nowVariable}}}},
	})
	require.NoError(t, err)

	var out []struct {
		Now bson.DateTime `bson:"now"`
	}

	require.NoError(t, cursor.All(t.Context(), &out))
	require.Len(t, out, 1)
	assert.Positive(t, int64(out[0].Now), "the clock of the process when none is set")

	srv.SetClock(clockMs)

	cursor, err = coll.Aggregate(t.Context(), mongo.Pipeline{
		{{Key: stageLimit, Value: 1}},
		{{Key: projectStage, Value: bson.D{{Key: fieldID, Value: 0}, {Key: nowField, Value: nowVariable}}}},
	})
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

	_, err = coll.Aggregate(t.Context(), statement(0))

	var command mongo.CommandError

	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(10334), command.Code, "a document over the limit of a document")

	srv.SetMaxDocument(0)
	srv.SetGroupMemory(1)

	_, err = coll.Aggregate(t.Context(), statement(0))
	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(292), command.Code, "a group over its memory")

	srv.SetGroupMemoryCode(146)

	_, err = coll.Aggregate(t.Context(), statement(0))
	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(146), command.Code, "an accumulator over its memory")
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
		bson.D{{Key: fieldID, Value: 3}, {Key: fieldFlag, Value: "c"}, {Key: fieldUpdated, Value: fieldText}})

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

// run is the documents of a pipeline over the documents.
func run(t *testing.T, docs []bson.D, pipeline mongo.Pipeline) ([]bson.M, error) {
	t.Helper()

	srv := mongofake.New(t)
	srv.Set(database, collName, docs...)

	cursor, err := connect(t, srv.URI(), nil).Database(database).Collection(collName).Aggregate(t.Context(), pipeline)
	if err != nil {
		return nil, fmt.Errorf("aggregate: %w", err)
	}

	var out []bson.M

	require.NoError(t, cursor.All(t.Context(), &out))

	return out, nil
}

// TestServer_Pipeline_Stages: the stages and operators the fake answers beyond the statement of the flag source.
func TestServer_Pipeline_Stages(t *testing.T) {
	t.Parallel()

	docs := []bson.D{
		{{Key: fieldID, Value: 1}, {Key: fieldFlag, Value: "a"}, {Key: "n", Value: 1}},
		{{Key: fieldID, Value: 2}, {Key: fieldFlag, Value: bson.A{"b"}}, {Key: "n", Value: 1.0}},
		{{Key: fieldID, Value: 3}, {Key: "n", Value: "x"}},
	}

	tests := []struct {
		name     string
		docs     []bson.D
		pipeline mongo.Pipeline
		want     []bson.M
		wantErr  bool
	}{
		{
			name:     "count",
			docs:     docs,
			pipeline: mongo.Pipeline{{{Key: stageCount, Value: fieldTotal}}},
			want:     []bson.M{{fieldTotal: int32(3)}},
		},
		{name: "count of nothing is no document", pipeline: mongo.Pipeline{{{Key: stageCount, Value: fieldTotal}}}},
		{
			name:     "limit",
			docs:     docs,
			pipeline: mongo.Pipeline{{{Key: stageLimit, Value: 1}}, {{Key: stageCount, Value: fieldTotal}}},
			want:     []bson.M{{fieldTotal: int32(1)}},
		},
		{
			name:     "a stage the fake does not know",
			docs:     docs,
			pipeline: mongo.Pipeline{{{Key: "$bogus", Value: 1}}},
			wantErr:  true,
		},
		{
			name: "the operator type matches an array through its elements, and not with $not",
			docs: docs,
			pipeline: mongo.Pipeline{
				{
					{
						Key:   matchStage,
						Value: bson.D{{Key: fieldFlag, Value: bson.D{{Key: typeOperator, Value: typeString}}}},
					},
				},
				{{Key: stageCount, Value: fieldTotal}},
			},
			want: []bson.M{{fieldTotal: int32(2)}},
		},
		{
			name: "not",
			docs: docs,
			pipeline: mongo.Pipeline{
				{{Key: matchStage, Value: bson.D{{Key: fieldFlag, Value: bson.D{
					{Key: "$not", Value: bson.D{{Key: typeOperator, Value: typeString}}},
				}}}}},
				{{Key: stageCount, Value: fieldTotal}},
			},
			want: []bson.M{{fieldTotal: int32(1)}},
		},
		{
			name: "numbers compare by value",
			docs: docs[:2],
			pipeline: mongo.Pipeline{
				{{Key: stageLimit, Value: 2}},
				{{Key: projectStage, Value: bson.D{
					{Key: fieldID, Value: 0},
					{Key: fieldSame, Value: bson.D{{Key: opEq, Value: bson.A{"$n", 1}}}},
					{Key: fieldText, Value: bson.D{{Key: opEq, Value: bson.A{refFlag, "a"}}}},
				}}},
			},
			want: []bson.M{
				{fieldSame: true, fieldText: true},
				{fieldSame: true, fieldText: false},
			},
		},
		{
			name: "group sums and sets",
			docs: []bson.D{
				{{Key: fieldID, Value: 1}, {Key: fieldFlag, Value: "a"}},
				{{Key: fieldID, Value: 2}, {Key: fieldFlag, Value: "a"}},
			},
			pipeline: mongo.Pipeline{{{Key: groupStage, Value: bson.D{
				{Key: fieldID, Value: refFlag},
				{Key: "n", Value: bson.D{{Key: opSum, Value: 1}}},
				{Key: "set", Value: bson.D{{Key: "$addToSet", Value: refFlag}}},
			}}}},
			want: []bson.M{{"_id": "a", "n": int32(2), "set": bson.A{"a"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := run(t, tt.docs, tt.pipeline)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestServer_Pipeline_FaultBadValue(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))
	srv.InjectOn("aggregate", mongofake.FaultBadValue)

	coll := connect(t, srv.URI(), nil).Database(database).Collection(collName)
	_, err := coll.Aggregate(t.Context(), statement(0))

	var command mongo.CommandError

	require.ErrorAs(t, err, &command)
	assert.Equal(t, int32(2), command.Code)
	assert.NotContains(t, command.Message, "hint provided", "a refusal that is no missing index")
}

func TestServer_Pipeline_EmptyPipelineAndSecondary(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collName, stampedDoc(1, "a", 1))

	base := connect(t, srv.URI(), nil).Database(database)

	cursor, err := base.Collection(collName).Aggregate(t.Context(), mongo.Pipeline{})
	require.NoError(t, err)

	var out []bson.M

	require.NoError(t, cursor.All(t.Context(), &out))
	assert.Len(t, out, 1, "no stage: every document")

	srv.SetSecondary(true)

	var hello bson.M

	require.NoError(t, base.RunCommand(t.Context(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello))
	assert.Equal(t, false, hello["isWritablePrimary"])
}
