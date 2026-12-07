package mongofake_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	fieldSize   = "size"
	fieldPick   = "pick"
	opCond      = "$cond"
	opUnknown   = "$unknown"
	keyPipeline = "pipeline"
)

// TestServer_Pipeline_Operators: the expression operators and the match forms the fake answers, and what it does with
// a malformed one.
func TestServer_Pipeline_Operators(t *testing.T) {
	t.Parallel()

	docs := []bson.D{
		{
			{Key: fieldID, Value: 1}, {Key: fieldFlag, Value: "a"}, {Key: "list", Value: bson.A{1, 2, 3}},
			{Key: "n", Value: 5},
		},
		{{Key: fieldID, Value: 2}, {Key: fieldFlag, Value: "b"}, {Key: "n", Value: 7}},
	}

	project := func(spec bson.D) mongo.Pipeline {
		return mongo.Pipeline{{{Key: projectStage, Value: spec}}}
	}

	tests := []struct {
		name     string
		pipeline mongo.Pipeline
		want     []bson.M
	}{
		{
			name: "the size of an array and of a missing field",
			pipeline: project(bson.D{
				{Key: fieldID, Value: 0},
				{Key: fieldFlag, Value: 1},
				{Key: fieldSize, Value: bson.D{{Key: "$size", Value: "$list"}}},
			}),
			want: []bson.M{{fieldFlag: "a", fieldSize: int32(3)}, {fieldFlag: "b", fieldSize: int32(0)}},
		},
		{
			name: "cond picks a branch",
			pipeline: project(bson.D{
				{Key: fieldID, Value: 0},
				{Key: fieldPick, Value: bson.D{{Key: opCond, Value: bson.A{
					bson.D{{Key: opEq, Value: bson.A{"$n", 5}}}, "five", "other",
				}}}},
			}),
			want: []bson.M{{fieldPick: "five"}, {fieldPick: "other"}},
		},
		{
			name: "cond with another number of arguments gives no value: the project keeps no document",
			pipeline: project(bson.D{
				{Key: fieldID, Value: 0},
				{Key: fieldPick, Value: bson.D{{Key: opCond, Value: bson.A{true, 1}}}},
			}),
		},
		{
			name: "eq with another number of arguments is false",
			pipeline: project(bson.D{
				{Key: fieldID, Value: 0},
				{Key: fieldSame, Value: bson.D{{Key: opEq, Value: bson.A{"$n"}}}},
			}),
			want: []bson.M{{fieldSame: false}, {fieldSame: false}},
		},
		{
			name: "an operator the fake does not know stays as it is",
			pipeline: project(bson.D{
				{Key: fieldID, Value: 0},
				{Key: "x", Value: bson.D{{Key: opUnknown, Value: bson.A{1}}}},
			}),
			want: []bson.M{
				{"x": bson.D{{Key: opUnknown, Value: bson.A{int32(1)}}}},
				{"x": bson.D{{Key: opUnknown, Value: bson.A{int32(1)}}}},
			},
		},
		{
			name: "expr in a match",
			pipeline: mongo.Pipeline{
				{{Key: matchStage, Value: bson.D{{Key: "$expr", Value: bson.D{{Key: opEq, Value: bson.A{"$n", 7}}}}}}},
				{{Key: projectStage, Value: bson.D{{Key: fieldID, Value: 1}}}},
			},
			want: []bson.M{{fieldID: int32(2)}},
		},
		{
			name: "gte on a value that is no date matches nothing",
			pipeline: mongo.Pipeline{
				{{Key: matchStage, Value: bson.D{{Key: "n", Value: bson.D{{Key: "$gte", Value: bson.DateTime(1)}}}}}},
			},
		},
		{
			name: "a project of excluded fields only keeps the id",
			pipeline: project(bson.D{
				{Key: "list", Value: 0},
			}),
			want: []bson.M{{fieldID: int32(1)}, {fieldID: int32(2)}},
		},
		{
			name: "unionWith of the same collection with a stage list",
			pipeline: mongo.Pipeline{
				{{Key: "$unionWith", Value: bson.D{
					{Key: "coll", Value: collName},
					{Key: keyPipeline, Value: mongo.Pipeline{{{Key: stageCount, Value: fieldTotal}}}},
				}}},
				{{Key: stageCount, Value: fieldTotal}},
			},
			want: []bson.M{{fieldTotal: int32(3)}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := run(t, docs, tt.pipeline)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
