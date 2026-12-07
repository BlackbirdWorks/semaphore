//go:build docker

package mongofake_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/testhelpers/mongoreal"
)

// TestServer_Pipeline_RealServer runs the shape table of the fake on a real server: the same statement gives the same
// changed documents and the same three counts (the fidelity of the fake).
func TestServer_Pipeline_RealServer(t *testing.T) {
	t.Parallel()

	server := mongoreal.Start(t, "fake-fidelity", false)
	client := connect(t, server.URI, nil)

	for _, tt := range shapes() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			coll := client.Database(database).Collection("shape_" + safe(tt.name))

			if len(tt.docs) > 0 {
				docs := make([]any, len(tt.docs))
				for i, doc := range tt.docs {
					docs[i] = doc
				}

				_, err := coll.InsertMany(t.Context(), docs)
				require.NoError(t, err)
			}

			got, err := aggregateOne(t, coll, statementOn(coll.Name(), tt.since))
			require.NoError(t, err)

			assertShape(t, &tt, got)

			if got.Counts != nil {
				assert.NotZero(t, got.Counts.Now, "the clock of the real server")
			}
		})
	}
}

// safe is the name of a collection made of the name of a shape.
func safe(name string) string {
	out := []byte(name)
	for i, c := range out {
		if c < 'a' || c > 'z' {
			out[i] = '_'
		}
	}

	return string(out)
}

// docsExamined adds up every totalDocsExamined of an explain output (the union has a stage tree of its own).
func docsExamined(value any) int64 { return examinedSum(value, "totalDocsExamined") }

// examinedSum adds up every field of the name in an explain output.
func examinedSum(value any, field string) int64 {
	var total int64

	switch typed := value.(type) {
	case bson.M:
		for key, inner := range typed {
			total += examinedOf(key, inner, field)
		}
	case bson.D:
		for _, element := range typed {
			total += examinedOf(element.Key, element.Value, field)
		}
	case bson.A:
		for _, inner := range typed {
			total += examinedSum(inner, field)
		}
	}

	return total
}

// examinedOf is the count of one field of the explain output, or what its children hold.
func examinedOf(key string, value any, field string) int64 {
	if key != field {
		return examinedSum(value, field)
	}

	switch count := value.(type) {
	case int32:
		return int64(count)
	case int64:
		return count
	}

	return 0
}

// TestServer_Pipeline_RealServer_Examined measures what the statement makes the server read: the documents changed and,
// with an index on updatedAt and flag, nothing more: the counts are answered from the keys of the index.
func TestServer_Pipeline_RealServer_Examined(t *testing.T) {
	t.Parallel()

	const (
		total   = 5000
		changed = 10
	)

	server := mongoreal.Start(t, "fake-examined", false)
	flags := connect(t, server.URI, nil).Database(database)

	tests := []struct {
		name string
		keys bson.D
		more bool // the counts read documents
	}{
		{name: "an index on updatedAt alone", keys: bson.D{{Key: fieldUpdated, Value: 1}}, more: true},
		{
			name: "an index on updatedAt and flag",
			keys: bson.D{{Key: fieldUpdated, Value: 1}, {Key: fieldFlag, Value: 1}},
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			coll := flags.Collection("examined_" + string(rune('a'+i)))

			docs := make([]any, total)
			for n := range docs {
				docs[n] = stampedDoc(n, "flag-"+strconv.Itoa(n), int64(1000+n))
			}

			_, err := coll.InsertMany(t.Context(), docs)
			require.NoError(t, err)

			_, err = coll.Indexes().CreateOne(t.Context(), mongo.IndexModel{
				Keys: tt.keys, Options: options.Index().SetName("semaphore_updated_at"),
			})
			require.NoError(t, err)

			var out bson.M

			require.NoError(t, flags.RunCommand(t.Context(), bson.D{
				{Key: "explain", Value: bson.D{
					{Key: "aggregate", Value: coll.Name()},
					{Key: keyPipeline, Value: statementOn(coll.Name(), int64(1000+total-changed))},
					{Key: "hint", Value: "semaphore_updated_at"},
					{Key: "cursor", Value: bson.D{}},
				}},
				{Key: "verbosity", Value: "executionStats"},
			}).Decode(&out))

			examined := docsExamined(out)
			keys := examinedSum(out, "totalKeysExamined")
			t.Logf("with %s: keys examined %d, documents examined %d, of %d documents", tt.name, keys, examined, total)

			if tt.more {
				assert.GreaterOrEqual(t, examined, int64(total))

				return
			}

			assert.Equal(t, int64(changed), examined, "only the changed documents are read")
			assert.GreaterOrEqual(t, keys, int64(total), "the counts read the keys of the index")
		})
	}
}
