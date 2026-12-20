package mongoexporter_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/exporter"
)

// The order of the fields of the _id is part of the key: MongoDB compares embedded documents field by field, in
// order, and a changed key would split the counts of a live store. The field names, their order, the value types
// and the exact text are pinned through what the exporter writes.
func TestExporter_Export_KeyDocuments(t *testing.T) {
	t.Parallel()

	// Hour 7 of the epoch: the hourly bucket starts at 3600 * 7 seconds.
	const hour = 7 * 3600

	used := time.Unix(hour+90, 0).UTC()

	tests := []struct {
		name       string
		collection string
		wantText   string
		keep       func(id bson.D) bool
		wantID     bson.D
	}{
		{
			name: "an hourly bucket", collection: collBucket,
			wantID: bson.D{
				{Key: "s", Value: "s"}, {Key: "r", Value: "h"}, {Key: "b", Value: int64(hour)}, {Key: "f", Value: "f"},
			},
			wantText: `{"s":"s","r":"h","b":25200,"f":"f"}`,
			keep:     func(id bson.D) bool { return id[1].Value == "h" },
		},
		{
			name: "a daily bucket", collection: collBucket,
			wantID: bson.D{
				{Key: "s", Value: "s"}, {Key: "r", Value: "d"}, {Key: "b", Value: int64(0)}, {Key: "f", Value: "f"},
			},
			wantText: `{"s":"s","r":"d","b":0,"f":"f"}`,
			keep:     func(id bson.D) bool { return id[1].Value == "d" },
		},
		{
			name: "a last use", collection: collLast,
			wantID:   bson.D{{Key: "s", Value: "s"}, {Key: "f", Value: "f"}},
			wantText: `{"s":"s","f":"f"}`,
			keep:     func(bson.D) bool { return true },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var dials atomic.Int32

			conn := &stub{}
			exp := newExporter(conn, &dials, newClock(used))

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("s", "f", 1, used)}))

			var ids []bson.D

			for _, c := range conn.seen(kindBulk) {
				if c.collection != tt.collection {
					continue
				}

				for _, model := range c.writes {
					upd, ok := model.(*mongo.UpdateOneModel)
					require.True(t, ok)

					filter, ok := upd.Filter.(bson.D)
					require.True(t, ok)
					require.Len(t, filter, 1)
					assert.Equal(t, "_id", filter[0].Key)

					id, ok := filter[0].Value.(bson.D)
					require.True(t, ok, "the _id is an ordered document")

					if tt.keep(id) {
						ids = append(ids, id)
					}
				}
			}

			require.Len(t, ids, 1)
			assert.Equal(t, tt.wantID, ids[0])
			assert.JSONEq(t, tt.wantText, ext(ids[0]))
			assert.Equal(t, tt.wantText, ext(ids[0]))
		})
	}
}
