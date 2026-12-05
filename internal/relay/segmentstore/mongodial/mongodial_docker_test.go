//go:build docker

package mongodial_test

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/testhelpers/mongoreal"
)

// realStore writes the segments of one case in a database of its own on a real server.
type realStore struct {
	srv      *mongoreal.Server
	database string
	counter  atomic.Int64
}

func (r *realStore) seed(name string, ids []string) error {
	ctx := context.Background()
	segments := r.srv.Admin.Database(r.database)

	err := segments.Collection(name).Drop(ctx)
	if err != nil {
		return fmt.Errorf("drop %s: %w", name, err)
	}

	if len(ids) == 0 {
		err = segments.CreateCollection(ctx, name)
	} else {
		docs := make([]any, 0, len(ids))
		for _, id := range ids {
			docs = append(docs, idDoc(id))
		}

		_, err = segments.Collection(name).InsertMany(ctx, docs)
	}

	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}

	return r.bump(name)
}

func (r *realStore) remove(name string) error {
	err := r.srv.Admin.Database(r.database).Collection(name).Drop(context.Background())
	if err != nil {
		return fmt.Errorf("drop %s: %w", name, err)
	}

	return r.bump(name)
}

func (r *realStore) bump(name string) error {
	_, err := r.srv.Admin.Database(r.database).Collection(versionsCollection).ReplaceOne(
		context.Background(), bson.D{{Key: fieldID, Value: name}},
		bson.D{{Key: fieldID, Value: name}, {Key: fieldVersion, Value: strconv.FormatInt(r.counter.Add(1), 10)}},
		options.Replace().SetUpsert(true))
	if err != nil {
		return fmt.Errorf("bump %s: %w", name, err)
	}

	return nil
}

// The shared conformance suites of the snapshot mode and of the versions, against a real server. Every case works in a
// database of its own.
func TestSource_RealServer_Conformance(t *testing.T) {
	t.Parallel()

	srv := mongoreal.Start(t, "remd-mongo-seg", false)
	t.Logf("server %s", srv.Version(t))

	var cases atomic.Int64

	newStore := func(t *testing.T) (*realStore, *segmentruntime.Binding) {
		t.Helper()

		store := &realStore{srv: srv, database: "seg" + strconv.FormatInt(cases.Add(1), 10)}

		handle, err := dialIn(t, srv.URI, store.database, "")
		require.NoError(t, err)

		return store, bound(t, handle, segmenttest.SnapshotSegments()...)
	}

	t.Run("snapshot", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
			store, binding := newStore(t)

			return segmenttest.SnapshotFixture{
				Source: binding.Source, Seed: store.seed, Remove: store.remove, KeepsGone: true,
			}, nil
		})
	})

	t.Run("versioner", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
			store, binding := newStore(t)

			return segmenttest.VersionerFixture{Versioner: binding.Versioner, Seed: store.seed}, nil
		})
	})
}
