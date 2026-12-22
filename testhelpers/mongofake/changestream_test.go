package mongofake_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	collection  = "c"
	opInsert    = "insert"
	opInvalid   = "invalidate"
	opIn        = "$in"
	codeHistory = 286
	codeNoSet   = 40573
)

// operation is the operationType of the event that the stream has now.
func operation(t *testing.T, stream *mongo.ChangeStream) string {
	t.Helper()

	op, ok := stream.Current.Lookup("operationType").StringValueOK()
	require.True(t, ok)

	return op
}

func TestMongoFakeServer_ChangeStream_Standalone(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	client := connect(t, srv.URI(), nil)

	_, err := client.Database(database).Watch(t.Context(), mongo.Pipeline{})

	command, isCommand := errorAs(err)
	require.True(t, isCommand)
	assert.EqualValues(t, codeNoSet, command.Code)
	assert.Zero(t, srv.OpenStreams())
}

func TestMongoFakeServer_ChangeStream_Events(t *testing.T) {
	t.Parallel()

	tests := []struct {
		emit      func(*mongofake.Server)
		name      string
		wantOp    string
		wantAfter bool
	}{
		{
			name:   "a set is an update",
			emit:   func(s *mongofake.Server) { s.Set(database, collection, bson.D{{Key: fieldID, Value: 1}}) },
			wantOp: "update",
		},
		{name: "a drop", emit: func(s *mongofake.Server) { s.Drop(database, collection) }, wantOp: "drop"},
		{
			name:   "an emitted event",
			emit:   func(s *mongofake.Server) { s.Emit(database, collection, opInsert) },
			wantOp: opInsert,
		},
		{
			name:      "an invalidation ends the stream",
			emit:      func(s *mongofake.Server) { s.Emit(database, "", opInvalid) },
			wantOp:    opInvalid,
			wantAfter: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.EnableChangeStreams()

			client := connect(t, srv.URI(), nil)

			stream, err := client.Database(database).Watch(t.Context(), mongo.Pipeline{})
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = stream.Close(t.Context()) })

			<-srv.StreamOpened()
			assert.Equal(t, 1, srv.OpenStreams())

			tt.emit(srv)

			require.True(t, stream.Next(t.Context()))
			assert.Equal(t, tt.wantOp, operation(t, stream))

			if tt.wantAfter {
				assert.False(t, stream.Next(t.Context()), "the stream ended")
				assert.NoError(t, stream.Err())
			}
		})
	}
}

func TestMongoFakeServer_ChangeStream_Resume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange  func(*mongofake.Server)
		name     string
		wantCode int32
	}{
		{name: "a killed stream resumes at its token", arrange: (*mongofake.Server).KillStreams},
		{
			name: "a forgotten history is refused", wantCode: codeHistory,
			arrange: func(s *mongofake.Server) {
				s.ForgetEvents()
				s.KillStreams()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.EnableChangeStreams()

			client := connect(t, srv.URI(), nil)

			stream, err := client.Database(database).Watch(t.Context(), mongo.Pipeline{})
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = stream.Close(t.Context()) })

			srv.Emit(database, collection, opInsert)
			require.True(t, stream.Next(t.Context()))

			tt.arrange(srv)

			if tt.wantCode != 0 {
				assert.False(t, stream.Next(t.Context()))

				command, isCommand := errorAs(stream.Err())
				require.True(t, isCommand)
				assert.Equal(t, tt.wantCode, command.Code)

				return
			}

			srv.Emit(database, collection, opInsert)
			require.True(t, stream.Next(t.Context()), "the driver opened the stream again")
			assert.Equal(t, 2, srv.StreamsOpened())
		})
	}
}

func TestMongoFakeServer_Find_Filter(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collection, bson.D{{Key: fieldID, Value: "a"}, {Key: "v", Value: 1}},
		bson.D{{Key: fieldID, Value: "b"}, {Key: "v", Value: 2}})

	client := connect(t, srv.URI(), func(o *options.ClientOptions) { o.SetRetryReads(false) })
	raw, err := client.Database(database).Collection(collection).FindOne(t.Context(),
		bson.D{{Key: fieldID, Value: "b"}}).Raw()
	require.NoError(t, err)
	assert.EqualValues(t, 2, raw.Lookup("v").AsInt64())

	_, err = client.Database(database).Collection(collection).FindOne(t.Context(),
		bson.D{{Key: fieldID, Value: "zz"}}).Raw()
	require.ErrorIs(t, err, mongo.ErrNoDocuments)
}

func TestMongoFakeServer_FaultError(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, collection)
	srv.Inject(mongofake.FaultError)

	client := connect(t, srv.URI(), nil)
	err := client.Database(database).Collection(collection).FindOne(t.Context(), bson.D{}).Err()

	command, isCommand := errorAs(err)
	require.True(t, isCommand)
	assert.EqualValues(t, 1, command.Code)
}

func errorAs(err error) (mongo.CommandError, bool) {
	command, isCommand := errors.AsType[mongo.CommandError](err)

	return command, isCommand
}

// pipelineOf is the pipeline of the flag source: the events of the collections it reads, and those that end a stream.
func pipelineOf(names ...string) mongo.Pipeline {
	list := make(bson.A, 0, len(names))
	for _, name := range names {
		list = append(list, name)
	}

	return mongo.Pipeline{{{Key: matchStage, Value: bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "ns.coll", Value: bson.D{{Key: opIn, Value: list}}}},
		bson.D{{Key: "to.coll", Value: bson.D{{Key: opIn, Value: list}}}},
		bson.D{{Key: "operationType", Value: bson.D{{Key: opIn, Value: bson.A{opInvalid, "dropDatabase"}}}}},
	}}}}}}
}

func TestMongoFakeServer_ChangeStream_Pipeline(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.EnableChangeStreams()

	client := connect(t, srv.URI(), nil)

	stream, err := client.Database(database).Watch(t.Context(), pipelineOf(collection),
		options.ChangeStream().SetMaxAwaitTime(time.Second))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = stream.Close(t.Context()) })

	for range 5 {
		srv.Emit(database, "other", opInsert)
	}

	srv.Set(database, "staged", bson.D{{Key: fieldID, Value: 1}})
	srv.Rename(database, "staged", collection)

	require.True(t, stream.Next(t.Context()))
	assert.Equal(t, "rename", operation(t, stream))

	target, _ := stream.Current.Lookup("to", "coll").StringValueOK()
	assert.Equal(t, collection, target)
	assert.Equal(t, 1, srv.EventsDelivered(), "the events of the other collections stay on the server")

	srv.Emit(database, collection, opInsert)
	require.True(t, stream.Next(t.Context()))
	assert.Equal(t, opInsert, operation(t, stream))
	assert.Equal(t, 2, srv.EventsDelivered())
}

func TestMongoFakeServer_ChangeStream_Ends(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		endAtOnce bool
	}{
		{name: "the streams are ended"},
		{name: "a stream ends at its first read", endAtOnce: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.EnableChangeStreams()
			srv.EndStreamsAtOnce(tt.endAtOnce)

			client := connect(t, srv.URI(), nil)

			stream, err := client.Database(database).Watch(t.Context(), mongo.Pipeline{},
				options.ChangeStream().SetMaxAwaitTime(time.Second))
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = stream.Close(t.Context()) })

			// the first read answers with the batch that the stream was opened with
			require.False(t, stream.TryNext(t.Context()))

			if !tt.endAtOnce {
				srv.EndStreams()
			}

			require.False(t, stream.TryNext(t.Context()))
			assert.Zero(t, stream.ID(), "the cursor is closed")
			assert.NoError(t, stream.Err())
		})
	}
}

// A read that waits its time and finds no event answers with an empty batch.
func TestMongoFakeServer_ChangeStream_Timeout(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.EnableChangeStreams()

	client := connect(t, srv.URI(), nil)

	stream, err := client.Database(database).Watch(t.Context(), mongo.Pipeline{},
		options.ChangeStream().SetMaxAwaitTime(10*time.Millisecond))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = stream.Close(t.Context()) })

	require.False(t, stream.TryNext(t.Context()))
	require.False(t, stream.TryNext(t.Context()))
	require.NoError(t, stream.Err())
	assert.NotZero(t, stream.ID(), "the stream is open")
}
