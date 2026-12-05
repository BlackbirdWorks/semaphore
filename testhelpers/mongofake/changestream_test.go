package mongofake_test

import (
	"errors"
	"testing"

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
		{name: "an invalidation ends the stream", emit: func(s *mongofake.Server) { s.Emit(database, "", opInvalid) },
			wantOp: opInvalid, wantAfter: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.EnableChangeStreams()

			client := connect(t, srv.URI(), nil)

			stream, err := client.Database(database).Watch(t.Context(), mongo.Pipeline{})
			require.NoError(t, err)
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
