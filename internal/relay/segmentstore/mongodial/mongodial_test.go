package mongodial_test

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/mongodial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	database = "audiences"
	uriEnv   = "SEG_MONGO_URI"
	// versionsCollection holds the version documents of the tests: version.key is "versions/<segment>".
	versionsCollection = "versions"
)

// connection is the bootstrap connection of the tests, on the URI in the environment.
func connection(t *testing.T, extra string) (*bootstrap.Connection, bootstrap.LoadOptions) {
	t.Helper()

	return connectionIn(t, database, extra)
}

// connectionIn is the connection of the tests on another database.
func connectionIn(t *testing.T, db, extra string) (*bootstrap.Connection, bootstrap.LoadOptions) {
	t.Helper()

	doc := "version: 2\nconnections:\n  db:\n    type: mongodb\n    database: " + db + "\n" +
		"    uri: {fromEnv: " + uriEnv + "}\n" + extra
	opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) { return "", name == "" }}

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	conn := cfg.Connections["db"]

	return &conn, opts
}

// dialOn dials the connection of the tests on the URI.
func dialOn(t *testing.T, uri, extra string) (segmentstore.Handle, error) {
	t.Helper()

	return dialIn(t, uri, database, extra)
}

// dialIn dials the connection of the tests on a database of the server.
func dialIn(t *testing.T, uri, db, extra string) (segmentstore.Handle, error) {
	t.Helper()

	conn, opts := connectionIn(t, db, extra)
	opts.LookupEnv = func(name string) (string, bool) { return uri, name == uriEnv }

	plan := mongodial.New().Plan(conn, segmentstore.Env{Secrets: opts})
	require.NotNil(t, plan.Dial)

	handle, err := plan.Dial(t.Context())
	if err == nil {
		t.Cleanup(func() { _ = handle.Close() })
	}

	return handle, err
}

// bound binds the segments of the test, each on the collection of its name with the version document
// versions/<name>.
func bound(t *testing.T, handle segmentstore.Handle, names ...string) *segmentruntime.Binding {
	t.Helper()

	defs := make([]segmentruntime.BoundDefinition, 0, len(names))
	for _, name := range names {
		defs = append(defs, segmentruntime.BoundDefinition{Name: name, VersionKey: versionsCollection + "/" + name})
	}

	binding, err := handle.Bind("", defs)
	require.NoError(t, err)

	return binding
}

// idDoc is a member: a document whose _id is the member.
func idDoc(id any) bson.D { return bson.D{{Key: "_id", Value: id}} }

// store is a fake server with the writer of the segments: the members of a segment are the documents of its collection,
// and its version is the document of the same name in the collection of the versions.
type store struct {
	srv      *mongofake.Server
	versions map[string]int
	mu       sync.Mutex
}

func newStore(t *testing.T) *store {
	t.Helper()

	return &store{srv: mongofake.New(t), versions: map[string]int{}}
}

// seed writes the members of a segment (no member is an empty collection) and moves its version.
func (s *store) seed(name string, ids []string) error {
	docs := make([]bson.D, 0, len(ids))
	for _, id := range ids {
		docs = append(docs, idDoc(id))
	}

	s.srv.Set(database, name, docs...)
	s.bump(name)

	return nil
}

// remove drops the collection of a segment and moves its version.
func (s *store) remove(name string) error {
	s.srv.Drop(database, name)
	s.bump(name)

	return nil
}

func (s *store) bump(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.versions[name]++

	docs := make([]bson.D, 0, len(s.versions))
	for segName, counter := range s.versions {
		docs = append(docs, bson.D{{Key: "_id", Value: segName}, {Key: "version", Value: strconv.Itoa(counter)}})
	}

	s.srv.Set(database, versionsCollection, docs...)
}

// source is the source of the segments of the suites, on a fresh store.
func (s *store) source(t *testing.T) *segmentruntime.Binding {
	t.Helper()

	handle, err := dialOn(t, s.srv.URI(), "")
	require.NoError(t, err)

	return bound(t, handle, segmenttest.SnapshotSegments()...)
}

// The shared conformance suites of the snapshot mode and of the versions. A collection that is dropped is a failure that
// keeps what was loaded (KeepsGone): the owner's rule of the stores whose database answers the same for a dropped and an
// empty collection.
func TestSource_Conformance(t *testing.T) {
	t.Parallel()

	t.Run("snapshot", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
			st := newStore(t)
			binding := st.source(t)

			return segmenttest.SnapshotFixture{
				Source: binding.Source, Seed: st.seed, Remove: st.remove, KeepsGone: true,
			}, nil
		})
	})

	t.Run("versioner", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
			st := newStore(t)
			binding := st.source(t)

			return segmenttest.VersionerFixture{Versioner: binding.Versioner, Seed: st.seed}, nil
		})
	})
}

func TestKind(t *testing.T) {
	t.Parallel()

	kind := mongodial.New()
	caps := kind.Capabilities()

	assert.Equal(t, "mongodb", kind.Type())
	assert.True(t, caps.Serves())
	assert.True(t, segment.SupportsMode(caps, segment.ModeSnapshot))
	assert.False(t, segment.SupportsMode(caps, segment.ModeLookup), "the lookup mode is not served")
	assert.True(t, caps.Versioner != nil, "a segment with a version key needs a versioner")
}

func TestKind_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		extra       string
		wantBound   time.Duration
		wantNoPlan  bool
		notMongo    bool
		wantDialled bool
	}{
		{name: "the default request timeout", wantBound: 30 * time.Second},
		{name: "a request timeout", extra: "    timeouts: {request: 7s}\n", wantBound: 7 * time.Second},
		{name: "a connection that is not mongodb", notMongo: true, wantNoPlan: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn, opts := connection(t, tt.extra)
			if tt.notMongo {
				conn = &bootstrap.Connection{}
			}

			plan := mongodial.New().Plan(conn, segmentstore.Env{Secrets: opts})

			if tt.wantNoPlan {
				assert.Nil(t, plan.Dial)

				return
			}

			assert.NotNil(t, plan.Dial)
			assert.Equal(t, tt.wantBound, plan.DialBound)
		})
	}
}

func TestSource_Members(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange     func(*mongofake.Server)
		wantErr     error
		name        string
		wantMembers []string
		wantLog     bool
	}{
		{
			name: "the _id of every document, in order",
			arrange: func(srv *mongofake.Server) {
				srv.Set(database, "beta", idDoc("carol"), idDoc("alice"), idDoc("bob"))
			},
			wantMembers: []string{"alice", "bob", "carol"},
		},
		{
			name:        "an empty collection is an empty segment",
			arrange:     func(srv *mongofake.Server) { srv.Set(database, "beta") },
			wantMembers: nil,
		},
		{
			name:    "a collection that is not there is a failure",
			arrange: func(*mongofake.Server) {},
			wantErr: mongodial.ErrCollectionMissing,
		},
		{
			name: "a document whose _id is no string is left out",
			arrange: func(srv *mongofake.Server) {
				srv.Set(database, "beta", idDoc("alice"), idDoc(7), idDoc("bob"))
			},
			wantMembers: []string{"bob", "alice"}, wantLog: true,
		},
		{
			name:    "the server fails",
			arrange: func(srv *mongofake.Server) { srv.Inject(mongofake.FaultError) },
			wantErr: mongodial.ErrUnavailable,
		},
		{
			name:    "the user cannot read",
			arrange: func(srv *mongofake.Server) { srv.Inject(mongofake.FaultUnauthorized) },
			wantErr: mongodial.ErrRefused,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			st := newStore(t)
			tt.arrange(st.srv)

			handle, err := dialOn(t, st.srv.URI(), "")
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := logctx.With(t.Context(), logger)

			var got []string

			var gotErr error

			for id, memberErr := range bound(t, handle, "beta").Source.Members(ctx, "beta") {
				if memberErr != nil {
					gotErr = memberErr

					break
				}

				got = append(got, id)
			}

			if tt.wantErr != nil {
				require.ErrorIs(t, gotErr, tt.wantErr)
				assert.NotErrorIs(t, gotErr, segment.ErrSegmentMissing)

				return
			}

			require.NoError(t, gotErr)
			assert.ElementsMatch(t, tt.wantMembers, got)
			assert.Equal(t, tt.wantLog, len(logs.All()) > 0)
		})
	}
}

func TestSource_Version(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange     func(*mongofake.Server)
		wantErr     error
		name        string
		segment     string
		wantVersion string
	}{
		{
			name:    "the version document",
			arrange: func(srv *mongofake.Server) { srv.Set(database, versionsCollection, versionDoc("beta", "1")) },
			segment: "beta",
		},
		{
			name:        "a version document that is not there",
			arrange:     func(srv *mongofake.Server) { srv.Set(database, versionsCollection, versionDoc("other", "1")) },
			segment:     "beta",
			wantVersion: segment.AbsentVersion,
		},
		{
			name: "a collection of versions that is not there", arrange: func(*mongofake.Server) {},
			segment: "beta", wantVersion: segment.AbsentVersion,
		},
		{name: "a segment that is not configured", arrange: func(*mongofake.Server) {}, segment: "ghost",
			wantErr: segment.ErrSegmentMissing},
		{
			name:    "the server fails",
			arrange: func(srv *mongofake.Server) { srv.Inject(mongofake.FaultError) },
			segment: "beta", wantErr: mongodial.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			st := newStore(t)
			tt.arrange(st.srv)

			handle, err := dialOn(t, st.srv.URI(), "")
			require.NoError(t, err)

			got, err := bound(t, handle, "beta").Versioner.Version(t.Context(), tt.segment)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			if tt.wantVersion != "" {
				assert.Equal(t, tt.wantVersion, got)

				return
			}

			assert.Contains(t, got, "v:")

			// the same document is the same version, another value is another one
			again, err := bound(t, handle, "beta").Versioner.Version(t.Context(), tt.segment)
			require.NoError(t, err)
			assert.Equal(t, got, again)

			st.srv.Set(database, versionsCollection, versionDoc("beta", "2"))

			next, err := bound(t, handle, "beta").Versioner.Version(t.Context(), tt.segment)
			require.NoError(t, err)
			assert.NotEqual(t, got, next)
		})
	}
}

func versionDoc(name, version string) bson.D {
	return bson.D{{Key: "_id", Value: name}, {Key: "version", Value: version}}
}

// A segment without a version key has no version: the holder pulls it at every poll.
func TestSource_Version_NoKey(t *testing.T) {
	t.Parallel()

	handle, err := dialOn(t, newStore(t).srv.URI(), "")
	require.NoError(t, err)

	binding, err := handle.Bind("", []segmentruntime.BoundDefinition{{Name: "beta"}})
	require.NoError(t, err)

	_, err = binding.Versioner.Version(t.Context(), "beta")
	require.ErrorIs(t, err, segment.ErrNoVersion)
}

func TestHandle_Bind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		def     segmentruntime.BoundDefinition
		wantErr error
	}{
		{name: "the key is the collection", def: segmentruntime.BoundDefinition{Name: "beta", Key: "members"}},
		{
			name:    "a key that is no collection",
			def:     segmentruntime.BoundDefinition{Name: "beta", Key: "system.users"},
			wantErr: mongodial.ErrCollection,
		},
		{
			name:    "a version key without an id",
			def:     segmentruntime.BoundDefinition{Name: "beta", VersionKey: "versions"},
			wantErr: mongodial.ErrVersionKey,
		},
		{
			name:    "a version key of a bad collection",
			def:     segmentruntime.BoundDefinition{Name: "beta", VersionKey: "$x/beta"},
			wantErr: mongodial.ErrVersionKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handle, err := dialOn(t, newStore(t).srv.URI(), "")
			require.NoError(t, err)

			binding, err := handle.Bind("", []segmentruntime.BoundDefinition{tt.def})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, binding.Source)
		})
	}
}

func TestDial_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		uri   string
		extra string
	}{
		{name: "a URI that is no MongoDB URI", uri: "http://host"},
		{name: "a CA bundle that cannot be read", uri: "mongodb://127.0.0.1:1",
			extra: "    tls: {caBundleFile: /does/not/exist.pem}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := dialOn(t, tt.uri, tt.extra)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "127.0.0.1", "no address in the error")
		})
	}
}

func TestDial_EndedContext(t *testing.T) {
	t.Parallel()

	st := newStore(t)
	conn, opts := connection(t, "")
	opts.LookupEnv = func(name string) (string, bool) { return st.srv.URI(), name == uriEnv }

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := mongodial.New().Plan(conn, segmentstore.Env{Secrets: opts}).Dial(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestHandle_Close(t *testing.T) {
	t.Parallel()

	handle, err := dialOn(t, newStore(t).srv.URI(), "")
	require.NoError(t, err)
	require.NoError(t, handle.Close())
}
