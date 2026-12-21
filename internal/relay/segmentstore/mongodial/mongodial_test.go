package mongodial_test

import (
	"context"
	"fmt"
	"io"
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
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	memberAlice = "alice"
	memberBob   = "bob"
	database    = "audiences"
	uriEnv      = "SEG_MONGO_URI"
	// segBeta is the segment of most tests; fieldID and fieldVersion are the fields of the documents.
	segBeta      = "beta"
	fieldID      = "_id"
	fieldVersion = "version"
	// versionsCollection holds the version documents of the tests: version.key is "versions/<segment>".
	versionsCollection = "versions"
)

// dialed is the handle of a dialed connection; the struct keeps the tests off the interface of the port.
type dialed struct{ segmentstore.Handle }

// store is a fake server with the writer of the segments: the members of a segment are the documents of its collection,
// and its version is the document of the same name in the collection of the versions.
type store struct {
	srv      *mongofake.Server
	versions map[string]int
	mu       sync.Mutex
}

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
	opts := bootstrap.LoadOptions{
		LookupEnv:          func(name string) (string, bool) { return "", name == "" },
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	conn := cfg.Connections["db"]

	return &conn, opts
}

// dialOn dials the connection of the tests on the URI.
func dialOn(t *testing.T, uri, extra string) (*dialed, error) {
	t.Helper()

	return dialIn(t, uri, database, extra)
}

// dialIn dials the connection of the tests on a database of the server.
func dialIn(t *testing.T, uri, db, extra string) (*dialed, error) {
	t.Helper()

	conn, opts := connectionIn(t, db, extra)
	opts.LookupEnv = func(name string) (string, bool) { return uri, name == uriEnv }

	plan := mongodial.New().Plan(conn, &segmentstore.Env{Secrets: opts})
	require.NotNil(t, plan.Dial)

	handle, err := plan.Dial(t.Context())
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	t.Cleanup(func() { testhelpers.LogError(t, handle.Close()) })

	return &dialed{Handle: handle}, nil
}

// bound binds the segments of the test, each on the collection of its name with the version document
// versions/<name>.
func bound(t *testing.T, handle *dialed, names ...string) *segmentruntime.Binding {
	t.Helper()

	defs := make([]segmentruntime.BoundDefinition, 0, len(names))
	for _, name := range names {
		defs = append(defs, segmentruntime.BoundDefinition{Name: name, VersionKey: versionsCollection + "/" + name})
	}

	binding, err := handle.Bind(defs)
	require.NoError(t, err)

	return binding
}

// idDoc is a member: a document whose _id is the member.
func idDoc(id any) bson.D { return bson.D{{Key: fieldID, Value: id}} }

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
		docs = append(docs, bson.D{{Key: fieldID, Value: segName}, {Key: fieldVersion, Value: strconv.Itoa(counter)}})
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

// The shared conformance suites of the snapshot mode and of the versions. A collection that is dropped is a failure
// that keeps what was loaded (KeepsGone): the database answers the same for a dropped and an empty collection, so it
// is no proof that the members were removed.
func TestSource_Conformance(t *testing.T) {
	t.Parallel()

	t.Run("snapshot", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
			backing := newStore(t)
			binding := backing.source(t)

			return segmenttest.SnapshotFixture{
				Source: binding.Source, Seed: backing.seed, Remove: backing.remove, KeepsGone: true,
			}, nil
		})
	})

	t.Run("versioner", func(t *testing.T) {
		t.Parallel()

		segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
			backing := newStore(t)
			binding := backing.source(t)

			return segmenttest.VersionerFixture{Versioner: binding.Versioner, Seed: backing.seed}, nil
		})
	})
}

func TestKind(t *testing.T) {
	t.Parallel()

	kind := mongodial.New()
	caps := kind.Capabilities()

	assert.Equal(t, "mongodb", kind.Type())
	assert.True(t, caps.Serves())
	assert.True(t, segment.SupportsMode(&caps, segment.ModeSnapshot))
	assert.False(t, segment.SupportsMode(&caps, segment.ModeLookup), "the lookup mode is not served")
	assert.NotEqual(t, segment.Versioner(nil), caps.Versioner, "a segment with a version key needs a versioner")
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

			plan := mongodial.New().Plan(conn, &segmentstore.Env{Secrets: opts})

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
				srv.Set(database, segBeta, idDoc("carol"), idDoc(memberAlice), idDoc(memberBob))
			},
			wantMembers: []string{memberAlice, memberBob, "carol"},
		},
		{
			name:        "an empty collection is an empty segment",
			arrange:     func(srv *mongofake.Server) { srv.Set(database, segBeta) },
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
				srv.Set(database, segBeta, idDoc(memberAlice), idDoc(7), idDoc(memberBob))
			},
			wantMembers: []string{memberBob, memberAlice}, wantLog: true,
		},
		{
			name:    "documents that all have an _id that is no string are no set",
			arrange: func(srv *mongofake.Server) { srv.Set(database, segBeta, idDoc(1), idDoc(2)) },
			wantErr: mongodial.ErrNoStringID, wantLog: true,
		},
		{
			name: "the check of an empty collection fails",
			arrange: func(srv *mongofake.Server) {
				srv.Set(database, segBeta)
				srv.InjectOn("listCollections", mongofake.FaultError)
			},
			wantErr: mongodial.ErrUnavailable,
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

			backing := newStore(t)
			tt.arrange(backing.srv)

			handle, err := dialOn(t, backing.srv.URI(), "")
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := logctx.With(t.Context(), logger)

			var got []string

			var gotErr error

			for id, memberErr := range bound(t, handle, segBeta).Source.Members(ctx, segBeta) {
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
			arrange: func(srv *mongofake.Server) { srv.Set(database, versionsCollection, versionDoc(segBeta, "1")) },
			segment: segBeta,
		},
		{
			name:        "a version document that is not there",
			arrange:     func(srv *mongofake.Server) { srv.Set(database, versionsCollection, versionDoc("other", "1")) },
			segment:     segBeta,
			wantVersion: segment.AbsentVersion,
		},
		{
			name:        "a collection of versions that is not there",
			arrange:     func(*mongofake.Server) {},
			segment:     segBeta,
			wantVersion: segment.AbsentVersion,
		},
		{
			name: "a version document without a version field",
			arrange: func(srv *mongofake.Server) {
				srv.Set(database, versionsCollection, bson.D{{Key: fieldID, Value: segBeta}})
			},
			segment:     segBeta,
			wantVersion: segment.AbsentVersion,
		},
		{
			name: "a version document with a null version field",
			arrange: func(srv *mongofake.Server) {
				srv.Set(database, versionsCollection,
					bson.D{{Key: fieldID, Value: segBeta}, {Key: fieldVersion, Value: nil}})
			},
			segment:     segBeta,
			wantVersion: segment.AbsentVersion,
		},
		{name: "a segment that is not configured", arrange: func(*mongofake.Server) {}, segment: "ghost",
			wantErr: segment.ErrSegmentMissing},
		{
			name:    "the server fails",
			arrange: func(srv *mongofake.Server) { srv.Inject(mongofake.FaultError) },
			segment: segBeta, wantErr: mongodial.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backing := newStore(t)
			tt.arrange(backing.srv)

			handle, err := dialOn(t, backing.srv.URI(), "")
			require.NoError(t, err)

			got, err := bound(t, handle, segBeta).Versioner.Version(t.Context(), tt.segment)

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
			again, err := bound(t, handle, segBeta).Versioner.Version(t.Context(), tt.segment)
			require.NoError(t, err)
			assert.Equal(t, got, again)

			backing.srv.Set(database, versionsCollection, versionDoc(segBeta, "2"))

			next, err := bound(t, handle, segBeta).Versioner.Version(t.Context(), tt.segment)
			require.NoError(t, err)
			assert.NotEqual(t, got, next)
		})
	}
}

func versionDoc(name, version string) bson.D {
	return bson.D{{Key: fieldID, Value: name}, {Key: fieldVersion, Value: version}}
}

// A segment without a version key has no version: the holder pulls it at every poll.
func TestSource_Version_NoKey(t *testing.T) {
	t.Parallel()

	handle, err := dialOn(t, newStore(t).srv.URI(), "")
	require.NoError(t, err)

	binding, err := handle.Bind([]segmentruntime.BoundDefinition{{Name: segBeta}})
	require.NoError(t, err)

	_, err = binding.Versioner.Version(t.Context(), segBeta)
	require.ErrorIs(t, err, segment.ErrNoVersion)
}

// A definition that names no usable collection refuses itself alone: Bind succeeds, the segment fails every read with
// the reason (never as a missing set, which a missing key policy could turn into an answer), and a neighbour on the
// same connection is served.
func TestHandle_Bind(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		def     segmentruntime.BoundDefinition
	}{
		{name: "the key is the collection", def: segmentruntime.BoundDefinition{Name: segBeta, Key: "members"}},
		{
			name:    "a key that is no collection",
			def:     segmentruntime.BoundDefinition{Name: segBeta, Key: "system.users"},
			wantErr: mongodial.ErrCollection,
		},
		{
			name:    "a version key without an id",
			def:     segmentruntime.BoundDefinition{Name: segBeta, VersionKey: "versions"},
			wantErr: mongodial.ErrVersionKey,
		},
		{
			name:    "a version key of a bad collection",
			def:     segmentruntime.BoundDefinition{Name: segBeta, VersionKey: "$x/beta"},
			wantErr: mongodial.ErrVersionKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backing := newStore(t)
			require.NoError(t, backing.seed("good", []string{"a", "b"}))

			handle, err := dialOn(t, backing.srv.URI(), "")
			require.NoError(t, err)

			good := segmentruntime.BoundDefinition{Name: "good", Missing: segment.MissingUnknown}

			binding, err := handle.Bind([]segmentruntime.BoundDefinition{tt.def, good})
			require.NoError(t, err)
			require.NotNil(t, binding.Source)

			var got []string

			var readErr error

			for member, err := range binding.Source.Members(t.Context(), segBeta) {
				if err != nil {
					readErr = err

					break
				}

				got = append(got, member)
			}

			if tt.wantErr != nil {
				require.ErrorIs(t, readErr, tt.wantErr)
				require.NotErrorIs(t, readErr, segment.ErrSegmentMissing)
				assert.Empty(t, got)
			}

			var goodMembers []string

			for member, err := range binding.Source.Members(t.Context(), "good") {
				require.NoError(t, err)

				goodMembers = append(goodMembers, member)
			}

			assert.Equal(t, []string{"a", "b"}, goodMembers)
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
		{name: "a URI that reads from a secondary", uri: "mongodb://127.0.0.1:1/?readPreference=secondary"},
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

	backing := newStore(t)
	conn, opts := connection(t, "")
	opts.LookupEnv = func(name string) (string, bool) { return backing.srv.URI(), name == uriEnv }

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := mongodial.New().Plan(conn, &segmentstore.Env{Secrets: opts}).Dial(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestHandle_Close(t *testing.T) {
	t.Parallel()

	handle, err := dialOn(t, newStore(t).srv.URI(), "")
	require.NoError(t, err)
	require.NoError(t, handle.Close())
}

// The documents that are left out are said once for each change of their number, not at every read, and the line holds
// the count and no id.
func TestSource_Members_SaysTheLeftOutOnceForEachChange(t *testing.T) {
	t.Parallel()

	backing := newStore(t)
	backing.srv.Set(database, segBeta, idDoc(memberAlice), idDoc(7))

	handle, err := dialOn(t, backing.srv.URI(), "")
	require.NoError(t, err)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(t.Context(), logger)
	source := bound(t, handle, segBeta).Source

	read := func() {
		for _, memberErr := range source.Members(ctx, segBeta) {
			require.NoError(t, memberErr)
		}
	}

	read()
	read()
	assert.Len(t, logs.All(), 1, "the same count is not said again")

	backing.srv.Set(database, segBeta, idDoc(memberAlice), idDoc(7), idDoc(8))
	read()
	assert.Len(t, logs.All(), 2, "a new count is said")
	assert.NotContains(t, logs.All()[1].Message, memberAlice)
}

func TestSource_EndedContext(t *testing.T) {
	t.Parallel()

	backing := newStore(t)
	backing.srv.Set(database, segBeta, idDoc(memberAlice))

	handle, err := dialOn(t, backing.srv.URI(), "")
	require.NoError(t, err)

	binding := bound(t, handle, segBeta)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for _, memberErr := range binding.Source.Members(ctx, segBeta) {
		require.ErrorIs(t, memberErr, context.Canceled)
	}

	_, err = binding.Versioner.Version(ctx, segBeta)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSource_Version_Refused(t *testing.T) {
	t.Parallel()

	backing := newStore(t)
	backing.srv.Inject(mongofake.FaultUnauthorized)

	handle, err := dialOn(t, backing.srv.URI(), "")
	require.NoError(t, err)

	_, err = bound(t, handle, segBeta).Versioner.Version(t.Context(), segBeta)
	require.ErrorIs(t, err, mongodial.ErrRefused)
}

func TestDial_CABundle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		read func(string) ([]byte, error)
		name string
	}{
		{name: "a file that cannot be read", read: func(string) ([]byte, error) { return nil, io.ErrUnexpectedEOF }},
		{name: "a file without a certificate", read: func(string) ([]byte, error) { return []byte(" \n"), nil }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn, opts := connectionIn(t, database, "    tls: {caBundleFile: /ca.pem, minVersion: \"1.3\"}\n")
			opts.LookupEnv = func(name string) (string, bool) { return "mongodb://127.0.0.1:1", name == uriEnv }
			opts.ReadFile = tt.read

			_, err := mongodial.New().Plan(conn, &segmentstore.Env{Secrets: opts}).Dial(t.Context())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "tls.caBundleFile")
		})
	}
}

func TestDial_MinimumTLSVersion(t *testing.T) {
	t.Parallel()

	handle, err := dialOn(t, newStore(t).srv.URI(), "    tls: {minVersion: \"1.3\"}\n")
	require.NoError(t, err, "a minimum version alone does not turn TLS on")
	require.NoError(t, handle.Close())
}

// A direct connection reads the one server it names, whatever its role: a secondary can lag, so the reads of the
// version and of the members are refused while the server is one, and served again when it is a primary. A connection
// that is not direct is not asked.
func TestSource_DirectConnectionToASecondary(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		query     string
		secondary bool
	}{
		{name: "a direct connection to a primary", query: "directConnection=true"},
		{name: "a direct connection to a secondary", query: "directConnection=true", secondary: true,
			wantErr: mongodial.ErrSecondary},
		{name: "a connection that is not direct is not asked", query: "appName=x", secondary: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data := newStore(t)
			require.NoError(t, data.seed(segBeta, []string{memberAlice, memberBob}))
			data.srv.SetSecondary(tt.secondary)

			handle, err := dialOn(t, data.srv.URI()+"/?"+tt.query, "")
			require.NoError(t, err)

			binding := bound(t, handle, segBeta)

			_, versionErr := binding.Versioner.Version(t.Context(), segBeta)

			var members []string

			var membersErr error

			for id, err := range binding.Source.Members(t.Context(), segBeta) {
				if err != nil {
					membersErr = err

					break
				}

				members = append(members, id)
			}

			if tt.wantErr != nil {
				require.ErrorIs(t, versionErr, tt.wantErr)
				require.ErrorIs(t, membersErr, tt.wantErr)
				assert.Empty(t, members)

				// the election that follows the step-down: the reads are served again
				data.srv.SetSecondary(false)

				_, err = binding.Versioner.Version(t.Context(), segBeta)
				require.NoError(t, err)

				return
			}

			require.NoError(t, versionErr)
			require.NoError(t, membersErr)
			assert.Equal(t, []string{memberAlice, memberBob}, members)
		})
	}
}
