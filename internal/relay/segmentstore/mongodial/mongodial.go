// Package mongodial is the MongoDB driver adapter of the segment store port: the [segmentstore.Kind] of the
// connections of type mongodb. A segment is a collection and its members are the _id of its documents; the snapshot
// mode pulls them like a retriever and polls a version document for change.
//
// The commands have no client span for now: the stock OpenTelemetry instrumentation of driver v2 is not released
// (opentelemetry-go-contrib#10497), the same as for the flag source of the connection.
package mongodial

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

const (
	closeTimeout = 10 * time.Second
	// versionField is the field of the version document that holds the version.
	versionField = "version"
	idField      = "_id"
	// versionSep splits version.key into the collection and the _id of the version document.
	versionSep = "/"
)

var (
	// ErrUnavailable is the cause of every failure of the database that is not a refusal: no server, a lost
	// connection, a command error, a collection that is not there. The driver error is dropped: it names the hosts.
	ErrUnavailable = errors.New("mongodb segment store is not available")
	// ErrSecondary is the cause of a read that was refused because the one server of a direct connection is a
	// secondary, which can lag. The members that were loaded stay served and the read is tried again.
	ErrSecondary = errors.New("mongodb segment store: the server is a secondary")
	// ErrRefused is the cause of an answer that refuses the credentials or the permission.
	ErrRefused = errors.New("mongodb segment store: access refused")
	// ErrCollectionMissing is the cause of a segment whose collection is not in the database. It is a failure, not
	// "the segment is gone": the members that were loaded stay served and the read is tried again.
	ErrCollectionMissing = errors.New("mongodb segment store: the collection does not exist")
	// ErrCollection is the cause of a key that is no collection name.
	ErrCollection = errors.New("mongodb segment store: the key is no collection name")
	// ErrNoStringID is the cause of a collection whose documents all have an _id that is no string: it is no set of
	// members, and a read that took it for an empty one would remove the members that were loaded.
	ErrNoStringID = errors.New("mongodb segment store: no document of the collection has a string _id")
	// ErrVersionKey is the cause of a version key that is no collection and a document id (collection/id).
	ErrVersionKey = errors.New("mongodb segment store: the version key is not collection/id")
)

var _ segmentstore.Kind = Kind{}

var (
	_ segment.SnapshotSource = (*Source)(nil)
	_ segment.Versioner      = (*Source)(nil)
)

// Kind is the [segmentstore.Kind] of the connections of type mongodb.
type Kind struct{}

// handle is a driver client shared by every generation.
type handle struct {
	client   *mongo.Client
	database string
	timeout  time.Duration
	direct   bool
}

// segmentOptions is where one segment lives.
type segmentOptions struct {
	collection        string
	versionCollection string
	versionID         string
}

// Source is the [segment.SnapshotSource] and the [segment.Versioner] of the segments of a database.
type Source struct {
	database *mongo.Database
	segments map[string]segmentOptions
	// refused is why a definition was not bound (its key is no collection name); its reads fail with that error.
	refused map[string]error
	// skipped is the number of documents without a string _id that the last read of each segment left out: the line of
	// the log is written when the number changes, not at every read.
	skipped map[string]int
	name    string
	timeout time.Duration
	mu      sync.Mutex
	direct  bool
}

// New returns the Kind of the mongodb connections: the line that registers it in the relay.
func New() Kind { return Kind{} }

// Type implements [segmentstore.Kind].
func (Kind) Type() string { return bootstrap.TypeMongoDB }

// Capabilities implements [segmentstore.Kind]: the snapshot mode, with versions. The lookup mode is not served.
func (Kind) Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{Source: (*Source)(nil), Versioner: (*Source)(nil)}
}

// Plan implements [segmentstore.Kind]: the dialer of the connection, bounded by timeouts.request, and the wait of a
// segment call for the first connection, bounded by lookupTimeout (100ms when unset).
func (Kind) Plan(conn *bootstrap.Connection, env *segmentstore.Env) segmentstore.Plan {
	cfg := conn.Cloud.MongoDB()
	if cfg == nil {
		return segmentstore.Plan{}
	}

	timeout := requestTimeout(cfg)

	return segmentstore.Plan{
		Dial:        dial(env.Connection, cfg, env.Secrets, timeout),
		DialBound:   timeout,
		LookupBound: dialkit.LookupTimeout(cfg.LookupTimeout),
	}
}

func requestTimeout(cfg *bootstrap.MongoDBConnection) time.Duration {
	if cfg.Timeouts == nil || cfg.Timeouts.Request == nil || *cfg.Timeouts.Request <= 0 {
		return cloudtimeout.Default
	}

	return time.Duration(*cfg.Timeouts.Request)
}

func dial(
	name string, cfg *bootstrap.MongoDBConnection, secrets bootstrap.LoadOptions, timeout time.Duration,
) segmentstore.Dialer {
	return func(ctx context.Context) (segmentstore.Handle, error) {
		uri, err := cfg.URI.Resolve(secrets)
		if err != nil {
			return nil, fmt.Errorf("uri: %w", err)
		}

		setting, err := tlsSetting(cfg.TLS, secrets)
		if err != nil {
			return nil, err
		}

		opts, err := mongoclient.Options(uri.Reveal(), setting, timeout)
		if err != nil {
			return nil, fmt.Errorf("mongodb segment store: connection %q: %w", name, err)
		}

		err = mongoclient.ApplyClient(opts, cfg.Client)
		if err != nil {
			return nil, fmt.Errorf("mongodb segment store: %w", err)
		}

		client, err := mongo.Connect(opts)
		if err != nil {
			return nil, ErrUnavailable
		}

		// the driver connects on the first command: one probe tells a store that cannot be reached from one that can
		err = client.Ping(ctx, nil)
		if err != nil && !serverReplied(err) {
			closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = client.Disconnect(closeCtx)

			closeCancel()

			return nil, fmt.Errorf("probe the mongodb segment store: %w", classify(ctx, err))
		}

		return &handle{client: client, database: cfg.Database, timeout: timeout, direct: mongoclient.Direct(opts)}, nil
	}
}

// serverReplied reports whether err is an answer of the server (a refusal included: a user may have no ping).
func serverReplied(err error) bool {
	_, isCommand := errors.AsType[mongo.CommandError](err)

	return isCommand
}

// tlsSetting is the CA bundle and the lowest TLS version of the connection.
func tlsSetting(cfg *bootstrap.MongoDBTLS, secrets bootstrap.LoadOptions) (mongoclient.TLS, error) {
	var setting mongoclient.TLS

	if cfg == nil {
		return setting, nil
	}

	setting.InsecureSkipVerify = cfg.InsecureSkipVerify

	if cfg.MinVersion == bootstrap.TLSVersion13 {
		setting.MinVersion = tls.VersionTLS13
	}

	if cfg.CABundleFile == "" {
		return setting, nil
	}

	read := secrets.ReadFile
	if read == nil {
		read = os.ReadFile
	}

	pem, err := read(cfg.CABundleFile)
	if err != nil {
		return mongoclient.TLS{}, fmt.Errorf("tls.caBundleFile: %w", err)
	}

	if len(bytes.TrimSpace(pem)) == 0 {
		return mongoclient.TLS{}, fmt.Errorf("tls.caBundleFile: %w", mongoclient.ErrTLS)
	}

	setting.CABundlePEM = pem

	return setting, nil
}

// classify maps the error of a command to the causes of this package; the driver error names the hosts and is dropped.
func classify(ctx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("command ended: %w", context.Cause(ctx))
	case errors.Is(err, mongoclient.ErrSecondary):
		return ErrSecondary
	case mongoclient.Refused(err):
		return ErrRefused
	}

	return ErrUnavailable
}

// Bind implements [segmentstore.Handle]: the snapshot source of the definitions. A missing key of the store is not
// read as the policy says: a collection that is not there is a failure that keeps what was loaded (see
// [ErrCollectionMissing]).
func (h *handle) Bind(
	defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	segs := make(map[string]segmentOptions, len(defs))
	refused := map[string]error{}

	for i := range defs {
		def := &defs[i]

		opts, err := h.optionsOf(def)
		if err != nil {
			// a definition that names no usable collection refuses itself alone: the others of the connection are
			// bound and served, and the refused one fails every read with this error (never as a missing set)
			refused[def.Name] = err

			continue
		}

		segs[def.Name] = opts
	}

	src := &Source{
		database: h.client.Database(h.database), name: h.database, timeout: h.timeout, segments: segs,
		refused: refused, skipped: map[string]int{}, direct: h.direct,
	}

	return &segmentruntime.Binding{Source: src, Versioner: src}, nil
}

// Close implements [segmentstore.Handle].
func (h *handle) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()

	err := h.client.Disconnect(ctx)
	if err != nil {
		return fmt.Errorf("close the mongodb client: %w", ErrUnavailable)
	}

	return nil
}

func (h *handle) optionsOf(def *segmentruntime.BoundDefinition) (segmentOptions, error) {
	collection := def.Key
	if collection == "" {
		collection = def.Name
	}

	if !storename.ValidMongoCollection(h.database, collection) {
		return segmentOptions{}, fmt.Errorf("segment %q: %w", def.Name, ErrCollection)
	}

	opts := segmentOptions{collection: collection}
	if def.VersionKey == "" {
		return opts, nil
	}

	versions, id, found := strings.Cut(def.VersionKey, versionSep)
	if !found || id == "" || !storename.ValidMongoCollection(h.database, versions) {
		return segmentOptions{}, fmt.Errorf("segment %q: %w", def.Name, ErrVersionKey)
	}

	opts.versionCollection, opts.versionID = versions, id

	return opts, nil
}

// Version implements [segment.Versioner]: the field version of the document collection/id of the version key, as a
// token. A document that does not exist, or a collection of versions that does not, is [segment.AbsentVersion]: the
// token moves and the holder reads the members again, which is what decides (see [ErrCollectionMissing]). A segment
// with no version key has no version: the error wraps [segment.ErrNoVersion].
func (s *Source) Version(ctx context.Context, name string) (string, error) {
	opts, err := s.optionsOf(name)
	if err != nil {
		return "", err
	}

	if opts.versionCollection == "" {
		return "", fmt.Errorf("mongodb segment: %q: %w", name, segment.ErrNoVersion)
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	err = s.requirePrimary(ctx)
	if err != nil {
		return "", err
	}

	raw, err := s.database.Collection(opts.versionCollection).
		FindOne(ctx, bson.D{{Key: idField, Value: opts.versionID}}).
		Raw()

	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		return segment.AbsentVersion, nil
	case err != nil:
		return "", classify(ctx, err)
	}

	val := raw.Lookup(versionField)
	if val.Type == 0 || val.Type == bson.TypeNull {
		return segment.AbsentVersion, nil
	}

	h := sha256.New()
	_, _ = h.Write([]byte{byte(val.Type)})
	_, _ = h.Write(val.Value)

	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))

	return "v:" + hex.EncodeToString(sum[:]), nil
}

// Members implements [segment.SnapshotSource]: the _id of every document of the collection of the segment, in the
// order of the _id. A document whose _id is no string is left out and counted in one log line. A collection that is not
// there yields [ErrCollectionMissing]; one that exists and has no document yields nothing.
func (s *Source) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		opts, err := s.optionsOf(name)
		if err != nil {
			yield("", err)

			return
		}

		readCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()

		err = s.requirePrimary(readCtx)
		if err != nil {
			yield("", err)

			return
		}

		cursor, err := s.database.Collection(opts.collection).Find(readCtx, bson.D{},
			options.Find().SetProjection(bson.D{{Key: idField, Value: 1}}).SetSort(bson.D{{Key: idField, Value: 1}}))
		if err != nil {
			yield("", classify(readCtx, err))

			return
		}

		defer func() {
			closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(readCtx), closeTimeout)
			defer closeCancel()

			//nolint:errcheck // best-effort cursor/stream close on return
			_ = cursor.Close(closeCtx)
		}()

		s.stream(readCtx, cursor, &opts, yield)
	}
}

// requirePrimary refuses a read on a direct connection to a secondary (see [mongoclient.RequirePrimary]).
func (s *Source) requirePrimary(ctx context.Context) error {
	if !s.direct {
		return nil
	}

	err := mongoclient.RequirePrimary(ctx, s.database)
	if err != nil {
		return classify(ctx, err)
	}

	return nil
}

// stream yields the members of the cursor, and the failure that ends it.
func (s *Source) stream(
	ctx context.Context,
	cursor *mongo.Cursor,
	opts *segmentOptions,
	yield func(string, error) bool,
) {
	documents, skipped := 0, 0

	for cursor.Next(ctx) {
		documents++

		id, isString := cursor.Current.Lookup(idField).StringValueOK()
		if !isString {
			skipped++

			continue
		}

		if !yield(id, nil) {
			return
		}
	}

	err := cursor.Err()
	if err != nil {
		yield("", classify(ctx, err))

		return
	}

	if documents == 0 {
		exists, existsErr := s.exists(ctx, opts.collection)

		switch {
		case existsErr != nil:
			yield("", existsErr)
		case !exists:
			yield("", ErrCollectionMissing)
		}
	}

	s.reportSkipped(ctx, opts.collection, skipped)

	if documents > 0 && skipped == documents {
		// no member can be told from these documents: the set is not empty, it is not a set
		yield("", ErrNoStringID)
	}
}

// reportSkipped writes the line about the documents that are left out when their number changes: a collection of
// ObjectIds is said once, not at every read. It holds the count and never an id.
func (s *Source) reportSkipped(ctx context.Context, collection string, skipped int) {
	s.mu.Lock()
	changed := s.skipped[collection] != skipped
	s.skipped[collection] = skipped
	s.mu.Unlock()

	if !changed || skipped == 0 {
		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "mongodb segment: documents whose _id is not a string are left out",
		slog.String("database", s.name), slog.String("collection", collection), slog.Int("documents", skipped))
}

// exists tells whether the collection exists: a find answers the same for an empty collection and for one that is
// not there.
func (s *Source) exists(ctx context.Context, collection string) (bool, error) {
	names, err := s.database.ListCollectionNames(ctx, bson.D{{Key: "name", Value: collection}},
		options.ListCollections().SetAuthorizedCollections(true))
	if err != nil {
		return false, classify(ctx, err)
	}

	return len(names) > 0, nil
}

func (s *Source) optionsOf(name string) (segmentOptions, error) {
	if err, bad := s.refused[name]; bad {
		return segmentOptions{}, err
	}

	opts, ok := s.segments[name]
	if !ok {
		return segmentOptions{}, fmt.Errorf(
			"mongodb segment: %q is not configured: %w",
			name,
			segment.ErrSegmentMissing,
		)
	}

	return opts, nil
}
