package relaycore

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/filestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// builtStores are the stores of the connections of a file: the object store and the lister of each kind that can list,
// and the ConfigMap stores whose watch is on, all by connection name.
type builtStores struct {
	stores  map[string]objectstore.ObjectStore
	listers map[string]objectstore.Lister
	watched map[string]*configmapstore.Store
	// configMaps are all the ConfigMap stores, whether their watch is on or not.
	configMaps map[string]*configmapstore.Store
	// mongos are all the MongoDB stores, whether their watch is on or not; mongoWatched the ones whose watch is on.
	mongos       map[string]*mongostore.Store
	mongoWatched map[string]*mongostore.Store
	// incremental are the stores that read only what changed, by connection name.
	incremental map[string]incrementalStore
	// checks are the startup checks of the connections that have one, in name order.
	checks []connectcheck.Target
}

// storeSetting is what the build of the store of a connection takes from the relay, and where it puts the store.
type storeSetting struct {
	factory   *connection.Factory
	providers tracing.Providers
	now       func() time.Time
	trip      http.RoundTripper
	mongoDial func(context.Context, string, string) (net.Conn, error)
	// getenv is the environment of the relay for the stores that read it; nil is the variables of the process
	getenv func(string) string
	built  *builtStores
	opts   bootstrap.LoadOptions
}

// registerConnections loads the AWS backed connections into the factory, in name order. A file connection is no
// client and is skipped.
func registerConnections(factory *connection.Factory, cfg *bootstrap.Config, opts bootstrap.LoadOptions) error {
	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		path := "connections." + name

		spec, found, err := storebuild.ConnectionSpec(cfg.Connections[name], opts)
		if err != nil {
			return &BuildError{Path: path, Err: err}
		}

		if !found {
			continue
		}

		err = factory.Set(name, spec)
		if err != nil {
			return &BuildError{Path: path, Err: err}
		}
	}

	return nil
}

// objectStores builds the store of every connection that can hold objects: the S3, file, http, github, gitlab,
// bitbucket, googleStorage, azureBlobStorage, kubernetesConfigMap, redis, valkey, mongodb, postgresql and dynamodb
// connections: a flag set file may name any of them, so each has a store (the redis client sends no command before the
// first read). deps.Now is the clock of the wait of a github, gitlab or bitbucket connection after a rate limit answer.
func objectStores(
	ctx context.Context, factory *connection.Factory, cfg *bootstrap.Config, deps *Deps,
) (*builtStores, error) {
	opts, providers, trip := deps.Secrets, deps.Tracing, deps.HTTPTransport
	built := &builtStores{
		stores:  make(map[string]objectstore.ObjectStore),
		listers: make(map[string]objectstore.Lister),
		watched: make(map[string]*configmapstore.Store),

		configMaps: make(map[string]*configmapstore.Store),

		mongos:       make(map[string]*mongostore.Store),
		mongoWatched: make(map[string]*mongostore.Store),
		incremental:  make(map[string]incrementalStore),
	}

	set := &storeSetting{
		opts: opts, factory: factory, providers: providers, now: deps.Now, built: built,
		trip: trip, mongoDial: deps.MongoDialer, getenv: deps.Getenv,
	}

	err := populateObjectStores(ctx, factory, cfg, set, built)
	if err != nil {
		if len(built.stores) > 0 {
			objectstore.ReleaseStores(ctx, slices.Collect(maps.Values(built.stores)), nil)
		}

		return nil, err
	}

	return built, nil
}

func populateObjectStores(
	ctx context.Context, factory *connection.Factory, cfg *bootstrap.Config, set *storeSetting, built *builtStores,
) error {
	opts, providers, trip := set.opts, set.providers, set.trip

	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		conn := cfg.Connections[name]

		switch {
		case conn.S3 != nil:
			store := s3store.New(factory, name, conn.S3.Bucket, s3store.WithClock(set.now))
			built.stores[name], built.listers[name] = store, store
			built.checks = append(built.checks, connectcheck.Target{
				Attrs: flagSourceUse(), Name: name, Kind: bootstrap.TypeS3, Check: store.Check,
				Endpoint: "s3://" + conn.S3.Bucket + " (" + conn.S3.Region + ")",
			})
		case conn.File != nil:
			store, err := filestore.New(conn.File.Path)
			if err != nil {
				return &BuildError{Path: "connections." + name + ".path", Err: err}
			}

			built.stores[name], built.listers[name] = store, store
		case conn.HTTP != nil:
			store, err := storebuild.HTTP(conn.HTTP, opts, providers, storebuild.WithRoundTripper(trip))
			if err != nil {
				return &BuildError{Path: "connections." + name, Err: err}
			}

			built.stores[name] = store
		case conn.Redis != nil:
			store, err := storebuild.Redis(conn.Redis, opts, providers)
			if err != nil {
				return &BuildError{Path: "connections." + name, Err: err}
			}

			built.stores[name], built.listers[name] = store, store
			built.addIncremental(name, store, len(conn.Redis.FlagFiles))
			built.checks = append(built.checks, connectcheck.Target{
				Attrs: flagSourceUse(), Name: name, Kind: bootstrap.TypeRedis, Check: store.Check,
				Endpoint: connectcheck.Join(redisAddresses(conn.Redis)), Bound: connectBound(conn.Redis.Timeouts),
			})
		case conn.Valkey != nil:
			store, err := storebuild.Valkey(conn.Valkey, opts, providers)
			if err != nil {
				return &BuildError{Path: "connections." + name, Err: err}
			}

			built.stores[name], built.listers[name] = store, store
			built.addIncremental(name, store, len(conn.Valkey.FlagFiles))
			built.checks = append(built.checks, connectcheck.Target{
				Attrs: flagSourceUse(), Name: name, Kind: bootstrap.TypeValkey, Check: store.Check,
				Endpoint: connectcheck.Join(valkeyAddresses(conn.Valkey)), Bound: valkeyBound(conn.Valkey.Timeouts),
			})
		case conn.Cloud != nil:
			err := addCloudStore(ctx, name, conn.Cloud, set)
			if err != nil {
				return &BuildError{Path: "connections." + name, Err: err}
			}
		}
	}

	return nil
}

// addCloudStore builds the store of a github, gitlab, bitbucket, googleStorage, azureBlobStorage, kubernetesConfigMap,
// mongodb, postgresql or dynamodb connection and adds it to the stores, and to the listers when the kind can list.
func addCloudStore(ctx context.Context, name string, conn *bootstrap.CloudConnection, set *storeSetting) error {
	handled, dbErr := addDatabaseStore(ctx, name, conn, set)
	if handled || dbErr != nil {
		return dbErr
	}

	switch {
	case conn.Repository():
		store, err := storebuild.Repository(
			conn, set.opts, set.providers, set.now, storebuild.WithRoundTripper(set.trip),
		)
		if err != nil {
			return fmt.Errorf("build repository store: %w", err)
		}

		set.built.stores[name] = store
	case conn.GoogleStorage() != nil:
		store, err := storebuild.GCS(
			ctx, conn.Google, set.opts, set.providers, set.getenv, storebuild.WithRoundTripper(set.trip),
		)
		if err != nil {
			return fmt.Errorf("build gcs store: %w", err)
		}

		set.built.stores[name], set.built.listers[name] = store, store
	case conn.AzureBlobStorage() != nil:
		store, err := storebuild.Azure(conn.Azure, set.opts, set.providers, storebuild.WithRoundTripper(set.trip))
		if err != nil {
			return fmt.Errorf("build azure store: %w", err)
		}

		set.built.stores[name], set.built.listers[name] = store, store
	default:
		store, err := storebuild.ConfigMap(
			conn.ConfigMap, set.opts, set.providers, set.getenv, storebuild.WithRoundTripper(set.trip),
		)
		if err != nil {
			return fmt.Errorf("build configmap store: %w", err)
		}

		set.built.stores[name] = store

		set.built.configMaps[name] = store

		if conn.ConfigMap.WatchEnabled() {
			set.built.watched[name] = store
		}
	}

	return nil
}

// limitRequests puts the store and lister of every connection that has maxRequestsPerSecond behind one limit: what the
// listings and the reads of the change source ask of the connection count against it together. It returns the
// limited stores by connection name, to read what they refused. now is the clock of the limits.
func limitRequests(
	cfg *bootstrap.Config, stores map[string]objectstore.ObjectStore, listers map[string]objectstore.Lister,
	now func() time.Time,
) map[string]*ratelimit.Store {
	limits := map[string]*ratelimit.Store{}

	for name, store := range stores {
		limit := cfg.Connections[name].MaxRequestsPerSecond()
		if limit <= 0 {
			continue
		}

		limited, limitedLister := ratelimit.Wrap(name, limit, store, listers[name], now)
		stores[name], limits[name] = limited, limited

		if limitedLister != nil {
			listers[name] = limitedLister
		}
	}

	return limits
}

// openCacheDir opens the cache directory. An unusable directory never stops the relay: the
// hooks then only report why there is none, and the reason is returned.
func openCacheDir(
	ctx context.Context, cfg *bootstrap.Config, deps *Deps,
) (*statedir.Store, cachestate.Hooks, string) {
	if cfg.CacheDir == "" {
		return nil, cachestate.Hooks{}, ""
	}

	maxObjects := flagspec.DefaultMaxObjects
	if cfg.FlagSets != nil && cfg.FlagSets.MaxObjects != nil {
		maxObjects = *cfg.FlagSets.MaxObjects
	}

	return statedir.OpenOrDisable(ctx, statedir.Config{
		FS:               deps.StateFS,
		Dir:              cfg.CacheDir,
		MaxObjects:       maxObjects,
		MaxSnapshotBytes: cachestate.DefaultMaxSnapshotBytes,
		MaxObjectBytes:   cachestate.DefaultMaxObjectBytes,
		MaxBytes:         cachestate.DefaultMaxTotalBytes,
	})
}

// addDatabaseStore builds the store of a postgresql, dynamodb or mongodb connection, and reports whether the connection
// is one of them.
func addDatabaseStore(
	ctx context.Context, name string, conn *bootstrap.CloudConnection, set *storeSetting,
) (bool, error) {
	switch {
	case conn.PostgreSQL() != nil:
		store, err := storebuild.PostgreSQL(ctx, conn.Postgres, set.opts, set.providers)
		if err != nil {
			return true, fmt.Errorf("build postgresql store: %w", err)
		}

		set.built.stores[name], set.built.incremental[name] = store, store
	case conn.DynamoDB() != nil:
		store, err := storebuild.DynamoDB(set.factory, name, conn.Dynamo, logctx.From(ctx))
		if err != nil {
			return true, fmt.Errorf("build dynamodb store: %w", err)
		}

		set.built.stores[name], set.built.incremental[name] = store, store
	case conn.MongoDB() != nil:
		store, err := storebuild.MongoDB(
			ctx, conn.Mongo, set.opts, set.providers, storebuild.WithMongoDialer(set.mongoDial),
		)
		if err != nil {
			return true, fmt.Errorf("build mongodb store: %w", err)
		}

		set.built.stores[name], set.built.mongos[name], set.built.incremental[name] = store, store, store

		if conn.Mongo.WatchEnabled() {
			set.built.mongoWatched[name] = store
		}
	default:
		return false, nil
	}

	return true, nil
}

// addIncremental registers a store that reads only what changed, when it has files that do: a store with none has no
// state to show.
func (b *builtStores) addIncremental(name string, store incrementalStore, files int) {
	if files > 0 {
		b.incremental[name] = store
	}
}

func redisAddresses(conn *bootstrap.RedisConnection) []string {
	if len(conn.Sentinel.Addresses) > 0 {
		return conn.Sentinel.Addresses
	}

	return conn.Addresses
}

func valkeyAddresses(conn *bootstrap.ValkeyConnection) []string {
	if len(conn.Sentinel.Addresses) > 0 {
		return conn.Sentinel.Addresses
	}

	return conn.Addresses
}

// connectBound is the bound of the check of a redis connection: its connect timeout plus its read timeout, else the
// default.
func connectBound(t *bootstrap.RedisTimeouts) time.Duration {
	if t == nil || t.Connect == nil {
		return 0
	}

	return time.Duration(*t.Connect) + connectcheck.DefaultBound
}

// valkeyBound is the bound of the check of a valkey connection: its connect timeout plus the default, else the default.
func valkeyBound(t *bootstrap.ValkeyTimeouts) time.Duration {
	if t == nil || t.Connect == nil {
		return 0
	}

	return time.Duration(*t.Connect) + connectcheck.DefaultBound
}
