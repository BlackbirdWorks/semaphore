package relaycore

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/statedir"
	"github.com/blackbirdworks/semaphore/internal/ratelimit"
)

// registerConnections loads the AWS backed connections into the factory, in name order. A file connection is no
// client and is skipped.
func registerConnections(factory *connection.Factory, cfg *bootstrap.Config, opts bootstrap.LoadOptions) error {
	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		path := "connections." + name

		spec, err := bootstrap.ConnectionSpec(cfg.Connections[name], opts)
		if err != nil {
			return &BuildError{Path: path, Err: err}
		}

		if spec == nil {
			continue
		}

		err = factory.Set(name, spec)
		if err != nil {
			return &BuildError{Path: path, Err: err}
		}
	}

	return nil
}

// objectStores builds the store of every connection that can hold objects: the S3, file, http, googleStorage and
// azureBlobStorage connections.
func objectStores(
	ctx context.Context, factory *connection.Factory, cfg *bootstrap.Config, opts bootstrap.LoadOptions,
) (map[string]manifestreader.ObjectStore, map[string]manifestreader.Lister, error) {
	stores := make(map[string]manifestreader.ObjectStore)
	listers := make(map[string]manifestreader.Lister)

	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		conn := cfg.Connections[name]

		switch {
		case conn.S3 != nil:
			store := manifestreader.NewS3Store(factory, name, conn.S3.Bucket)
			stores[name], listers[name] = store, store
		case conn.File != nil:
			store, err := manifestreader.NewFileStore(conn.File.Path)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name + ".path", Err: err}
			}

			stores[name], listers[name] = store, store
		case conn.HTTP != nil:
			store, err := bootstrap.NewHTTPStore(conn.HTTP, opts)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name, Err: err}
			}

			stores[name] = store
		case conn.Cloud.GoogleStorage() != nil:
			store, err := bootstrap.NewGCSStore(ctx, conn.Cloud.Google, opts)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name, Err: err}
			}

			stores[name] = store
		case conn.Cloud.AzureBlobStorage() != nil:
			store, err := bootstrap.NewAzureBlobStore(conn.Cloud.Azure, opts)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name, Err: err}
			}

			stores[name] = store
		}
	}

	return stores, listers, nil
}

// limitRequests puts the store and lister of every connection that has maxRequestsPerSecond behind one limit: what the
// listings and the reads of the change source ask of the connection count against it together. It returns the
// limited stores by connection name, to read what they refused. now is the clock of the limits.
func limitRequests(
	cfg *bootstrap.Config, stores map[string]manifestreader.ObjectStore, listers map[string]manifestreader.Lister,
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
	cfg *bootstrap.Config, deps *Deps, logger *slog.Logger,
) (*statedir.Store, manifestreader.Hooks, string) {
	if cfg.ControlPlane == nil || cfg.ControlPlane.CacheDir == "" {
		return nil, manifestreader.Hooks{}, ""
	}

	maxObjects := controlplane.DefaultMaxObjects
	if cfg.FlagSets != nil && cfg.FlagSets.MaxObjects != nil {
		maxObjects = *cfg.FlagSets.MaxObjects
	}

	return statedir.OpenOrDisable(statedir.Config{
		FS:               deps.StateFS,
		Logger:           logger,
		Dir:              cfg.ControlPlane.CacheDir,
		MaxObjects:       maxObjects,
		MaxManifestBytes: manifestreader.DefaultMaxManifestBytes,
		MaxObjectBytes:   manifestreader.DefaultMaxObjectBytes,
		MaxBytes:         manifestreader.DefaultMaxTotalBytes,
	})
}
