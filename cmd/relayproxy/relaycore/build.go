package relaycore

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/filestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/storebuild"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// registerConnections loads the AWS backed connections into the factory, in name order. A file connection is no
// client and is skipped.
func registerConnections(factory *connection.Factory, cfg *bootstrap.Config, opts bootstrap.LoadOptions) error {
	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		path := "connections." + name

		spec, err := storebuild.ConnectionSpec(cfg.Connections[name], opts)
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

// objectStores builds the store of every connection that can hold objects: the S3, file, http, github, gitlab,
// bitbucket, googleStorage, azureBlobStorage and kubernetesConfigMap connections, and the redis connections that a flag
// source names. now is the clock of the wait of a
// github, gitlab or bitbucket connection after a rate limit answer.
func objectStores(
	ctx context.Context, factory *connection.Factory, cfg *bootstrap.Config, opts bootstrap.LoadOptions,
	providers tracing.Providers, now func() time.Time,
) (map[string]objectstore.ObjectStore, map[string]objectstore.Lister, error) {
	stores := make(map[string]objectstore.ObjectStore)
	listers := make(map[string]objectstore.Lister)

	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		conn := cfg.Connections[name]

		switch {
		case conn.S3 != nil:
			store := s3store.New(factory, name, conn.S3.Bucket)
			stores[name], listers[name] = store, store
		case conn.File != nil:
			store, err := filestore.New(conn.File.Path)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name + ".path", Err: err}
			}

			stores[name], listers[name] = store, store
		case conn.HTTP != nil:
			store, err := storebuild.HTTP(conn.HTTP, opts, providers)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name, Err: err}
			}

			stores[name] = store
		case conn.Redis != nil:
			if !readsFlags(cfg, name) {
				continue // a connection of the segment stores only: no client for it here
			}

			store, err := storebuild.Redis(conn.Redis, opts, providers)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name, Err: err}
			}

			stores[name], listers[name] = store, store
		case conn.Cloud != nil:
			err := addCloudStore(ctx, name, conn.Cloud, opts, providers, now, stores, listers)
			if err != nil {
				return nil, nil, &BuildError{Path: "connections." + name, Err: err}
			}
		}
	}

	return stores, listers, nil
}

// readsFlags reports whether a source of the flag sets or of the default flag set names the connection.
func readsFlags(cfg *bootstrap.Config, name string) bool {
	if cfg.FlagSets != nil && slices.ContainsFunc(cfg.FlagSets.Sources, func(src bootstrap.FlagSetSource) bool {
		return src.Connection == name
	}) {
		return true
	}

	if cfg.Flags == nil {
		return false
	}

	named := func(entry bootstrap.FlagEntry) bool { return entry.Connection == name }

	return slices.ContainsFunc(cfg.Flags.Sources, named) || slices.ContainsFunc(cfg.Flags.Segments, named)
}

// addCloudStore builds the store of a github, gitlab, bitbucket, googleStorage, azureBlobStorage or kubernetesConfigMap
// connection and adds it to the stores, and to the listers when the kind can list.
func addCloudStore(
	ctx context.Context, name string, conn *bootstrap.CloudConnection, opts bootstrap.LoadOptions,
	providers tracing.Providers, now func() time.Time, stores map[string]objectstore.ObjectStore,
	listers map[string]objectstore.Lister,
) error {
	switch {
	case conn.Repository():
		store, err := storebuild.Repository(conn, opts, providers, now)
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		stores[name] = store
	case conn.GoogleStorage() != nil:
		store, err := storebuild.GCS(ctx, conn.Google, opts, providers)
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		stores[name], listers[name] = store, store
	case conn.AzureBlobStorage() != nil:
		store, err := storebuild.Azure(conn.Azure, opts, providers)
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		stores[name], listers[name] = store, store
	default:
		store, err := storebuild.ConfigMap(conn.ConfigMap, opts, providers)
		if err != nil {
			return fmt.Errorf("%w", err)
		}

		stores[name] = store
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
	cfg *bootstrap.Config, deps *Deps, logger *slog.Logger,
) (*statedir.Store, cachestate.Hooks, string) {
	if cfg.ControlPlane == nil || cfg.ControlPlane.CacheDir == "" {
		return nil, cachestate.Hooks{}, ""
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
		MaxSnapshotBytes: cachestate.DefaultMaxSnapshotBytes,
		MaxObjectBytes:   cachestate.DefaultMaxObjectBytes,
		MaxBytes:         cachestate.DefaultMaxTotalBytes,
	})
}
