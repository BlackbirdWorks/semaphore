package relaycore

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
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
// direct way and the published way ask of the connection counts against it together. It returns the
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

// readerConfig is the configuration of the manifest reader for the controlPlane section.
func readerConfig(plane *bootstrap.ControlPlane) *manifestreader.Config {
	manifest := &plane.Manifest
	rcfg := &manifestreader.Config{
		ManifestKey: manifest.Key,
		Connection:  plane.Connection,
		Channel:     manifest.Channel,
	}

	if manifest.PollInterval != nil {
		rcfg.PollInterval = time.Duration(*manifest.PollInterval)
	}

	if manifest.MaxObjects != nil {
		rcfg.MaxObjects = *manifest.MaxObjects
	}

	// the zero value of the fraction means the default to the reader: an explicit zero turns the jitter off
	if manifest.Jitter != nil {
		rcfg.JitterFraction = *manifest.Jitter
		rcfg.DisableJitter = *manifest.Jitter == 0
	}

	return rcfg
}

// openCacheDir opens the cache directory of the control plane. An unusable directory never stops the relay: the
// hooks then only report why there is none, and the reason is returned.
func openCacheDir(
	plane *bootstrap.ControlPlane, rcfg *manifestreader.Config, deps *Deps, logger *slog.Logger,
) (*statedir.Store, manifestreader.Hooks, string) {
	if plane.CacheDir == "" {
		return nil, manifestreader.Hooks{}, ""
	}

	return statedir.OpenOrDisable(statedir.Config{
		FS:               deps.StateFS,
		Logger:           logger,
		Dir:              plane.CacheDir,
		MaxObjects:       rcfg.MaxObjects,
		MaxManifestBytes: rcfg.MaxManifestBytes,
		MaxObjectBytes:   rcfg.MaxObjectBytes,
		MaxBytes:         rcfg.MaxTotalBytes,
	})
}

// checkPolling checks the polling settings against the bounds of the reader, so that the error names the setting.
func checkPolling(rcfg *manifestreader.Config) error {
	if rcfg.PollInterval != 0 && rcfg.PollInterval < manifestreader.MinPollInterval {
		return &BuildError{Path: "controlPlane.manifest.pollInterval", Err: manifestreader.ErrInvalidConfig}
	}

	if rcfg.JitterFraction < 0 || rcfg.JitterFraction >= manifestreader.MaxJitterFraction {
		return &BuildError{Path: "controlPlane.manifest.jitter", Err: manifestreader.ErrInvalidConfig}
	}

	return nil
}

// tunedReaderConfig is the configuration of the reader, as the dependencies of the core adjust it.
func tunedReaderConfig(cfg *bootstrap.Config, deps *Deps) *manifestreader.Config {
	var rcfg *manifestreader.Config
	if cfg.FlagSets != nil {
		rcfg = directReaderConfig(cfg.ControlPlane)
	} else {
		rcfg = readerConfig(cfg.ControlPlane)
	}

	if deps.TuneReader != nil {
		deps.TuneReader(rcfg)
	}

	return rcfg
}

// readerOptions are the options of the manifest reader: the logger, the hooks of the cache directory, the stores of the
// connections, the signature verification when it is required, and the scheduler and the jitter source when the
// dependencies give them.
func (c *Core) readerOptions(
	plane *bootstrap.ControlPlane, stores map[string]manifestreader.ObjectStore, hooks manifestreader.Hooks, deps *Deps,
) ([]manifestreader.Option, error) {
	sigOpts, err := signatureOptions(plane, deps.Secrets)
	if err != nil {
		return nil, err
	}

	opts := []manifestreader.Option{
		manifestreader.WithLogger(c.log), manifestreader.WithHooks(hooks), manifestreader.WithObjectStores(stores),
	}
	opts = append(opts, sigOpts...)

	if deps.Scheduler != nil {
		opts = append(opts, manifestreader.WithScheduler(deps.Scheduler))
	}

	// the reader and the poll of the segments draw from one source, from two goroutines: it is serialized once
	if c.jitter != nil {
		opts = append(opts, manifestreader.WithJitter(c.jitter))
	}

	return opts, nil
}

// signatureOptions is the option that turns the verification of the manifest signature on, and none when it is off.
// A public key file is read here, at start, so an unreadable or wrong key stops the relay with the path of the key.
func signatureOptions(plane *bootstrap.ControlPlane, opts bootstrap.LoadOptions) ([]manifestreader.Option, error) {
	sigs := plane.Manifest.Signatures
	if sigs == nil || !sigs.Required {
		return nil, nil
	}

	keys := make([]manifestsig.PublicKey, 0, len(sigs.Keys))

	for i := range sigs.Keys {
		path := fmt.Sprintf("controlPlane.manifest.signatures.keys[%d]", i)
		text := []byte(sigs.Keys[i].PublicKey)

		if sigs.Keys[i].PublicKeyFile != "" {
			if opts.ReadFile == nil {
				return nil, &BuildError{Path: path + ".publicKeyFile", Err: bootstrap.ErrNoReader}
			}

			data, err := opts.ReadFile(sigs.Keys[i].PublicKeyFile)
			if err != nil {
				return nil, &BuildError{Path: path + ".publicKeyFile", Err: err}
			}

			text = data
		}

		key, err := manifestsig.ParsePublicKey(text)
		if err != nil {
			return nil, &BuildError{Path: path, Err: err}
		}

		keys = append(keys, manifestsig.PublicKey{ID: sigs.Keys[i].ID, Key: key})
	}

	verifier, err := manifestsig.NewVerifier(keys...)
	if err != nil {
		return nil, &BuildError{Path: "controlPlane.manifest.signatures.keys", Err: err}
	}

	return []manifestreader.Option{manifestreader.WithSignatureVerifier(verifier)}, nil
}
