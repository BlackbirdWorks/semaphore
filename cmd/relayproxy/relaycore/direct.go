package relaycore

import (
	"errors"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// directRequestTimeout bounds one round of the direct way: a round lists and reads many objects (the first round of a
// large source reads every one), while the reader bounds a request of the published way.
const directRequestTimeout = 5 * time.Minute

// directMetricsConnection is the label of the connection in the metrics of the reader in the direct way.
const directMetricsConnection = "direct"

// ErrModeChange is returned by [Core.Reload] for a file that switches between the direct and the published way.
var ErrModeChange = errors.New("switching between flagSets.sources and controlPlane.manifest needs a restart")

// specOf is the direct source of the bootstrap file.
func specOf(cfg *bootstrap.Config) directsource.Spec {
	var spec directsource.Spec

	for _, src := range cfg.FlagSets.Sources {
		spec.Sources = append(spec.Sources, directsource.SourceSpec{Connection: src.Connection, Prefix: src.Prefix})
	}

	return spec
}

// directReaderConfig is the configuration of the manifest reader for the direct way.
func directReaderConfig(plane *bootstrap.ControlPlane) *manifestreader.Config {
	direct := &plane.Direct
	rcfg := &manifestreader.Config{
		ManifestKey:        directsource.ManifestKey,
		Connection:         directsource.VirtualConnection,
		Channel:            directsource.Channel,
		RequestTimeout:     directRequestTimeout,
		DisableFetchSpread: true,
	}

	if direct.PollInterval != nil {
		rcfg.PollInterval = time.Duration(*direct.PollInterval)
	}

	if direct.MaxObjects != nil {
		rcfg.MaxObjects = *direct.MaxObjects
	}

	if direct.Jitter != nil {
		rcfg.JitterFraction = *direct.Jitter
		rcfg.DisableJitter = *direct.Jitter == 0
	}

	return rcfg
}

// newDirect builds the source of the direct way and the stores the reader needs: the stores of the connections answer
// from what a round read, and the virtual connection is the source itself.
func (c *Core) newDirect(
	cfg *bootstrap.Config, rcfg *manifestreader.Config, stores map[string]manifestreader.ObjectStore,
	listers map[string]manifestreader.Lister,
) (map[string]manifestreader.ObjectStore, error) {
	var direct bootstrap.Direct
	if cfg.ControlPlane != nil {
		direct = cfg.ControlPlane.Direct
	}

	backends := make(map[string]directsource.Backend, len(stores))

	for name, store := range stores {
		backends[name] = directsource.Backend{
			Store: store, Lister: listers[name], ReadTwice: cfg.Connections[name].File != nil,
		}
	}

	source, err := directsource.New(&directsource.Config{
		Backends: backends, Spec: specOf(cfg), Logger: c.log, MaxObjects: rcfg.MaxObjects,
		MaxObjectBytes: rcfg.MaxObjectBytes, MaxTotalBytes: rcfg.MaxTotalBytes,
		ClaimGrace: claimGrace(&direct),
	})
	if err != nil {
		return nil, &BuildError{Path: "flagSets.sources", Err: err}
	}

	c.direct = source
	wrapped := make(map[string]manifestreader.ObjectStore, len(stores)+1)

	for name, store := range stores {
		wrapped[name] = source.Wrap(name, store)
	}

	wrapped[directsource.VirtualConnection] = source

	return wrapped, nil
}

// seedingRestore makes the source know the generation and content checksum of the state that was restored.
func seedingRestore(
	restore func() (*manifestreader.Restored, error),
	source *directsource.Source,
) func() (*manifestreader.Restored, error) {
	if restore == nil {
		return nil
	}

	return func() (*manifestreader.Restored, error) {
		restored, err := restore()
		if err != nil || restored == nil {
			return restored, err
		}

		source.Seed(&directsource.Restored{ETag: restored.ETag, Manifest: restored.Manifest, Objects: restored.Objects})

		return restored, nil
	}
}

// reloadDirect applies the sources of a reloaded bootstrap file. A file that names a connection the process does not
// have is refused as a whole, and the running sources stay.
func (c *Core) reloadDirect(cfg *bootstrap.Config) error {
	if cfg.FlagSets == nil {
		return &BuildError{Path: "flagSets", Err: ErrModeChange}
	}

	spec := specOf(cfg)

	err := c.direct.SetSpec(&spec)
	if err != nil {
		return &BuildError{Path: "flagSets.sources", Err: err}
	}

	c.reader.Nudge("")

	return nil
}

// claimGrace is how long the direct way holds a released name or API key for its file.
func claimGrace(direct *bootstrap.Direct) time.Duration {
	if direct.ClaimGrace == nil {
		return 0
	}

	return time.Duration(*direct.ClaimGrace)
}
