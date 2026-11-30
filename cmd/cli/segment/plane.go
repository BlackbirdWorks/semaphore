package segment

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

var (
	// ErrNoSegmentsFile is returned when --segments is not given: the definitions of the segments are in a file.
	ErrNoSegmentsFile = errors.New("give --segments, the file that holds the segments definitions")
	// ErrNoStore is returned for a connection that cannot hold objects.
	ErrNoStore = errors.New(
		"the connection holds no objects (it must be s3, file, http, googleStorage or azureBlobStorage)",
	)
)

// objectStores builds the store of each s3, file, http, googleStorage and azureBlobStorage connection of the
// bootstrap file. The S3 clients come from the one connection factory of the relay.
func objectStores(
	ctx context.Context, cfg *bootstrap.Config, secrets bootstrap.LoadOptions, deps *Deps,
) (map[string]manifestreader.ObjectStore, error) {
	factory := connection.New(deps.ConnectionOptions...)
	stores := map[string]manifestreader.ObjectStore{}

	for _, name := range slices.Sorted(maps.Keys(cfg.Connections)) {
		conn := cfg.Connections[name]

		switch {
		case conn.S3 != nil:
			spec, err := bootstrap.S3Spec(conn.S3, secrets)
			if err == nil {
				err = factory.Set(name, spec)
			}

			if err != nil {
				return nil, fmt.Errorf("connections.%s: %w", name, err)
			}

			stores[name] = manifestreader.NewS3Store(factory, name, conn.S3.Bucket)
		case conn.File != nil:
			store, err := manifestreader.NewFileStore(conn.File.Path)
			if err != nil {
				return nil, fmt.Errorf("connections.%s.path: %w", name, err)
			}

			stores[name] = store
		case conn.HTTP != nil:
			store, err := bootstrap.NewHTTPStore(conn.HTTP, secrets)
			if err != nil {
				return nil, fmt.Errorf("connections.%s: %w", name, err)
			}

			stores[name] = store
		case conn.Cloud != nil:
			err := addCloudStore(ctx, stores, name, conn.Cloud, secrets)
			if err != nil {
				return nil, err
			}
		}
	}

	return stores, nil
}

// closeStores releases the clients and the idle connections of the stores that hold them.
func closeStores(stores map[string]manifestreader.ObjectStore) {
	for _, store := range stores {
		_ = store.Close()

		store.CloseIdleConnections()
	}
}

// addCloudStore builds the store of a googleStorage or azureBlobStorage connection.
func addCloudStore(
	ctx context.Context, stores map[string]manifestreader.ObjectStore, name string, conn *bootstrap.CloudConnection,
	secrets bootstrap.LoadOptions,
) error {
	if conn.GoogleStorage() != nil {
		store, err := bootstrap.NewGCSStore(ctx, conn.Google, secrets)
		if err != nil {
			return fmt.Errorf("connections.%s: %w", name, err)
		}

		stores[name] = store

		return nil
	}

	store, err := bootstrap.NewAzureBlobStore(conn.Azure, secrets)
	if err != nil {
		return fmt.Errorf("connections.%s: %w", name, err)
	}

	stores[name] = store

	return nil
}
