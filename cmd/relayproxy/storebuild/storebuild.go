// Package storebuild builds the object store of a connection from its bootstrap setting: it resolves the secrets, reads
// the CA bundle and hands the setting to the store of the connection kind. It builds the stores of the
// connections of type googleStorage and azureBlobStorage (flag sources) and http (no flag source yet); the bootstrap
// package holds the setting and its rules and names no store.
package storebuild

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// duration is the time of an optional duration setting, zero when it is not set.
func duration(d *bootstrap.Duration) time.Duration {
	if d == nil {
		return 0
	}

	return time.Duration(*d)
}

// HTTPConfig turns the connection into the setting of the store, with its secrets resolved and the CA bundle
// read. The error names the setting, never a value.
func HTTPConfig(conn *bootstrap.HTTPConnection, opts bootstrap.LoadOptions) (*httpstore.Config, error) {
	cfg := &httpstore.Config{
		BaseURL: conn.URL, AllowCleartext: conn.AllowCleartext, MaxRedirects: -1,
		Headers: make(map[string]string, len(conn.Headers)),
	}

	for _, name := range slices.Sorted(maps.Keys(conn.Headers)) {
		value, err := conn.Headers[name].Resolve(opts)
		if err != nil {
			return nil, fmt.Errorf("headers.%s: %w", name, err)
		}

		cfg.Headers[name] = value.Reveal()
	}

	if conn.MaxRedirects != nil {
		cfg.MaxRedirects = *conn.MaxRedirects
	}

	if t := conn.Timeouts; t != nil {
		cfg.ConnectTimeout = duration(t.Connect)
		cfg.HeaderTimeout = duration(t.ResponseHeader)
		cfg.RequestTimeout = duration(t.Request)
	}

	if conn.TLS == nil {
		return cfg, nil
	}

	if conn.TLS.MinVersion == bootstrap.TLSVersion13 {
		cfg.MinTLSVersion = tls.VersionTLS13
	}

	if conn.TLS.CABundleFile != "" {
		if opts.ReadFile == nil {
			return nil, fmt.Errorf("tls.caBundleFile: %w", bootstrap.ErrNoReader)
		}

		pem, err := opts.ReadFile(conn.TLS.CABundleFile)
		if err != nil {
			return nil, fmt.Errorf("tls.caBundleFile: %w", err)
		}

		// a file that is named must hold certificates: the store treats no bytes as no bundle, which would fall back
		// to the system roots and fail at the first connection instead
		if len(bytes.TrimSpace(pem)) == 0 {
			return nil, fmt.Errorf("tls.caBundleFile: %w", objectstore.ErrInvalidConfig)
		}

		cfg.CABundlePEM = pem
	}

	return cfg, nil
}

// HTTP builds the store of an http connection. With the providers enabled its requests are traced (see
// [httpstore.Config.Tracing]).
func HTTP(
	conn *bootstrap.HTTPConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
) (*httpstore.Store, error) {
	cfg, err := HTTPConfig(conn, opts)
	if err != nil {
		return nil, err
	}

	cfg.Tracing = providers

	store, err := httpstore.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("http store: %w", err)
	}

	return store, nil
}

// resolveCredential reads an optional secret. A secret that is set must not resolve to nothing: an empty file would
// otherwise fall back to the ambient credentials without a word.
func resolveCredential(secret bootstrap.Secret, opts bootstrap.LoadOptions) (storekit.Secret, error) {
	if !secret.IsSet() {
		return storekit.Secret{}, nil
	}

	value, err := secret.Resolve(opts)
	if err != nil {
		return storekit.Secret{}, fmt.Errorf("%w", err)
	}

	if strings.TrimSpace(value.Reveal()) == "" {
		return storekit.Secret{}, fmt.Errorf("%w: the value is empty", bootstrap.ErrSecretUnresolved)
	}

	return storekit.NewSecret(value.Reveal()), nil
}

// GCS builds the store of a googleStorage connection. ctx is used for the lookup of ambient credentials.
func GCS(
	ctx context.Context,
	conn *bootstrap.GoogleStorageConnection,
	opts bootstrap.LoadOptions,
	providers tracing.Providers,
) (*gcsstore.Store, error) {
	creds, err := resolveCredential(conn.CredentialsJSON, opts)
	if err != nil {
		return nil, fmt.Errorf("credentialsJson: %w", err)
	}

	store, err := gcsstore.New(ctx, &gcsstore.Config{
		Bucket: conn.Bucket, Prefix: conn.Prefix, Endpoint: conn.Endpoint, CredentialsJSON: creds,
		RequestTimeout: cloudRequestTimeout(conn.Timeouts), Tracing: providers,
	})
	if err != nil {
		return nil, fmt.Errorf("googleStorage store: %w", err)
	}

	return store, nil
}

// Azure builds the store of an azureBlobStorage connection.
func Azure(
	conn *bootstrap.AzureBlobStorageConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
) (*azurestore.Store, error) {
	key, err := resolveCredential(conn.AccountKey, opts)
	if err != nil {
		return nil, fmt.Errorf("accountKey: %w", err)
	}

	store, err := azurestore.New(&azurestore.Config{
		AccountName: conn.AccountName, Container: conn.Container, Prefix: conn.Prefix, Endpoint: conn.Endpoint,
		AccountKey: key, RequestTimeout: cloudRequestTimeout(conn.Timeouts), Tracing: providers,
	})
	if err != nil {
		return nil, fmt.Errorf("azureBlobStorage store: %w", err)
	}

	return store, nil
}

func cloudRequestTimeout(t *bootstrap.CloudTimeouts) time.Duration {
	if t == nil {
		return 0
	}

	return duration(t.Request)
}
