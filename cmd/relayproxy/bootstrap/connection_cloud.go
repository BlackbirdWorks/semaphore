package bootstrap

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// CloudTimeouts are the timeouts of a googleStorage or azureBlobStorage connection.
type CloudTimeouts struct {
	// Request bounds one Get from the request to the last byte of the body. Defaults to 30s, at most 10m.
	Request *Duration `json:"request,omitempty" yaml:"request,omitempty"`
}

// CloudConnection is the member of a [Connection] of type googleStorage or azureBlobStorage: exactly one of the two is
// set. They share one pointer so that Connection, which is passed by value, stays small.
type CloudConnection struct {
	Google *GoogleStorageConnection
	Azure  *AzureBlobStorageConnection
}

// GoogleStorage returns the googleStorage member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) GoogleStorage() *GoogleStorageConnection {
	if c == nil {
		return nil
	}

	return c.Google
}

// AzureBlobStorage returns the azureBlobStorage member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) AzureBlobStorage() *AzureBlobStorageConnection {
	if c == nil {
		return nil
	}

	return c.Azure
}

// GoogleStorageConnection is a connection of type googleStorage: the objects of the control plane are objects of one
// Google Cloud Storage bucket, read with generation preconditions.
type GoogleStorageConnection struct {
	Timeouts *CloudTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`
	Type     string         `json:"type"               jsonschema:"enum=googleStorage" yaml:"type"`
	Bucket   string         `json:"bucket,omitempty"   yaml:"bucket,omitempty"`
	// Prefix is put before every key, with a slash between. Empty means none.
	Prefix string `json:"prefix,omitempty" yaml:"prefix,omitempty"`
	// MaxRequestsPerSecond caps the requests the relay makes through this connection, whatever asks for them. A request
	// over the cap is not made and is retried at the next poll. Unset or 0 means no cap.
	MaxRequestsPerSecond *int `json:"maxRequestsPerSecond,omitempty" jsonschema:"minimum=0" yaml:"maxRequestsPerSecond,omitempty"`
	// Endpoint overrides the JSON API address, for an emulator: https, or http for a loopback host.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// CredentialsJSON is the key file of a service account, as a secret reference. Without it the ambient credentials
	// of the environment are used (application default credentials), or none when endpoint is set.
	CredentialsJSON Secret `json:"credentialsJson,omitzero" yaml:"credentialsJson,omitempty"`
}

// AzureBlobStorageConnection is a connection of type azureBlobStorage: the objects of the control plane are blobs of
// one container, read with If-None-Match.
type AzureBlobStorageConnection struct {
	Timeouts    *CloudTimeouts `json:"timeouts,omitempty"    yaml:"timeouts,omitempty"`
	Type        string         `json:"type"                  jsonschema:"enum=azureBlobStorage" yaml:"type"`
	AccountName string         `json:"accountName,omitempty" yaml:"accountName,omitempty"`
	Container   string         `json:"container,omitempty"   yaml:"container,omitempty"`
	// Prefix is put before every key, with a slash between. Empty means none.
	Prefix string `json:"prefix,omitempty" yaml:"prefix,omitempty"`
	// MaxRequestsPerSecond caps the requests the relay makes through this connection, whatever asks for them. A request
	// over the cap is not made and is retried at the next poll. Unset or 0 means no cap.
	MaxRequestsPerSecond *int `json:"maxRequestsPerSecond,omitempty" jsonschema:"minimum=0" yaml:"maxRequestsPerSecond,omitempty"`
	// Endpoint overrides the address of the blob service, for an emulator or a private endpoint: https, or http for a
	// loopback host. Default https://<accountName>.blob.core.windows.net.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// AccountKey is the shared key of the account, as a secret reference. Without it the default Azure credential chain
	// of the environment is used.
	AccountKey Secret `json:"accountKey,omitzero" yaml:"accountKey,omitempty"`
}

// cloudPrefix is the prefix of the connection, whichever its type.
func cloudPrefix(c *CloudConnection) string {
	switch {
	case c.GoogleStorage() != nil:
		return c.Google.Prefix
	case c.AzureBlobStorage() != nil:
		return c.Azure.Prefix
	}

	return ""
}

func (t *CloudTimeouts) applyDefaults() *CloudTimeouts {
	if t == nil {
		t = &CloudTimeouts{}
	}

	t.Request = orDefault(t.Request, Duration(manifestreader.DefaultCloudRequestTimeout))

	return t
}

func (g *GoogleStorageConnection) applyDefaults() { g.Timeouts = g.Timeouts.applyDefaults() }

func (a *AzureBlobStorageConnection) applyDefaults() { a.Timeouts = a.Timeouts.applyDefaults() }

// validateCloud checks the settings the two connection types share.
func validateCloud(val *validator, path, prefix, endpoint string, timeouts *CloudTimeouts, key Secret, keyName string) {
	if !manifestreader.ValidCloudPrefix(prefix) {
		val.failf(path+".prefix", ErrInvalidValue, "expected a clean relative path")
	}

	if endpoint != "" {
		err := manifestreader.ValidCloudEndpoint(endpoint)
		if err != nil {
			// the message names the rule, never the URL
			val.failf(path+".endpoint", ErrInvalidValue, "%s",
				strings.TrimPrefix(err.Error(), manifestreader.ErrInvalidConfig.Error()+": "))
		}
	}

	if timeouts != nil && timeouts.Request != nil &&
		time.Duration(*timeouts.Request) > manifestreader.MaxCloudRequestTimeout {
		val.failf(
			path+".timeouts.request",
			ErrInvalidValue,
			"expected at most %s",
			manifestreader.MaxCloudRequestTimeout,
		)
	}

	val.secret(path+"."+keyName, key)
}

func (g *GoogleStorageConnection) validate(val *validator, path string) {
	val.require(path+".bucket", strings.TrimSpace(g.Bucket) != "", "")
	validateCloud(val, path, g.Prefix, g.Endpoint, g.Timeouts, g.CredentialsJSON, "credentialsJson")
}

func (a *AzureBlobStorageConnection) validate(val *validator, path string) {
	val.require(path+".accountName", strings.TrimSpace(a.AccountName) != "", "")
	val.require(path+".container", strings.TrimSpace(a.Container) != "", "")
	validateCloud(val, path, a.Prefix, a.Endpoint, a.Timeouts, a.AccountKey, "accountKey")
}

// resolveCredential reads an optional secret. A secret that is set must not resolve to nothing: an empty file would
// otherwise fall back to the ambient credentials without a word.
func resolveCredential(secret Secret, opts LoadOptions) (manifestreader.Secret, error) {
	if !secret.IsSet() {
		return manifestreader.Secret{}, nil
	}

	value, err := secret.Resolve(opts)
	if err != nil {
		return manifestreader.Secret{}, err
	}

	if strings.TrimSpace(value.Reveal()) == "" {
		return manifestreader.Secret{}, fmt.Errorf("%w: the value is empty", ErrSecretUnresolved)
	}

	return manifestreader.NewSecret(value.Reveal()), nil
}

// NewGCSStore builds the store of a googleStorage connection. ctx is used for the lookup of ambient credentials.
func NewGCSStore(
	ctx context.Context,
	conn *GoogleStorageConnection,
	opts LoadOptions,
) (*manifestreader.GCSStore, error) {
	creds, err := resolveCredential(conn.CredentialsJSON, opts)
	if err != nil {
		return nil, fmt.Errorf("credentialsJson: %w", err)
	}

	store, err := manifestreader.NewGCSStore(ctx, &manifestreader.GCSStoreConfig{
		Bucket: conn.Bucket, Prefix: conn.Prefix, Endpoint: conn.Endpoint, CredentialsJSON: creds,
		RequestTimeout: cloudRequestTimeout(conn.Timeouts),
	})
	if err != nil {
		return nil, fmt.Errorf("googleStorage store: %w", err)
	}

	return store, nil
}

// NewAzureBlobStore builds the store of an azureBlobStorage connection.
func NewAzureBlobStore(conn *AzureBlobStorageConnection, opts LoadOptions) (*manifestreader.AzureBlobStore, error) {
	key, err := resolveCredential(conn.AccountKey, opts)
	if err != nil {
		return nil, fmt.Errorf("accountKey: %w", err)
	}

	store, err := manifestreader.NewAzureBlobStore(&manifestreader.AzureBlobStoreConfig{
		AccountName: conn.AccountName, Container: conn.Container, Prefix: conn.Prefix, Endpoint: conn.Endpoint,
		AccountKey: key, RequestTimeout: cloudRequestTimeout(conn.Timeouts),
	})
	if err != nil {
		return nil, fmt.Errorf("azureBlobStorage store: %w", err)
	}

	return store, nil
}

func cloudRequestTimeout(t *CloudTimeouts) time.Duration {
	if t == nil {
		return 0
	}

	return specDuration(t.Request)
}
