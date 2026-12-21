// Package storebuild builds the object store of a connection from its bootstrap setting: it resolves the secrets, reads
// the CA bundle and hands the setting to the store of the connection kind. It builds the stores of the connections of
// type googleStorage, azureBlobStorage, kubernetesConfigMap, redis, valkey, mongodb, postgresql, http, github, gitlab
// and bitbucket (flag sources); the bootstrap package holds the setting and its rules and names no store.
package storebuild

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// mongoTLS is the TLS setting of a mongodb connection.
type mongoTLS struct {
	caBundle []byte
	minTLS   uint16
	insecure bool
}

// Option changes the setting of the store of a connection after it was made from the bootstrap file.
type Option func(*httpstore.Config)

// apiSetting is what the connections of the API kinds (github, gitlab, bitbucket) take from their timeouts and TLS
// setting.
type apiSetting struct {
	caBundle                 []byte
	connect, header, request time.Duration
	minTLS                   uint16
}

// MongoOption changes the configuration of a MongoDB store when built by [MongoDB].
type MongoOption func(*mongostore.Config)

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
		BaseURL: conn.URL, AllowCleartext: conn.AllowCleartext, MaxRedirects: -1, Client: conn.Client,
		Headers: make(map[string]string, len(conn.Headers)),
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		DialContext:      nil,
		RoundTripper:     nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		CABundlePEM:      nil,
		ConnectTimeout:   0,
		HeaderTimeout:    0,
		RequestTimeout:   0,
		MaxRetryAfter:    0,
		MinTLSVersion:    0,
		RateLimitHeaders: false,
		KeyAsSegment:     false,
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

	var err error

	if t := conn.Timeouts; t != nil {
		cfg.ConnectTimeout = duration(t.Connect)
		cfg.HeaderTimeout = duration(t.ResponseHeader)
		cfg.RequestTimeout = duration(t.Request)
	}

	cfg.MinTLSVersion, cfg.CABundlePEM, err = tlsSetting(conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

// tlsSetting is the lowest TLS version (zero for the default) and the CA bundle (nil for none) of the TLS setting of
// a connection.
func tlsSetting(tlsCfg *bootstrap.HTTPTLS, opts bootstrap.LoadOptions) (uint16, []byte, error) {
	if tlsCfg == nil {
		return 0, nil, nil
	}

	var minVersion uint16
	if tlsCfg.MinVersion == bootstrap.TLSVersion13 {
		minVersion = tls.VersionTLS13
	}

	if tlsCfg.CABundleFile == "" {
		return minVersion, nil, nil
	}

	if opts.ReadFile == nil {
		return 0, nil, fmt.Errorf("tls.caBundleFile: %w", bootstrap.ErrNoReader)
	}

	pem, err := opts.ReadFile(tlsCfg.CABundleFile)
	if err != nil {
		return 0, nil, fmt.Errorf("tls.caBundleFile: %w", err)
	}

	// a file that is named must hold certificates: the store treats no bytes as no bundle, which would fall back
	// to the system roots and fail at the first connection instead
	if len(bytes.TrimSpace(pem)) == 0 {
		return 0, nil, fmt.Errorf("tls.caBundleFile: %w", objectstore.ErrInvalidConfig)
	}

	return minVersion, pem, nil
}

// mongoTLSSetting is [tlsSetting] of a mongodb connection, and its option that turns the check of the server
// certificate off.
func mongoTLSSetting(tlsCfg *bootstrap.MongoDBTLS, opts bootstrap.LoadOptions) (mongoTLS, error) {
	if tlsCfg == nil {
		return mongoTLS{}, nil
	}

	minVersion, pem, err := tlsSetting(&tlsCfg.HTTPTLS, opts)

	return mongoTLS{minTLS: minVersion, caBundle: pem, insecure: tlsCfg.InsecureSkipVerify}, err
}

// WithRoundTripper makes the stores of the http, github, gitlab, bitbucket, googleStorage, azureBlobStorage and
// kubernetesConfigMap connections send their requests through rt instead of their own transport. It is for tests: the
// TLS, client and dial settings of the connection do not apply to rt. The tracing wrapper stays around it. A nil rt
// changes nothing.
func WithRoundTripper(rt http.RoundTripper) Option {
	return func(cfg *httpstore.Config) {
		if rt != nil {
			cfg.RoundTripper = rt
		}
	}
}

// HTTP builds the store of an http connection. With the providers enabled its requests are traced (see
// [httpstore.Config.Tracing]).
func HTTP(
	conn *bootstrap.HTTPConnection, opts bootstrap.LoadOptions, providers tracing.Providers, over ...Option,
) (*httpstore.Store, error) {
	cfg, err := HTTPConfig(conn, opts)
	if err != nil {
		return nil, err
	}

	cfg.Tracing = providers

	for _, apply := range over {
		apply(cfg)
	}

	store, err := httpstore.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("http store: %w", err)
	}

	return store, nil
}

func apiSettingOf(
	timeouts *bootstrap.HTTPTimeouts,
	tlsCfg *bootstrap.HTTPTLS,
	opts bootstrap.LoadOptions,
) (apiSetting, error) {
	var set apiSetting

	if timeouts != nil {
		set.connect, set.header, set.request = duration(timeouts.Connect), duration(timeouts.ResponseHeader),
			duration(timeouts.Request)
	}

	var err error

	set.minTLS, set.caBundle, err = tlsSetting(tlsCfg, opts)

	return set, err
}

// apiLogin resolves the token of an API connection (name is the key of the setting, for the error) and reads its
// timeouts and TLS setting.
func apiLogin(
	name string,
	token bootstrap.Secret,
	timeouts *bootstrap.HTTPTimeouts,
	tlsCfg *bootstrap.HTTPTLS,
	opts bootstrap.LoadOptions,
) (storekit.Secret, apiSetting, error) {
	secret, err := resolveCredential(token, opts)
	if err != nil {
		return storekit.Secret{}, apiSetting{}, fmt.Errorf("%s: %w", name, err)
	}

	set, err := apiSettingOf(timeouts, tlsCfg, opts)

	return secret, set, err
}

// openAPIStore is the store of the settings of an API kind with the client section of its connection; kind names it in
// an error.
func openAPIStore(
	kind string, settings *httpstore.Config, client map[string]any, err error, over []Option,
) (*httpstore.Store, error) {
	if err != nil {
		return nil, fmt.Errorf("%s store: %w", kind, err)
	}

	settings.Client = client

	for _, apply := range over {
		apply(settings)
	}

	store, err := httpstore.New(settings)
	if err != nil {
		return nil, fmt.Errorf("%s store: %w", kind, err)
	}

	return store, nil
}

// Repository builds the store of a github, gitlab or bitbucket connection (see [GitHub], [GitLab] and [Bitbucket]).
func Repository(
	conn *bootstrap.CloudConnection, opts bootstrap.LoadOptions, providers tracing.Providers, now func() time.Time,
	over ...Option,
) (*httpstore.Store, error) {
	switch {
	case conn.GitLab != nil:
		return GitLab(conn.GitLab, opts, providers, now, over...)
	case conn.Bitbucket != nil:
		return Bitbucket(conn.Bitbucket, opts, providers, now, over...)
	}

	return GitHub(conn.GitHub, opts, providers, now, over...)
}

// GitHub builds the store of a github connection. With the providers enabled its requests are traced. now is the clock
// of the wait after a rate limit answer; nil means the clock of the module.
func GitHub(
	conn *bootstrap.GitHubConnection, opts bootstrap.LoadOptions, providers tracing.Providers, now func() time.Time,
	over ...Option,
) (*httpstore.Store, error) {
	token, err := resolveCredential(conn.GithubToken, opts)
	if err != nil {
		return nil, fmt.Errorf("githubToken: %w", err)
	}

	appKey, err := resolveCredential(conn.AppPrivateKey, opts)
	if err != nil {
		return nil, fmt.Errorf("appPrivateKey: %w", err)
	}

	set, err := apiSettingOf(conn.Timeouts, conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	settings, err := (&httpstore.GitHubConfig{
		AppID: conn.AppID, InstallationID: conn.InstallationID, AppPrivateKey: appKey,
		Tracing: providers, Token: token, RepositorySlug: conn.RepositorySlug, Branch: conn.Branch,
		Endpoint: conn.Endpoint, Now: now, ConnectTimeout: set.connect, HeaderTimeout: set.header,
		RequestTimeout: set.request, MinTLSVersion: set.minTLS, CABundlePEM: set.caBundle,
	}).StoreConfig()

	return openAPIStore("github", settings, conn.Client, err, over)
}

// GitLab builds the store of a gitlab connection. With the providers enabled its requests are traced. now is the clock
// of the wait after a rate limit answer; nil means the clock of the module.
func GitLab(
	conn *bootstrap.GitLabConnection, opts bootstrap.LoadOptions, providers tracing.Providers, now func() time.Time,
	over ...Option,
) (*httpstore.Store, error) {
	token, set, err := apiLogin("gitlabToken", conn.GitlabToken, conn.Timeouts, conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	settings, err := (&httpstore.GitLabConfig{
		Tracing: providers, Token: token, RepositorySlug: conn.RepositorySlug, Branch: conn.Branch,
		Endpoint: conn.Endpoint, Now: now, ConnectTimeout: set.connect, HeaderTimeout: set.header,
		RequestTimeout: set.request, MinTLSVersion: set.minTLS, CABundlePEM: set.caBundle,
	}).StoreConfig()

	return openAPIStore("gitlab", settings, conn.Client, err, over)
}

// Bitbucket builds the store of a bitbucket connection. With the providers enabled its requests are traced. now is the
// clock of the wait after a rate limit answer; nil means the clock of the module.
func Bitbucket(
	conn *bootstrap.BitbucketConnection, opts bootstrap.LoadOptions, providers tracing.Providers, now func() time.Time,
	over ...Option,
) (*httpstore.Store, error) {
	token, set, err := apiLogin("bitbucketToken", conn.BitbucketToken, conn.Timeouts, conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	settings, err := (&httpstore.BitbucketConfig{
		Tracing: providers, Token: token, RepositorySlug: conn.RepositorySlug, Branch: conn.Branch,
		Endpoint: conn.Endpoint, Now: now, ConnectTimeout: set.connect, HeaderTimeout: set.header,
		RequestTimeout: set.request, MinTLSVersion: set.minTLS, CABundlePEM: set.caBundle,
	}).StoreConfig()

	return openAPIStore("bitbucket", settings, conn.Client, err, over)
}

// resolveCredential reads an optional secret. A secret that is set must not resolve to nothing: an empty file would
// otherwise fall back to the ambient credentials without a word.
func resolveCredential(secret bootstrap.Secret, opts bootstrap.LoadOptions) (storekit.Secret, error) {
	if !secret.IsSet() {
		return storekit.Secret{}, nil
	}

	value, err := secret.Resolve(opts)
	if err != nil {
		return storekit.Secret{}, fmt.Errorf("resolve secret: %w", err)
	}

	if strings.TrimSpace(value.Reveal()) == "" {
		return storekit.Secret{}, fmt.Errorf("%w: the value is empty", bootstrap.ErrSecretUnresolved)
	}

	return storekit.NewSecret(value.Reveal()), nil
}

// GCS builds the store of a googleStorage connection. ctx is used for the lookup of ambient credentials. getenv is
// an environment that the check of the store at the start reads (STORAGE_EMULATOR_HOST, the universe domain) in
// addition to the variables of the process, which the storage library reads whatever getenv is; nil is the process
// only.
func GCS(
	ctx context.Context,
	conn *bootstrap.GoogleStorageConnection,
	opts bootstrap.LoadOptions,
	providers tracing.Providers,
	getenv func(string) string,
	over ...Option,
) (*gcsstore.Store, error) {
	creds, err := resolveCredential(conn.CredentialsJSON, opts)
	if err != nil {
		return nil, fmt.Errorf("credentialsJson: %w", err)
	}

	var httpCfg httpstore.Config
	for _, apply := range over {
		apply(&httpCfg)
	}

	store, err := gcsstore.New(ctx, &gcsstore.Config{
		Bucket: conn.Bucket, Prefix: conn.Prefix, Endpoint: conn.Endpoint, CredentialsJSON: creds,
		RequestTimeout: cloudRequestTimeout(conn.Timeouts), Tracing: providers, Client: conn.Client,
		RoundTripper: httpCfg.RoundTripper,
	}, gcsstore.WithGetenv(getenv))
	if err != nil {
		return nil, fmt.Errorf("googleStorage store: %w", err)
	}

	return store, nil
}

// Azure builds the store of an azureBlobStorage connection.
func Azure(
	conn *bootstrap.AzureBlobStorageConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
	over ...Option,
) (*azurestore.Store, error) {
	key, err := resolveCredential(conn.AccountKey, opts)
	if err != nil {
		return nil, fmt.Errorf("accountKey: %w", err)
	}

	var httpCfg httpstore.Config
	for _, apply := range over {
		apply(&httpCfg)
	}

	store, err := azurestore.New(&azurestore.Config{
		AccountName: conn.AccountName, Container: conn.Container, Prefix: conn.Prefix, Endpoint: conn.Endpoint,
		AccountKey: key, RequestTimeout: cloudRequestTimeout(conn.Timeouts), Tracing: providers, Client: conn.Client,
		RoundTripper: httpCfg.RoundTripper,
	})
	if err != nil {
		return nil, fmt.Errorf("azureBlobStorage store: %w", err)
	}

	return store, nil
}

// Redis builds the store of a redis connection: the client of the segment store (same address, credentials, TLS and
// timeouts, see [redisdial.NewClient]) behind the object store. With the providers enabled its commands are traced. The
// client sends nothing until the first read.
func Redis(
	conn *bootstrap.RedisConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
) (*redisstore.Store, error) {
	client, err := redisdial.NewClient(conn, opts, providers)
	if err != nil {
		return nil, fmt.Errorf("redis store: %w", err)
	}

	files := make([]redisstore.FlagFile, 0, len(conn.FlagFiles))
	for _, file := range conn.FlagFiles {
		files = append(files, redisstore.FlagFile{Key: file.Key, Prefix: file.Prefix})
	}

	retry, backoff := rereadOf(conn.Retry)

	store, err := redisstore.New(&redisstore.Config{
		Client: client, Cluster: client.Cluster(), FlagFiles: files, Retry: retry, Backoff: backoff,
	})
	if err != nil {
		_ = client.Close()

		return nil, fmt.Errorf("redis store: %w", err)
	}

	return store, nil
}

// rereadOf is the read retry of a redis or valkey connection: the number of retries (nil when unset) and the pause.
func rereadOf(read *bootstrap.StoreRetry) (*int, time.Duration) {
	if read == nil {
		return nil, 0
	}

	var backoff time.Duration
	if read.Backoff != nil {
		backoff = time.Duration(*read.Backoff)
	}

	return read.Attempts, backoff
}

// Valkey builds the store of a valkey connection: the valkey-go client of the connection behind the object store. The
// client is made by [valkeydial.Dialer], the one code path that the segment store of the connection dials with, so
// every setting of the connection (the addresses, the credentials, TLS, the timeouts, the pipelining, the retries)
// reaches the flag source as it reaches the segments, and the store sets no mode of its own. The settings are checked
// here (the secrets are resolved, the CA bundle is read), and nothing is sent: the client is made at the first read, so
// a store that is down at the start does not stop it. With the providers enabled its commands are traced.
func Valkey(
	conn *bootstrap.ValkeyConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
) (*valkeystore.Store, error) {
	_, _, err := valkeydial.ClientOption(conn, opts)
	if err != nil {
		return nil, fmt.Errorf("valkey store: %w", err)
	}

	files := make([]valkeystore.FlagFile, 0, len(conn.FlagFiles))
	for _, file := range conn.FlagFiles {
		files = append(files, valkeystore.FlagFile{Key: file.Key, Prefix: file.Prefix})
	}

	retry, backoff := rereadOf(conn.Retry)

	store, err := valkeystore.New(&valkeystore.Config{
		Dial: valkeydial.Dialer(conn, opts, providers), FlagFiles: files, Retry: retry, Backoff: backoff,
	})
	if err != nil {
		return nil, fmt.Errorf("valkey store: %w", err)
	}

	return store, nil
}

// ConfigMap builds the store of a kubernetesConfigMap connection: by a kubeconfig file, an endpoint or the service
// account of the pod. With the providers enabled its requests, and its watch streams, are traced. getenv is the
// environment that the in-cluster access reads (KUBERNETES_SERVICE_HOST and _PORT); nil is the variables of the
// process.
func ConfigMap(
	conn *bootstrap.KubernetesConfigMapConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
	getenv func(string) string, over ...Option,
) (*configmapstore.Store, error) {
	minTLS, caBundle, err := tlsSetting(conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	var httpCfg httpstore.Config
	for _, apply := range over {
		apply(&httpCfg)
	}

	store, err := configmapstore.New(&configmapstore.Config{
		Tracing: providers, Namespace: conn.Namespace, ConfigMap: conn.ConfigMap, Endpoint: conn.Endpoint,
		TokenFile: conn.TokenFile, CABundlePEM: caBundle, MinTLSVersion: minTLS,
		RequestTimeout: cloudRequestTimeout(conn.Timeouts), Kubeconfig: conn.Kubeconfig, KubeContext: conn.Context,
		RoundTripper: httpCfg.RoundTripper, LookupEnv: lookupOf(getenv),
	})
	if err != nil {
		return nil, fmt.Errorf("kubernetesConfigMap store: %w", err)
	}

	return store, nil
}

// lookupOf is getenv as a lookup: a variable that is set to the empty string counts as unset. A nil getenv gives a nil
// lookup, which is the variables of the process.
func lookupOf(getenv func(string) string) func(string) (string, bool) {
	if getenv == nil {
		return nil
	}

	return func(name string) (string, bool) {
		value := getenv(name)

		return value, value != ""
	}
}

// WithMongoDialer makes the store of a mongodb connection dial through dial instead of opening TCP connections with the
// driver's default dialer. It is for tests (they connect over an in-memory pipe). A nil dial changes nothing.
func WithMongoDialer(dial func(ctx context.Context, network, address string) (net.Conn, error)) MongoOption {
	return func(cfg *mongostore.Config) {
		if dial != nil {
			cfg.DialContext = dial
		}
	}
}

// MongoDB builds the store of a mongodb connection. With the providers enabled its commands are traced. The store
// keeps the logger that ctx carries ([logctx.From]); it receives the one line about the documents of a collection that
// are not flags.
func MongoDB(
	ctx context.Context, conn *bootstrap.MongoDBConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
	over ...MongoOption,
) (*mongostore.Store, error) {
	uri, err := resolveCredential(conn.URI, opts)
	if err != nil {
		return nil, fmt.Errorf("uri: %w", err)
	}

	tlsSet, err := mongoTLSSetting(conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	cfg := &mongostore.Config{InsecureSkipVerify: tlsSet.insecure,
		Tracing: providers, Logger: logctx.From(ctx), Client: conn.Client, URI: uri, Database: conn.Database,
		CABundlePEM: tlsSet.caBundle, MinTLSVersion: tlsSet.minTLS, RequestTimeout: cloudRequestTimeout(conn.Timeouts),
		Wait:        nil,
		Jitter:      nil,
		DialContext: nil,
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
		RequireAcknowledged: false,
	}
	for _, apply := range over {
		apply(cfg)
	}

	store, err := mongostore.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("mongodb store: %w", err)
	}

	return store, nil
}

// MongoDBClient builds the driver client of a mongodb connection for a writer that is not the flag store (the usage
// exporter): the same TLS setting and options as [MongoDB], and no command until the client is first used. uri is the
// value the caller already resolved, so that a secret that changes between the caller's read and this call cannot send
// the client to another database; it is wrapped as a secret here. The commands have no client span for now (the stock
// instrumentation of driver v2 is not released). The caller disconnects the client.
func MongoDBClient(conn *bootstrap.MongoDBConnection, uri string, opts bootstrap.LoadOptions) (*mongo.Client, error) {
	return newMongoDBClient(conn, uri, opts, false)
}

// MongoDBWriterClient is [MongoDBClient] for a writer that must see the refusals of the server (the usage exporter):
// a URI with an unacknowledged write concern (w=0) fails with [mongostore.ErrUnacknowledged], before any client is
// made. Other write concerns, majority and journaling included, pass.
func MongoDBWriterClient(
	conn *bootstrap.MongoDBConnection, uri string, opts bootstrap.LoadOptions,
) (*mongo.Client, error) {
	return newMongoDBClient(conn, uri, opts, true)
}

func newMongoDBClient(
	conn *bootstrap.MongoDBConnection, uri string, opts bootstrap.LoadOptions, requireAcknowledged bool,
) (*mongo.Client, error) {
	tlsSet, err := mongoTLSSetting(conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	client, err := mongostore.NewClient(&mongostore.Config{InsecureSkipVerify: tlsSet.insecure,
		Client: conn.Client, URI: storekit.NewSecret(uri), Database: conn.Database, CABundlePEM: tlsSet.caBundle,
		MinTLSVersion: tlsSet.minTLS, RequestTimeout: cloudRequestTimeout(conn.Timeouts),
		RequireAcknowledged: requireAcknowledged,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Wait:        nil,
		Logger:      nil,
		Jitter:      nil,
		DialContext: nil,
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("mongodb client: %w", err)
	}

	return client, nil
}

// PostgreSQL builds the store of a postgresql connection. With the providers enabled its statements are traced. The
// store keeps the logger that ctx carries ([logctx.From]); it receives the one line about the rows of a table that
// are not flags.
func PostgreSQL(
	ctx context.Context, conn *bootstrap.PostgreSQLConnection, opts bootstrap.LoadOptions, providers tracing.Providers,
) (*postgresstore.Store, error) {
	uri, err := resolveCredential(conn.URI, opts)
	if err != nil {
		return nil, fmt.Errorf("uri: %w", err)
	}

	minTLS, caBundle, err := tlsSetting(conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	var columns postgresstore.Columns
	if conn.Columns != nil {
		columns = postgresstore.Columns{
			FlagName: conn.Columns.FlagName, Flagset: conn.Columns.Flagset, Config: conn.Columns.Config,
		}
	}

	store, err := postgresstore.New(ctx, &postgresstore.Config{
		Tracing: providers, Logger: logctx.From(ctx), URI: uri, Columns: columns, CABundlePEM: caBundle,
		MinTLSVersion: minTLS, RequestTimeout: cloudRequestTimeout(conn.Timeouts), Client: conn.Client,
	})
	if err != nil {
		return nil, fmt.Errorf("postgresql store: %w", err)
	}

	return store, nil
}

// PostgreSQLPool builds the pool of a postgresql connection for a writer that is not the flag store (the usage
// exporter): the same TLS setting, client section and tracing as [PostgreSQL], and no connection until the pool is
// first used (unless the client section sets minConns or minIdleConns). uri is the value the caller already resolved,
// so that a secret that changes between the caller's read and this call cannot send the pool to another database; it
// is wrapped as a secret here. The caller closes the pool.
func PostgreSQLPool(
	ctx context.Context, conn *bootstrap.PostgreSQLConnection, uri string, opts bootstrap.LoadOptions,
	providers tracing.Providers,
) (*pgxpool.Pool, error) {
	minTLS, caBundle, err := tlsSetting(conn.TLS, opts)
	if err != nil {
		return nil, err
	}

	pool, err := postgresstore.NewPool(ctx, &postgresstore.Config{
		Tracing: providers, URI: storekit.NewSecret(uri), CABundlePEM: caBundle, MinTLSVersion: minTLS,
		Client: conn.Client,
		Logger: nil,
		Columns: postgresstore.Columns{
			FlagName: "",
			Flagset:  "",
			Config:   "",
		},
		Timing: deltaset.Config{
			Elapsed:        nil,
			Mode:           0,
			Overlap:        0,
			BackstopEvery:  0,
			ReconcileEvery: 0,
			StaleGrace:     0,
		},
		RequestTimeout: 0,
	})
	if err != nil {
		return nil, fmt.Errorf("postgresql pool: %w", err)
	}

	return pool, nil
}

func cloudRequestTimeout(t *bootstrap.CloudTimeouts) time.Duration {
	if t == nil {
		return 0
	}

	return duration(t.Request)
}

// DynamoDB builds the store of a dynamodb connection on the DynamoDB client that the provider (the connection factory)
// gives for the connection name. table is the single table of the connection and timeouts.request the deadline of one
// call of a read; the overlap and the reconcile and backstop intervals have the defaults of the store.
func DynamoDB(
	provider dynamostore.Provider, name string, conn *bootstrap.DynamoDBConnection, logger *slog.Logger,
) (*dynamostore.Store, error) {
	var request time.Duration
	if conn.Timeouts != nil {
		request = duration(conn.Timeouts.Request)
	}

	store, err := dynamostore.New(provider, name, logger,
		dynamostore.WithTable(conn.Table), dynamostore.WithRequestTimeout(request))
	if err != nil {
		return nil, fmt.Errorf("connections.%s: %w", name, err)
	}

	return store, nil
}
