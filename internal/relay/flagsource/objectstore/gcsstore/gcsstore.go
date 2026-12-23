package gcsstore

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	htransport "google.golang.org/api/transport/http"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	universeDomainEnv     = "GOOGLE_CLOUD_UNIVERSE_DOMAIN"
	defaultUniverseDomain = "googleapis.com"
	googleAccountsHost    = "accounts.google.com"
	googleAPIsSuffix      = ".googleapis.com"
)

// bucketMissing is the start of the message of the 404 for a bucket that does not exist; the one for an object
// starts with "No such object".
const bucketMissing = "the specified bucket does not exist"

// ErrCloudEmulatorEnv is the cause of a refused configuration: the library reads STORAGE_EMULATOR_HOST and would send
// the requests to that host with no credentials and no check of its address.
var ErrCloudEmulatorEnv = fmt.Errorf(
	"%w: STORAGE_EMULATOR_HOST is set: unset it and use the endpoint setting",
	objectstore.ErrInvalidConfig,
)

// ErrCloudUniverseEnv is the cause of a refused configuration: with no endpoint the library builds the host of the
// requests from GOOGLE_CLOUD_UNIVERSE_DOMAIN (storage.<domain>), and the token goes to that host.
var ErrCloudUniverseEnv = fmt.Errorf(
	"%w: GOOGLE_CLOUD_UNIVERSE_DOMAIN is set: unset it and use the endpoint setting",
	objectstore.ErrInvalidConfig,
)

// ErrCloudTokenURI is the cause of a refused key file: its token_uri is not a Google token endpoint, so the signed
// assertion would be sent to another host.
var ErrCloudTokenURI = fmt.Errorf(
	"%w: the token_uri of the key file is not a Google token endpoint",
	objectstore.ErrInvalidConfig,
)

var _ objectstore.ObjectStore = (*Store)(nil)

// Config is the setting of a [Store].
type Config struct {
	// Tracing are the OpenTelemetry providers of the store: with them enabled every request has a client span and
	// carries the trace context and the baggage of the context of the call, from the stock HTTP instrumentation
	// (the library takes the HTTP client of the store, and with it no tracing of its own). The zero value instruments
	// nothing.
	Tracing tracing.Providers
	// RoundTripper replaces the HTTP transport of the store for tests (zero-socket in-memory transports); nil keeps
	// the transport built from Endpoint and Client. When set, Client transport settings are neither applied nor
	// validated; the tracing wrapper and credential transport still stay around it.
	RoundTripper http.RoundTripper
	// Bucket is the bucket of the objects.
	Bucket string
	// Prefix is put before every key, with a slash between: a key of the flag set file is read at <prefix>/<key>. Empty
	// means none.
	Prefix string
	// Client is the client section of the connection: the plain fields of the HTTP transport, see
	// [storekit.NewCloudTransportWith].
	Client map[string]any
	// Endpoint overrides the JSON API address, for an emulator or a private endpoint (https://host/storage/v1/). With
	// no CredentialsJSON the requests carry no credentials at all.
	Endpoint string
	// CredentialsJSON is the key file of a service account. Empty means the ambient credentials of the environment
	// (application default credentials) when there is no Endpoint, and none with one.
	CredentialsJSON storekit.Secret
	// RequestTimeout bounds one Get from the request to the last byte of the body. Zero means
	// [cloudtimeout.Default].
	RequestTimeout time.Duration
}

// Store is an [objectstore.ObjectStore] on a Google Cloud Storage bucket. The ETag is the generation of the object, and
// a conditional read is an ifGenerationNotMatch precondition: an unchanged object costs one request with no body. A
// version is a generation too. It issues the media download of an object, and the listing of a prefix (see
// [Store.List]): no metadata request of one object.
//
// The client is built with the retries of the library turned off: the reader owns the retries and their budget, so a
// throttled request is not repeated inside the call. The library would still resume a body that broke with a second
// request that carries a Range header, or a second one for the same call (a body that broke before its first byte is
// reopened from offset zero with no header): the transport refuses it, and the read fails as retryable. A redirect to
// another host is refused (a token is added to every request), and a cleartext endpoint is dialled over loopback only.
// An object stored with Content-Encoding gzip is sent compressed and decoded on the way (the answer says nothing of
// its length), so the bytes the reader sees are the ones that were uploaded before they were compressed.
type Store struct {
	objectstore.NoHead

	client    *storage.Client
	transport *http.Transport
	bucket    *storage.BucketHandle
	prefix    string
	name      string
	timeout   time.Duration
}

// Option changes how [New] builds the store; it is not part of the serialisable [Config].
type Option func(*options)

type options struct {
	getenv func(string) string
}

// WithGetenv makes the check at the start read STORAGE_EMULATOR_HOST and the universe domain through getenv as well
// as through the variables of the process. The library itself always reads the variables of the process, so the check
// always reads them too: an injected reader can add a refusal and can never remove one.
func WithGetenv(getenv func(string) string) Option {
	return func(o *options) { o.getenv = getenv }
}

func applyOptions(setters []Option) options {
	var settings options

	for _, set := range setters {
		set(&settings)
	}

	return settings
}

// New checks the setting and returns the store. ctx is used for the lookup of ambient credentials only; it
// does not bound the life of the store.
func New(ctx context.Context, cfg *Config, setters ...Option) (*Store, error) {
	settings := applyOptions(setters)

	err := storekit.CheckCloudSetting(cfg.Bucket, cfg.Prefix, cfg.Endpoint, cfg.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("check gcs setting: %w", err)
	}

	err = checkGoogleEnvironment(settings.getenv, cfg.Endpoint)
	if err != nil {
		return nil, err
	}

	var auth []option.ClientOption

	if !cfg.CredentialsJSON.IsZero() {
		// no word of the content in the error: it is a secret
		err = checkServiceAccountKey(cfg.CredentialsJSON.Reveal())
		if err != nil {
			return nil, err
		}

		auth = append(auth, option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(cfg.CredentialsJSON.Reveal())))
	}

	base, next, err := transportOf(cfg)
	if err != nil {
		return nil, err
	}

	trip := storekit.WholeObjectsOnly(next)

	if len(auth) > 0 || cfg.Endpoint == "" {
		// the ambient credentials of the environment, or the key file; none with an endpoint and no key
		// the library's own otelhttp uses the global providers: the relay's wrapper below is the only one
		authed, authErr := htransport.NewTransport(
			context.WithoutCancel(ctx), trip,
			append(auth, option.WithScopes(storage.ScopeReadOnly), option.WithTelemetryDisabled())...,
		)
		if authErr != nil {
			closeIdle(base)

			// the cause is dropped: it may quote the key file
			return nil, fmt.Errorf("%w: the Google Cloud Storage client cannot be built", objectstore.ErrInvalidConfig)
		}

		trip = authed
	}

	// no client metrics: GCP_STORAGE_GO_ENABLE_OTEL_METRICS would start an exporter to Cloud Monitoring that sends
	// with the ambient credentials and the default transport, outside the rules of the store
	opts := []option.ClientOption{
		storage.WithJSONReads(),
		storage.WithDisabledClientMetrics(),
		option.WithHTTPClient(storekit.NewCloudClient(cfg.Tracing.Transport(trip))),
	}

	if cfg.Endpoint != "" {
		opts = append(opts, option.WithEndpoint(cfg.Endpoint))

		if len(auth) == 0 {
			// no credentials: without this the library looks for ambient ones even with a client of ours, and its probe
			// of the metadata server (169.254.169.254) starts a connection that outlives the store by a minute
			opts = append(opts, option.WithoutAuthentication())
		}
	}

	client, err := storage.NewClient(context.WithoutCancel(ctx), opts...)
	if err != nil {
		closeIdle(base)

		// the cause is dropped: it may quote the key file
		return nil, fmt.Errorf("%w: the Google Cloud Storage client cannot be built", objectstore.ErrInvalidConfig)
	}

	client.SetRetry(storage.WithPolicy(storage.RetryNever))

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
	}

	return &Store{
		client: client, transport: base, bucket: client.Bucket(cfg.Bucket), prefix: cfg.Prefix, name: cfg.Bucket,
		timeout: timeout,
	}, nil
}

// checkGoogleEnvironment refuses the variables that move the requests of the library to a host that the setting does
// not name.
func checkGoogleEnvironment(getenv func(string) string, endpoint string) error {
	readers := []func(string) string{os.Getenv}
	if getenv != nil {
		readers = append(readers, getenv)
	}

	for _, read := range readers {
		if read("STORAGE_EMULATOR_HOST") != "" {
			return ErrCloudEmulatorEnv
		}

		universe := read(universeDomainEnv)
		if endpoint == "" && universe != "" && universe != defaultUniverseDomain {
			return ErrCloudUniverseEnv
		}
	}

	return nil
}

// checkServiceAccountKey checks the document of a key file of a service account once, and says nothing of its content.
// A file of another kind (a workload identity configuration reads a file or a URL of its own to get a token) is not
// accepted. The token_uri names the host that receives the signed assertion: the library takes it from the file, so it
// is checked here.
func checkServiceAccountKey(doc string) error {
	var key map[string]any

	err := json.Unmarshal([]byte(doc), &key, jsonkit.Lenient(), jsontext.AllowDuplicateNames(false))
	if err != nil || key["type"] != "service_account" {
		return fmt.Errorf("%w: the credentials are not a service account key file", objectstore.ErrInvalidConfig)
	}

	for name := range key {
		if strings.EqualFold(name, "type") && name != "type" {
			return fmt.Errorf("%w: the credentials are not a service account key file", objectstore.ErrInvalidConfig)
		}

		if strings.EqualFold(name, "token_uri") && name != "token_uri" {
			return ErrCloudTokenURI
		}
	}

	// a token_uri that is not a string is not one the library reads
	if tokenURI, isString := key["token_uri"].(string); isString && tokenURI != "" && !googleTokenEndpoint(tokenURI) {
		return ErrCloudTokenURI
	}

	return nil
}

// googleTokenEndpoint reports whether the address is https on a Google host, or an address on the loopback (an
// emulator of the token endpoint).
func googleTokenEndpoint(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User != nil || parsed.Hostname() == "" {
		return false
	}

	host := strings.ToLower(parsed.Hostname())

	switch parsed.Scheme {
	case storekit.SchemeHTTPS:
		return host == googleAccountsHost || strings.HasSuffix(host, googleAPIsSuffix) || loopbackHost(host)
	case storekit.SchemeHTTP:
		return loopbackHost(host)
	}

	return false
}

// loopbackHost reports a loopback address (a name is no proof: it is not resolved here).
func loopbackHost(host string) bool {
	addr, err := netip.ParseAddr(host)

	return err == nil && addr.Unmap().IsLoopback()
}

// Format implements [fmt.Formatter]: every verb prints the bucket and nothing of the setting.
//
//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
func (s *Store) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte("GCSStore{" + s.name + "}")) }

// transportOf returns cfg.RoundTripper when supplied, or builds a new transport from Endpoint and Client.
func transportOf(cfg *Config) (*http.Transport, http.RoundTripper, error) {
	if cfg.RoundTripper != nil {
		return nil, cfg.RoundTripper, nil
	}

	// the address of the endpoint is not in the options of the transport: it takes the credentials only
	base, err := storekit.NewCloudTransportWith(cfg.Endpoint, cfg.Client)
	if err != nil {
		return nil, nil, fmt.Errorf("create gcs transport: %w", err)
	}

	return base, base, nil
}

// closeIdle releases idle connections when t is a non-nil [http.Transport].
func closeIdle(t *http.Transport) {
	if t != nil {
		t.CloseIdleConnections()
	}
}

// CloseIdleConnections closes the idle connections of the transport the store built; a transport supplied in
// [Config].RoundTripper is the caller's and is left alone.
func (s *Store) CloseIdleConnections() { closeIdle(s.transport) }

// Close releases the client and closes the idle connections of its transport.
func (s *Store) Close(context.Context) error {
	closeIdle(s.transport)

	err := s.client.Close()
	if err != nil {
		return fmt.Errorf("close the Google Cloud Storage client: %w", err)
	}

	return nil
}

// Get implements [objectstore.ObjectStore]. See [Store] for the rules.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if !storekit.ValidCloudName(s.prefix, req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	handle, held, err := s.handle(req)
	if err != nil {
		return objectstore.Object{}, err
	}

	conditional := held > 0

	ctx, cancel := context.WithTimeout(storekit.WithOneRequest(ctx), s.timeout)
	defer cancel()

	reader, err := handle.NewReader(ctx)
	if err != nil {
		return objectstore.Object{}, classifyGCS(ctx, err, conditional)
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = reader.Close() }()

	gen := reader.Attrs.Generation

	switch {
	case gen <= 0:
		return objectstore.Object{}, &objectstore.FetchError{
			Err:       storekit.ErrCloudNoValidator,
			Reason:    objectstore.ReasonError,
			Retryable: true,
		}
	case conditional && gen == held:
		// a server that ignores the precondition: the body is not read
		return objectstore.Object{}, objectstore.ErrNotModified
	}

	var length *int64
	if size := reader.Attrs.Size; size >= 0 {
		length = &size
	}

	body, err := storekit.ReadBody(reader, length, max(req.Limit, 0))
	if err != nil {
		if ctx.Err() != nil {
			return objectstore.Object{}, fmt.Errorf("read object: %w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("gcs object: %w", storekit.WithoutAddress(err))
	}

	return objectstore.Object{
		Bytes: body, ETag: strconv.FormatInt(gen, 10), Marker: marker(gen),
		Modified: reader.Attrs.LastModified,
	}, nil
}

// handle is the object of the request at the version it names, with the precondition of its ETag. held is the
// generation the ETag holds, or zero when the request is no conditional one: an ETag that is not a generation
// (another store wrote it) makes no condition, and the read is a full one.
func (s *Store) handle(req objectstore.GetRequest) (*storage.ObjectHandle, int64, error) {
	handle := s.bucket.Object(storekit.CloudName(s.prefix, req.Key))

	if req.VersionID != "" {
		gen, err := strconv.ParseInt(req.VersionID, 10, 64)
		if err != nil || gen <= 0 {
			return nil, 0, objectstore.ErrNotFound // no generation has this form
		}

		handle = handle.Generation(gen)
	}

	held, err := strconv.ParseInt(req.ETag, 10, 64)
	if err == nil && held > 0 {
		return handle.If(storage.Conditions{GenerationNotMatch: held}), held, nil
	}

	return handle, 0, nil
}

// missingBucket reports the 404 for a bucket. The library keeps the raw JSON document of a failed download in Body and
// fills Message for the other calls only, so both are read.
func missingBucket(apiErr *googleapi.Error) bool {
	message := apiErr.Message

	var doc struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}

	if json.Unmarshal([]byte(apiErr.Body), &doc, jsonkit.Lenient()) == nil && doc.Error.Message != "" {
		message = doc.Error.Message
	}

	return strings.HasPrefix(strings.ToLower(message), bucketMissing)
}

// classifyGCS maps the error of a read to the results of [objectstore.ObjectStore].
func classifyGCS(ctx context.Context, err error, conditional bool) error {
	if ctx.Err() != nil {
		return fmt.Errorf("gcs read: %w", storekit.EndedFailure(ctx))
	}

	apiErr, isAPI := errors.AsType[*googleapi.Error](err)
	if !isAPI {
		return fmt.Errorf("gcs read: %w", storekit.TransportFailure(err))
	}

	if apiErr.Code == http.StatusNotModified {
		if conditional {
			return objectstore.ErrNotModified
		}

		return &objectstore.FetchError{Err: storekit.CloudStatus(apiErr.Code), Reason: objectstore.ReasonError}
	}

	if apiErr.Code == http.StatusNotFound && missingBucket(apiErr) {
		return &objectstore.FetchError{Err: storekit.ErrCloudNoContainer, Reason: objectstore.ReasonDenied}
	}

	wait := storekit.RetryAfter(apiErr.Header.Get("Retry-After"), storekit.MaxCloudRetryAfter)

	return fmt.Errorf("gcs read: %w", storekit.StatusResult(apiErr.Code, wait, false))
}
