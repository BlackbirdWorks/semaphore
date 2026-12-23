package azurestore

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var _ objectstore.ObjectStore = (*Store)(nil)

// Config is the setting of an [Store].
type Config struct {
	// Tracing are the OpenTelemetry providers of the store: with them enabled every request has a client span and
	// carries the trace context and the baggage of the context of the call, from the stock HTTP instrumentation. The
	// Azure SDK has no tracing of its own for the blob client (azblob starts no span, so azotel would record nothing).
	// The zero value instruments nothing.
	Tracing tracing.Providers
	// RoundTripper replaces the transport of the store, with its dialer and its connection pool: the tracing wrapper
	// of Tracing and WholeObjectsOnly stay around it. Nil means the cloud transport of the store. It is for a caller
	// that owns the wire, such as a test that serves the requests from memory.
	RoundTripper http.RoundTripper
	// AccountName is the storage account. It builds the default endpoint, and it is the account of the key.
	AccountName string
	// Container is the container of the blobs.
	Container string
	// Prefix is put before every key, with a slash between. Empty means none.
	Prefix string
	// Client is the client section of the connection: the plain fields of the HTTP transport, see
	// [storekit.NewCloudTransportWith].
	Client map[string]any
	// Endpoint overrides the address of the blob service, for an emulator or a private endpoint (the default is
	// https://<account>.blob.core.windows.net). https, or http for a loopback host.
	Endpoint string
	// AccountKey is the shared key of the account. Empty means the ambient credentials of the environment (the
	// default Azure credential chain), which need https.
	AccountKey storekit.Secret
	// RequestTimeout bounds one Get from the request to the last byte of the body. Zero means
	// [cloudtimeout.Default].
	RequestTimeout time.Duration
}

// Store is an [objectstore.ObjectStore] on an Azure Blob Storage container. The ETag is the ETag of the blob and a
// conditional read sends If-None-Match: an unchanged blob costs one request with no body (304). A version is a blob
// version id. It issues the Get Blob request, the List Blobs request of a listing (see [Store.List]) and the Get Blob
// Properties request that describes one blob (see [Store.Head]).
//
// The retries of the library are off: the reader owns the retries and their budget.
type Store struct {
	objectstore.NoLifecycle

	container *container.Client
	transport *http.Transport
	prefix    string
	name      string
	timeout   time.Duration
}

// exchangeKey is the key of the [azureExchange] a call carries in its context.
type exchangeKey struct{}

// azureExchange is what the transport saw of the answer to a call: the library turns a failed answer into an error
// whose type is not ours to name, so the status, the error code and the wait are read where they pass.
type azureExchange struct {
	code   string
	wait   string
	mu     sync.Mutex
	status int
}

// azureAnswer is what [azureExchange.seen] reports.
type azureAnswer struct {
	code   string
	wait   string
	status int
}

// azureTransport sends the requests of the library and records the answer in the exchange of the call.
type azureTransport struct{ client doer }

// doer sends a request: the client that follows the redirects the store allows.
type doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// New checks the setting and returns the store.
func New(cfg *Config) (*Store, error) {
	err := storekit.CheckCloudSetting(cfg.Container, cfg.Prefix, cfg.Endpoint, cfg.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("check azure setting: %w", err)
	}

	if strings.TrimSpace(cfg.AccountName) == "" {
		return nil, fmt.Errorf("%w: the account name is required", objectstore.ErrInvalidConfig)
	}

	if !storename.ValidAzureAccountName(cfg.AccountName) {
		return nil, fmt.Errorf("%w: the account name is not valid", objectstore.ErrInvalidConfig)
	}

	if !storename.ValidAzureContainer(cfg.Container) {
		return nil, fmt.Errorf("%w: the container is not valid", objectstore.ErrInvalidConfig)
	}

	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = "https://" + cfg.AccountName + ".blob.core.windows.net"
	}

	transport, err := storekit.NewCloudTransportWith(endpoint, cfg.Client)
	if err != nil {
		return nil, fmt.Errorf("create azure transport: %w", err)
	}

	var base http.RoundTripper = transport

	if cfg.RoundTripper != nil {
		transport.CloseIdleConnections()

		transport = nil
		base = cfg.RoundTripper
	}

	opts := &container.ClientOptions{}
	opts.Transport = &azureTransport{
		client: storekit.NewCloudClient(cfg.Tracing.Transport(storekit.WholeObjectsOnly(base))),
	}
	// a negative value is one try and no retry: the reader owns the retries
	opts.Retry.MaxRetries = -1

	opts.Telemetry.ApplicationID = storekit.UserAgent

	url := strings.TrimSuffix(endpoint, "/") + "/" + cfg.Container

	client, err := newAzureContainer(url, cfg, opts)
	if err != nil {
		if transport != nil {
			transport.CloseIdleConnections()
		}

		return nil, err
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
	}

	return &Store{
		container: client, transport: transport, prefix: cfg.Prefix, name: cfg.Container, timeout: timeout,
	}, nil
}

func newAzureContainer(
	url string,
	cfg *Config,
	opts *container.ClientOptions,
) (*container.Client, error) {
	if !cfg.AccountKey.IsZero() {
		cred, err := container.NewSharedKeyCredential(cfg.AccountName, cfg.AccountKey.Reveal())
		if err != nil {
			// the cause is dropped: it may quote the key
			return nil, fmt.Errorf("%w: the account key is not valid", objectstore.ErrInvalidConfig)
		}

		client, err := container.NewClientWithSharedKeyCredential(url, cred, opts)
		if err != nil {
			return nil, fmt.Errorf("%w: the Azure container client cannot be built", objectstore.ErrInvalidConfig)
		}

		return client, nil
	}

	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("%w: no ambient Azure credentials", objectstore.ErrInvalidConfig)
	}

	client, err := container.NewClient(url, cred, opts)
	if err != nil {
		return nil, fmt.Errorf("%w: the Azure container client cannot be built", objectstore.ErrInvalidConfig)
	}

	return client, nil
}

// Format implements [fmt.Formatter]: every verb prints the container and nothing of the setting.
func (s *Store) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte("AzureBlobStore{" + s.name + "}"))
}

// CloseIdleConnections closes the idle connections of the client.
func (s *Store) CloseIdleConnections() {
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}

// Get implements [objectstore.ObjectStore]. See [Store] for the rules.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	if !storekit.ValidCloudName(s.prefix, req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	client, err := s.blobClient(req)
	if err != nil {
		return objectstore.Object{}, err
	}

	opts := &blob.DownloadStreamOptions{}

	if req.ETag != "" {
		conds := &blob.ModifiedAccessConditions{}
		setETag(&conds.IfNoneMatch, req.ETag)
		opts.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: conds}
	}

	ctx, cancel := context.WithTimeout(storekit.WithOneRequest(ctx), s.timeout)
	defer cancel()

	exchange := &azureExchange{}

	resp, err := client.DownloadStream(context.WithValue(ctx, exchangeKey{}, exchange), opts)
	if err != nil {
		return objectstore.Object{}, classifyAzure(ctx, err, req.VersionID != "", exchange)
	}

	// the library hands a 304 over as a success with no body and no ETag
	if resp.Body == nil {
		if req.ETag != "" {
			return objectstore.Object{}, objectstore.ErrNotModified
		}

		return objectstore.Object{}, &objectstore.FetchError{
			Err:    storekit.CloudStatus(http.StatusNotModified),
			Reason: objectstore.ReasonError,
		}
	}

	//nolint:errcheck // best-effort HTTP body close after reading or on error path
	defer func() { _ = resp.Body.Close() }()

	if resp.ETag == nil || *resp.ETag == "" {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:       storekit.ErrCloudNoValidator,
			Reason:    objectstore.ReasonError,
			Retryable: true,
		}
	}

	tag := string(*resp.ETag)

	// a service that ignores the condition: the body is not read
	if req.ETag != "" && tag == req.ETag {
		return objectstore.Object{}, objectstore.ErrNotModified
	}

	body, err := storekit.ReadBody(resp.Body, resp.ContentLength, max(req.Limit, 0))
	if err != nil {
		if ctx.Err() != nil {
			return objectstore.Object{}, fmt.Errorf("read blob: %w", storekit.EndedFailure(ctx))
		}

		return objectstore.Object{}, fmt.Errorf("azure blob: %w", storekit.WithoutAddress(err))
	}

	return objectstore.Object{
		Bytes: body, ETag: tag, Marker: marker(tag), Modified: valueOrZero(resp.LastModified),
	}, nil
}

// blobClient is the client of the blob of the request, at the version it names.
func (s *Store) blobClient(req objectstore.GetRequest) (*blob.Client, error) {
	client := s.container.NewBlobClient(storekit.CloudName(s.prefix, req.Key))

	if req.VersionID == "" {
		return client, nil
	}

	versioned, err := client.WithVersionID(req.VersionID)
	if err != nil {
		return nil, objectstore.ErrNotFound
	}

	return versioned, nil
}

// setETag sets an If-None-Match field: its type belongs to the library, and the generic function names it for us.
func setETag[T ~string](field **T, etag string) {
	value := T(etag)
	*field = &value
}

func (e *azureExchange) record(resp *http.Response) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.status, e.code, e.wait = resp.StatusCode, resp.Header.Get("X-Ms-Error-Code"), resp.Header.Get("Retry-After")
}

func (e *azureExchange) seen() azureAnswer {
	e.mu.Lock()
	defer e.mu.Unlock()

	return azureAnswer{status: e.status, code: e.code, wait: e.wait}
}

// Do implements the transport of the library.
func (t *azureTransport) Do(req *http.Request) (*http.Response, error) {
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("azure blob request: %w", err)
	}

	exchange, ok := req.Context().Value(exchangeKey{}).(*azureExchange)
	if ok {
		exchange.record(resp)
	}

	// the answer of the store never steers the credentials: with this header the library would ask for a token for
	// the resource and the claims the answer names, and send the request again with it
	resp.Header.Del("WWW-Authenticate")

	return resp, nil
}

// classifyAzure maps the error of a read to the results of [objectstore.ObjectStore].
func classifyAzure(ctx context.Context, err error, withVersion bool, exchange *azureExchange) error {
	if ctx.Err() != nil {
		return fmt.Errorf("azure read: %w", storekit.EndedFailure(ctx))
	}

	answer := exchange.seen()
	status, code, header := answer.status, answer.code, answer.wait

	if status == 0 {
		// no answer: the network, a timeout, the credentials
		return fmt.Errorf("azure read: %w", storekit.TransportFailure(err))
	}

	switch {
	case bloberror.Code(code) == bloberror.ContainerNotFound:
		return &objectstore.FetchError{Err: storekit.ErrCloudNoContainer, Reason: objectstore.ReasonDenied}
	case withVersion && status == http.StatusBadRequest:
		return objectstore.ErrNotFound // a version id that does not exist is a 400 on the service
	}

	throttled := bloberror.Code(code) == bloberror.ServerBusy || bloberror.Code(code) == bloberror.OperationTimedOut

	return fmt.Errorf(
		"azure read: %w",
		storekit.StatusResult(status, storekit.RetryAfter(header, storekit.MaxCloudRetryAfter), throttled),
	)
}

// valueOrZero is the time a pointer holds, zero for none.
func valueOrZero(when *time.Time) time.Time {
	if when == nil {
		return time.Time{}
	}

	return *when
}
