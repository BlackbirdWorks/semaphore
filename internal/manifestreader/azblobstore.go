package manifestreader

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
)

// AzureBlobStoreConfig is the setting of an [AzureBlobStore].
type AzureBlobStoreConfig struct {
	// AccountName is the storage account. It builds the default endpoint, and it is the account of the key.
	AccountName string
	// Container is the container of the blobs.
	Container string
	// Prefix is put before every key, with a slash between. Empty means none.
	Prefix string
	// Endpoint overrides the address of the blob service, for an emulator or a private endpoint (the default is
	// https://<account>.blob.core.windows.net). https, or http for a loopback host.
	Endpoint string
	// AccountKey is the shared key of the account. Empty means the ambient credentials of the environment (the
	// default Azure credential chain), which need https.
	AccountKey Secret
	// RequestTimeout bounds one Get from the request to the last byte of the body. Zero means
	// [DefaultCloudRequestTimeout].
	RequestTimeout time.Duration
}

// AzureBlobStore is an [ObjectStore] on an Azure Blob Storage container. The ETag is the ETag of the blob and a
// conditional read sends If-None-Match: an unchanged blob costs one request with no body (304). A version is a blob
// version id. It issues the Get Blob request and nothing else.
//
// The retries of the library are off: the reader owns the retries and their budget.
type AzureBlobStore struct {
	container *container.Client
	transport *http.Transport
	prefix    string
	name      string
	timeout   time.Duration
}

var _ ObjectStore = (*AzureBlobStore)(nil)

// NewAzureBlobStore checks the setting and returns the store.
func NewAzureBlobStore(cfg *AzureBlobStoreConfig) (*AzureBlobStore, error) {
	err := checkCloudSetting(cfg.Container, cfg.Prefix, cfg.Endpoint, cfg.RequestTimeout)
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(cfg.AccountName) == "" {
		return nil, fmt.Errorf("%w: the account name is required", ErrInvalidConfig)
	}

	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = "https://" + cfg.AccountName + ".blob.core.windows.net"
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: DefaultHTTPConnectTimeout}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          httpMaxIdle,
		IdleConnTimeout:       httpIdleTimeout,
		TLSHandshakeTimeout:   DefaultHTTPConnectTimeout,
		ResponseHeaderTimeout: DefaultHTTPHeaderTimeout,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
	}

	opts := &container.ClientOptions{}
	opts.Transport = &http.Client{Transport: transport}
	// a negative value is one try and no retry: the reader owns the retries
	opts.Retry = policy.RetryOptions{MaxRetries: -1}
	opts.Telemetry = policy.TelemetryOptions{ApplicationID: httpUserAgent}

	url := strings.TrimSuffix(endpoint, "/") + "/" + cfg.Container

	client, err := newAzureContainer(url, cfg, opts)
	if err != nil {
		transport.CloseIdleConnections()

		return nil, err
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = DefaultCloudRequestTimeout
	}

	return &AzureBlobStore{
		container: client, transport: transport, prefix: cfg.Prefix, name: cfg.Container, timeout: timeout,
	}, nil
}

func newAzureContainer(
	url string,
	cfg *AzureBlobStoreConfig,
	opts *container.ClientOptions,
) (*container.Client, error) {
	if cfg.AccountKey.IsSet() {
		cred, err := container.NewSharedKeyCredential(cfg.AccountName, cfg.AccountKey.Reveal())
		if err != nil {
			// the cause is dropped: it may quote the key
			return nil, fmt.Errorf("%w: the account key is not valid", ErrInvalidConfig)
		}

		client, err := container.NewClientWithSharedKeyCredential(url, cred, opts)
		if err != nil {
			return nil, fmt.Errorf("%w: the Azure container client cannot be built", ErrInvalidConfig)
		}

		return client, nil
	}

	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("%w: no ambient Azure credentials", ErrInvalidConfig)
	}

	client, err := container.NewClient(url, cred, opts)
	if err != nil {
		return nil, fmt.Errorf("%w: the Azure container client cannot be built", ErrInvalidConfig)
	}

	return client, nil
}

// Format implements [fmt.Formatter]: every verb prints the container and nothing of the setting.
func (s *AzureBlobStore) Format(f fmt.State, _ rune) {
	_, _ = f.Write([]byte("AzureBlobStore{" + s.name + "}"))
}

// CloseIdleConnections closes the idle connections of the client.
func (s *AzureBlobStore) CloseIdleConnections() { s.transport.CloseIdleConnections() }

// Get implements [ObjectStore]. See [AzureBlobStore] for the rules.
func (s *AzureBlobStore) Get(ctx context.Context, req GetRequest) (Object, error) {
	if !ValidCloudKey(req.Key) {
		return Object{}, &FetchError{Err: ErrCloudKeyRefused, Reason: ReasonDenied}
	}

	client, err := s.blobClient(req)
	if err != nil {
		return Object{}, err
	}

	opts := &blob.DownloadStreamOptions{}

	if req.ETag != "" {
		tag := azcore.ETag(req.ETag)
		opts.AccessConditions = &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &tag},
		}
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	resp, err := client.DownloadStream(ctx, opts)
	if err != nil {
		return Object{}, classifyAzure(ctx, err, req.VersionID != "")
	}

	// the library hands a 304 over as a success with no body and no ETag
	if resp.Body == nil {
		if req.ETag != "" {
			return Object{}, ErrNotModified
		}

		return Object{}, &FetchError{Err: cloudStatus(http.StatusNotModified), Reason: ReasonError}
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.ETag == nil || *resp.ETag == "" {
		return Object{}, &FetchError{Err: ErrCloudNoValidator, Reason: ReasonError, Retryable: true}
	}

	tag := string(*resp.ETag)

	// a service that ignores the condition: the body is not read
	if req.ETag != "" && tag == req.ETag {
		return Object{}, ErrNotModified
	}

	body, err := readBody(resp.Body, resp.ContentLength, max(req.Limit, 0))
	if err != nil {
		if ctx.Err() != nil {
			return Object{}, endedFailure(ctx)
		}

		return Object{}, err
	}

	return Object{Bytes: body, ETag: tag}, nil
}

// blobClient is the client of the blob of the request, at the version it names.
func (s *AzureBlobStore) blobClient(req GetRequest) (*blob.Client, error) {
	client := s.container.NewBlobClient(cloudName(s.prefix, req.Key))

	if req.VersionID == "" {
		return client, nil
	}

	versioned, err := client.WithVersionID(req.VersionID)
	if err != nil {
		return nil, ErrNotFound
	}

	return versioned, nil
}

// classifyAzure maps the error of a read to the results of [ObjectStore].
func classifyAzure(ctx context.Context, err error, withVersion bool) error {
	if ctx.Err() != nil {
		return endedFailure(ctx)
	}

	respErr, isResp := errors.AsType[*azcore.ResponseError](err)
	if !isResp {
		return transportFailure(err)
	}

	code := bloberror.Code(respErr.ErrorCode)

	switch {
	case code == bloberror.ContainerNotFound:
		return &FetchError{Err: ErrCloudNoContainer, Reason: ReasonDenied}
	case withVersion && respErr.StatusCode == http.StatusBadRequest:
		return ErrNotFound // a version id that does not exist is a 400 on the service
	}

	var wait time.Duration
	if respErr.RawResponse != nil {
		wait = retryAfter(respErr.RawResponse.Header.Get("Retry-After"), MaxCloudRetryAfter)
	}

	throttled := code == bloberror.ServerBusy || code == bloberror.OperationTimedOut

	return statusResult(respErr.StatusCode, wait, throttled)
}
