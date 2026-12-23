package azblobstorageretriever

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var (
	errUnableToConnectTo = errors.New(
		"unable to connect to Azure Blob Storage, \"AccountName\" cannot be empty",
	)
	errInvalidAccountName                = errors.New("invalid Azure Blob Storage AccountName")
	errInvalidContainer                  = errors.New("invalid Azure Blob Storage Container")
	errClientIsNotInitialized            = errors.New("client is not initialized")
	errMissingMandatoryInformationObject = errors.New("missing mandatory information object")
)

// compile-time check of the interface implemented by the type.
var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Retriever is the interface to fetch the flags from Azure Blob Storage.
type Retriever struct {
	// Container is the name of your Azure Blob Storage Container.
	Container string

	// Storage Account Name and Key
	AccountName string
	AccountKey  string

	// ServiceURL is the URL of the storage account e.g. https://<account>.blob.core.windows.net/
	// It can be overridden by the user to use a custom URL.
	// Default: https://<account>.blob.core.windows.net/
	ServiceURL string

	// Object is the name of your file in your container.
	Object string

	// client is a pointer to an Azure Blob Storage client.
	// It provides access to Azure Blob Storage services for operations like
	// creating, reading, updating, and deleting blobs.
	client *azblob.Client
	status retriever.Status
	// mu guards client and status: Init, Shutdown and Status run beside a Retrieve. It is never held across a call to
	// the storage service.
	mu sync.RWMutex
}

// Init is initializing the retriever to start fetching the flags configuration.
func (r *Retriever) Init(_ context.Context, _ *string) error {
	if r.AccountName == "" {
		return errUnableToConnectTo
	}

	if !storename.ValidAzureAccountName(r.AccountName) {
		return errInvalidAccountName
	}

	url := r.ServiceURL
	if url == "" {
		url = fmt.Sprintf("https://%s.blob.core.windows.net/", r.AccountName)
	}

	var (
		client *azblob.Client
		err    error
	)

	if r.AccountKey == "" {
		var cred *azidentity.DefaultAzureCredential

		cred, err = azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			r.setStatus(retriever.RetrieverError)

			return fmt.Errorf("create default Azure credential: %w", err)
		}

		client, err = azblob.NewClient(url, cred, nil)
	} else {
		var cred *azblob.SharedKeyCredential

		cred, err = azblob.NewSharedKeyCredential(r.AccountName, r.AccountKey)
		if err != nil {
			r.setStatus(retriever.RetrieverError)

			return fmt.Errorf("create Azure shared key credential: %w", err)
		}

		client, err = azblob.NewClientWithSharedKeyCredential(url, cred, nil)
	}

	if err != nil {
		r.setStatus(retriever.RetrieverError)

		return fmt.Errorf("create Azure blob client: %w", err)
	}

	r.mu.Lock()
	r.client = client
	r.status = retriever.RetrieverReady
	r.mu.Unlock()

	return nil
}

// Shutdown gracefully shutdown the provider and set the status as not ready.
func (r *Retriever) Shutdown(_ context.Context) error {
	r.mu.Lock()
	r.client = nil
	r.status = retriever.RetrieverNotReady
	r.mu.Unlock()

	return nil
}

// Status is the function returning the internal state of the retriever.
func (r *Retriever) Status() retriever.Status {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.status
}

// Retrieve is the function in charge of fetching the flag configuration.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	// the client is read once: a Shutdown that comes meanwhile does not take it from under the download
	r.mu.Lock()
	client := r.client

	if client == nil {
		r.status = retriever.RetrieverError
	}

	r.mu.Unlock()

	if client == nil {
		return nil, errClientIsNotInitialized
	}

	if r.Object == "" || r.Container == "" {
		return nil, fmt.Errorf("%w=%s, repositorySlug=%s", errMissingMandatoryInformationObject,
			r.Object,
			r.Container,
		)
	}

	if !storename.ValidAzureContainer(r.Container) {
		return nil, errInvalidContainer
	}

	fileStream, err := client.DownloadStream(ctx, r.Container, r.Object, nil)
	if err != nil {
		return nil, fmt.Errorf("download Azure blob %s: %w", r.Object, err)
	}

	retryReader := fileStream.NewRetryReader(ctx, nil)
	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = retryReader.Close() }()

	body, err := boundedio.Read(retryReader, shared.MaxBodyBytes)
	if err != nil {
		return nil,
			fmt.Errorf(
				"unable to read from Azure Blob Storage Object %s in Container %s, error: %w",
				r.Object,
				r.Container,
				err,
			)
	}

	return body, nil
}

func (r *Retriever) setStatus(status retriever.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.status = status
}
