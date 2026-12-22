package gcstorageretriever

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Retriever is a configuration struct for a Google Cloud Storage retriever.
type Retriever struct {
	// Internal field used to fetch metadata of the file.
	obj *storage.ObjectHandle
	// client is the storage client behind obj: Shutdown closes it.
	client *storage.Client
	// clientCancel cancels the context passed to storage.NewClient when Shutdown closes client.
	clientCancel context.CancelFunc
	// Bucket is the name of your Google Cloud Storage Bucket.
	Bucket string
	// Object is the name of your file in your bucket.
	Object string
	// Options are Google Cloud Api options needed for downloading
	// your feature flag configuration file.
	Options []option.ClientOption
	// Internal field used to cache the file data.
	cache []byte
	// generation is the generation of the object that cache holds; zero when nothing is held.
	generation int64
	// clientGen increments on Shutdown so a racing client build closes its client instead of installing it.
	clientGen uint64
	// mu guards the fields above; it is never held across a call to the storage service.
	mu sync.Mutex
}

// SetOptions sets the client options used to connect to Google Cloud Storage.
func (r *Retriever) SetOptions(options []option.ClientOption) {
	r.Options = options
}

// Init does nothing: the client opens on the first Retrieve.
func (*Retriever) Init(context.Context, *string) error { return nil }

// Status is always ready: a failure to reach the bucket is the error of a Retrieve.
func (*Retriever) Status() retriever.Status { return retriever.RetrieverReady }

// Shutdown closes the storage client; the next Retrieve opens a new one.
func (r *Retriever) Shutdown(_ context.Context) error {
	r.mu.Lock()
	r.clientGen++
	client, clientCancel := r.client, r.clientCancel
	r.client, r.clientCancel, r.obj = nil, nil, nil
	r.mu.Unlock()

	if clientCancel != nil {
		clientCancel()
	}

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("close GCS client: %w", err)
	}

	return nil
}

// Retrieve is the function in charge of fetching the flag configuration. It is one request: the read carries the
// generation of the content held, so that an unchanged object answers "not modified" without a body.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	obj, err := r.handle(ctx)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	cached, held := r.cache, r.generation
	r.mu.Unlock()

	if held > 0 {
		obj = obj.If(storage.Conditions{GenerationNotMatch: held})
	}

	reader, err := obj.NewReader(ctx)
	if err != nil {
		if held > 0 && isNotModified(err) {
			return slices.Clone(cached), nil // a copy: the caller may write into what it gets
		}

		return nil, fmt.Errorf("open GCS object reader: %w", err)
	}
	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = reader.Close() }()

	if held > 0 && reader.Attrs.Generation == held {
		// a server that ignores the precondition: the body is not read
		return slices.Clone(cached), nil
	}

	// Read all contents from the Reader.
	content, err := boundedio.Read(reader, shared.MaxBodyBytes)
	if err != nil {
		return nil,
			fmt.Errorf(
				"unable to read from GCP Object %s in Bucket %s, error: %w",
				r.Object,
				r.Bucket,
				err,
			)
	}

	// Update the cache along with its generation. A server that gives no generation leaves nothing to compare, so the
	// object is read again every time.
	r.mu.Lock()
	r.cache = slices.Clone(content) // the caller owns content, the cache owns its own copy
	r.generation = reader.Attrs.Generation
	r.mu.Unlock()

	return content, nil
}

// isNotModified tells that the error is the answer 304 of a conditional read.
func isNotModified(err error) bool {
	apiErr, ok := errors.AsType[*googleapi.Error](err)

	return ok && apiErr.Code == http.StatusNotModified
}

// handle returns the object handle, creating the client on first use outside r.mu.
func (r *Retriever) handle(ctx context.Context) (*storage.ObjectHandle, error) {
	r.mu.Lock()
	if r.obj != nil {
		obj := r.obj
		r.mu.Unlock()

		return obj, nil
	}

	gen := r.clientGen
	opts := r.Options
	bucket := r.Bucket
	object := r.Object
	r.mu.Unlock()

	// Credentials may keep the context passed to storage.NewClient for later token refreshes; tie its lifetime to the
	// client rather than to this call or a short construction timeout.
	clientCtx, clientCancel := context.WithCancel(context.WithoutCancel(ctx))

	// Create GC Storage Client outside r.mu so Shutdown and concurrent Retrieve calls are not blocked.
	client, err := storage.NewClient(clientCtx, opts...)
	if err != nil {
		clientCancel()

		return nil, fmt.Errorf("create GCS client: %w", err)
	}

	r.mu.Lock()
	if r.obj != nil {
		obj := r.obj
		r.mu.Unlock()

		clientCancel()

		//nolint:errcheck // best-effort close of losing client
		_ = client.Close()

		return obj, nil
	}

	if r.clientGen != gen {
		r.mu.Unlock()

		clientCancel()

		//nolint:errcheck // best-effort close of stale client after reset
		_ = client.Close()

		return nil, fmt.Errorf("create GCS client: %w", context.Canceled)
	}

	r.client = client
	r.clientCancel = clientCancel
	r.obj = client.Bucket(bucket).Object(object)
	obj := r.obj
	r.mu.Unlock()

	return obj, nil
}
