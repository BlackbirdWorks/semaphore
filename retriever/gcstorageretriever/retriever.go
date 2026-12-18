package gcstorageretriever

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // md5 is the checksum the GCS API reports, not a security use
	"fmt"
	"sync"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

// Retriever is a configuration struct for a Google Cloud Storage retriever.
type Retriever struct {
	// Internal field used to fetch metadata of the file.
	obj *storage.ObjectHandle
	// client is the storage client behind obj: Shutdown closes it.
	client *storage.Client
	// Bucket is the name of your Google Cloud Storage Bucket.
	Bucket string
	// Object is the name of your file in your bucket.
	Object string
	// Options are Google Cloud Api options needed for downloading
	// your feature flag configuration file.
	Options []option.ClientOption
	// Internal field used to cache the file data.
	cache []byte
	// Internal MD5 hash of cache
	md5 []byte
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
	client := r.client
	r.client, r.obj = nil, nil
	r.mu.Unlock()

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil {
		return fmt.Errorf("close GCS client: %w", err)
	}

	return nil
}

// Retrieve is the function in charge of fetching the flag configuration.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	obj, err := r.handle(ctx)
	if err != nil {
		return nil, err
	}

	// Fetch the metadata of the remote file.
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		return nil, fmt.Errorf("get GCS object attributes: %w", err)
	}

	// When local and remote hashes match, return cached data.
	// An object without a checksum (a composite object) is read every time.
	r.mu.Lock()
	cached, cachedMD5 := r.cache, r.md5
	r.mu.Unlock()

	if len(cachedMD5) > 0 && bytes.Equal(attrs.MD5, cachedMD5) {
		return cached, nil
	}

	// When cache is outdated download file and create Reader to read from it.
	reader, err := obj.NewReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("open GCS object reader: %w", err)
	}
	defer func() { _ = reader.Close() }()

	// Read all contents from the Reader.
	content, err := boundedio.Read(reader, shared.MaxBodyBytes)
	if err != nil {
		return nil,
			fmt.Errorf(
				"unable to read from GCP Object %s in Bucket %s, error: %w",
				r.Bucket,
				r.Object,
				err,
			)
	}

	// Update Cache along with its hash.
	md5Hash := md5.Sum(content) //nolint:gosec // md5 is the checksum the GCS API reports, not a security use

	r.mu.Lock()
	r.cache = content
	r.md5 = md5Hash[:]
	r.mu.Unlock()

	return content, nil
}

// handle returns the object handle, creating the client on first use.
func (r *Retriever) handle(ctx context.Context) (*storage.ObjectHandle, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.obj != nil {
		return r.obj, nil
	}

	// Create GC Storage Client. The client outlives this call and the token source it builds keeps the context it
	// is given, so the client gets one that the end of this call does not cancel.
	client, err := storage.NewClient(context.WithoutCancel(ctx), r.Options...)
	if err != nil {
		return nil, fmt.Errorf("create GCS client: %w", err)
	}

	r.client = client
	// Construct Object.
	r.obj = client.Bucket(r.Bucket).Object(r.Object)

	return r.obj, nil
}

var _ retriever.InitializableRetriever = (*Retriever)(nil)
