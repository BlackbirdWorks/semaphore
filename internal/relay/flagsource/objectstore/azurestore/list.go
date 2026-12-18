package azurestore

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

var _ objectstore.Lister = (*Store)(nil)

// marker is the change marker of a blob: its ETag, which every write changes. The listing writes the ETag with no
// quotes and the properties of one blob with them, so the quotes are dropped and both requests give the same marker.
// The size is no part of it: a read of a blob stored with Content-Encoding gzip may be decoded by the client, so the
// length of the body read is not the size that the listing gives, and the two markers would never be equal.
func marker(etag string) string {
	return strings.Trim(etag, `"`)
}

// entryOf is the entry of a blob of a listing or of a request for its properties. It reports false for a blob that a
// Get could not read (a placeholder of a folder, a name that is no valid key).
func (s *Store) entryOf(name, etag string, size *int64, modified *time.Time) (objectstore.ListEntry, bool) {
	key, ok := storekit.RelativeName(s.prefix, name)
	if !ok {
		return objectstore.ListEntry{}, false
	}

	length := int64(0)
	if size != nil {
		length = *size
	}

	return objectstore.ListEntry{
		Key: key, Marker: marker(etag), Size: length, Modified: storekit.WholeSecond(valueOrZero(modified)),
	}, true
}

// List implements [objectstore.Lister] with one List Blobs request on the container: the page has up to Limit keys (at
// most 1000) and its token is the continuation marker of the service. The marker of an entry is its ETag and size
// together, never the Content-MD5 of the blob: a rewrite of a blob with the same bytes has a new ETag, so it is read
// once more and found unchanged. The sub-folders of a delimited listing, the placeholders of folders (a blob whose name
// ends in a slash) and the directory entries of an account with a hierarchical namespace are no entries, as with Google
// Cloud Storage.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if !storekit.ValidListPrefix(s.prefix, req.Prefix) {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	ctx, cancel := context.WithTimeout(storekit.WithOneRequest(ctx), s.timeout)
	defer cancel()

	exchange := &azureExchange{}

	items, next, err := s.listPage(context.WithValue(ctx, exchangeKey{}, exchange), &req)
	if err != nil {
		return objectstore.ListPage{}, classifyAzure(ctx, err, false, exchange)
	}

	page := objectstore.ListPage{Entries: make([]objectstore.ListEntry, 0, len(items)), Next: next}

	for _, item := range items {
		if item == nil || item.Name == nil || item.Properties == nil {
			continue
		}

		if isDirectory(item.Metadata) {
			continue
		}

		etag := ""
		if item.Properties.ETag != nil {
			etag = string(*item.Properties.ETag)
		}

		entry, ok := s.entryOf(*item.Name, etag, item.Properties.ContentLength, item.Properties.LastModified)
		if ok {
			page.Entries = append(page.Entries, entry)
		}
	}

	if next != "" {
		err = storekit.CheckNextToken(req.Token, next)
		if err != nil {
			return objectstore.ListPage{}, fmt.Errorf("list blobs: %w", err)
		}
	}

	return page, nil
}

// listPage asks the service for one page of blobs.
func (s *Store) listPage(ctx context.Context, req *objectstore.ListRequest) ([]*container.BlobItem, string, error) {
	prefix := storekit.CloudListPrefix(s.prefix, req.Prefix)
	size := storekit.PageSize32(req.Limit)

	var token *string
	if req.Token != "" {
		token = &req.Token
	}

	if req.Delimiter != "" {
		pager := s.container.NewListBlobsHierarchyPager(req.Delimiter, &container.ListBlobsHierarchyOptions{
			Prefix: &prefix, Marker: token, MaxResults: &size, Include: withMetadata(),
		})

		resp, err := pager.NextPage(ctx)
		if err != nil {
			return nil, "", fmt.Errorf("list blobs: %w", err)
		}

		return resp.Segment.BlobItems, markerOf(resp.NextMarker), nil
	}

	pager := s.container.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{
		Prefix: &prefix, Marker: token, MaxResults: &size, Include: withMetadata(),
	})

	resp, err := pager.NextPage(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("list blobs: %w", err)
	}

	return resp.Segment.BlobItems, markerOf(resp.NextMarker), nil
}

// withMetadata asks for the metadata of every blob: it tells the directories of an account with a hierarchical
// namespace from the files.
func withMetadata() container.ListBlobsInclude { return container.ListBlobsInclude{Metadata: true} }

// isDirectory reports whether the blob is the directory entry of an account with a hierarchical namespace (a blob with
// the metadata hdi_isfolder set to true): it holds no flag file, and a Get of it returns no content.
func isDirectory(metadata map[string]*string) bool {
	for name, value := range metadata {
		if strings.EqualFold(name, "hdi_isfolder") && value != nil && strings.EqualFold(*value, "true") {
			return true
		}
	}

	return false
}

func markerOf(next *string) string {
	if next == nil {
		return ""
	}

	return *next
}

// CanHead implements [objectstore.Lister]: Get Blob Properties describes one blob.
func (*Store) CanHead() bool { return true }

// Head implements [objectstore.Lister] with one Get Blob Properties request: the entry has the marker, size and
// modification time that a listing gives for the same blob.
func (s *Store) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	if !storekit.ValidCloudName(s.prefix, key) {
		return objectstore.ListEntry{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	ctx, cancel := context.WithTimeout(storekit.WithOneRequest(ctx), s.timeout)
	defer cancel()

	exchange := &azureExchange{}

	props, err := s.container.NewBlobClient(storekit.CloudName(s.prefix, key)).
		GetProperties(context.WithValue(ctx, exchangeKey{}, exchange), nil)
	if err != nil {
		return objectstore.ListEntry{}, classifyAzure(ctx, err, false, exchange)
	}

	etag := ""
	if props.ETag != nil {
		etag = string(*props.ETag)
	}

	entry, _ := s.entryOf(storekit.CloudName(s.prefix, key), etag, props.ContentLength, props.LastModified)

	return entry, nil
}
