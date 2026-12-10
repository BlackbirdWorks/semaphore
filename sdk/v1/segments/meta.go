package segments

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// Meta is what the writer records about a segment after every change: a hash at [MetaKey] with the fields version
// (a counter that grows by one for each change), updatedAt (UTC, RFC 3339), members, layout and mode. It is
// [redisproto.Meta], so a reader that has no writer decodes it with [redisproto.DecodeMeta].
type Meta = redisproto.Meta

// pairWidth is the items of a name and a value.
const pairWidth = 2

// ErrBadMeta is returned by [ReadMeta] for a metadata hash that cannot be read.
var ErrBadMeta = redisproto.ErrBadMeta

// Store is the port of a store adapter, see package store.
type Store = store.Store

// MetaKey is the key of the metadata of a segment under a key prefix (empty means the default prefix). It is
// [redisproto.MetaKey].
func MetaKey(prefix, name string) string { return redisproto.MetaKey(prefix, name) }

// ReadMeta reads the metadata at a key (see [MetaKey]); found is false when the segment has none, because no change
// was made through a writer yet.
func ReadMeta(ctx context.Context, backend Store, key string) (Meta, bool, error) {
	fields, ok, err := backend.Meta(ctx, key)
	if err != nil {
		return Meta{}, false, fmt.Errorf("read the metadata: %w", err)
	}

	if !ok {
		return Meta{}, false, nil
	}

	pairs := make([]string, 0, len(fields)*pairWidth)
	for _, field := range fields {
		pairs = append(pairs, field.Name, field.Value)
	}

	meta, err := redisproto.DecodeMeta(pairs)
	if err != nil {
		return Meta{}, true, fmt.Errorf("read the metadata: %w", err)
	}

	return meta, true, nil
}
