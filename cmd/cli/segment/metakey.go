package segment

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// metaKey is the key of the metadata of a segment under a key prefix (empty means the default prefix).
func metaKey(prefix, name string) string { return redisproto.MetaKey(prefix, name) }

// readMeta reads the metadata at a key; found is false when the segment has none yet.
func readMeta(ctx context.Context, backend segments.Store, key string) (segments.Meta, bool, error) {
	meta, ok, err := backend.Meta(ctx, key)
	if err != nil {
		return segments.Meta{}, ok, fmt.Errorf("record at %s: %w", key, err)
	}

	return meta, ok, nil
}
