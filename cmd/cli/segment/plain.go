package segment

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var _ segmentadmin.RoundStore = (*plainRounds)(nil)

// plainRounds is what a sync round reads on a store that has no admin port: the stamp that the last import stored, and
// the metadata of the segment as the fields version and pending. The keys that a round names belong to the Redis shape
// and are not used: the segment is the one of the session.
type plainRounds struct {
	plain Plain
	seg   store.Store
	name  string
}

// wrapPlainStoreErr marks non-sentinel store failures with [segmentadmin.ErrStore] so exit classification returns
// [helper.ExitTransport].
func wrapPlainStoreErr(action string, err error) error {
	if errors.Is(err, segmentadmin.ErrStore) ||
		errors.Is(err, segments.ErrBadMeta) ||
		errors.Is(err, segmentadmin.ErrWrongType) ||
		errors.Is(err, dynamodbstore.ErrBadOptions) ||
		errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", action, err)
	}

	return fmt.Errorf("%s: %w: %w", action, segmentadmin.ErrStore, err)
}

// Value implements [segmentadmin.RoundStore].
func (p *plainRounds) Value(ctx context.Context, _ string) (string, bool, error) {
	stamp, ok, err := p.plain.Fingerprint(ctx, p.name)
	if err != nil {
		return "", false, fmt.Errorf("fingerprint: %w", err)
	}

	return stamp, ok, nil
}

// Fields implements [segmentadmin.RoundStore].
func (p *plainRounds) Fields(ctx context.Context, key string) ([]segmentadmin.Field, bool, error) {
	meta, found, err := p.seg.Meta(ctx, key)
	if err != nil {
		return nil, false, wrapPlainStoreErr("metadata", err)
	}

	if !found && meta.Pending == "" {
		return nil, false, nil
	}

	if !found { // a change was begun and not announced before any record: the stamp must not be trusted
		return []segmentadmin.Field{{Name: "pending", Value: meta.Pending}}, true, nil
	}

	return []segmentadmin.Field{
		{Name: "version", Value: strconv.FormatInt(meta.Version, 10)}, {Name: "epoch", Value: meta.Epoch},
		{Name: "pending", Value: meta.Pending},
	}, true, nil
}

// plainStats is stat for a store with no admin port: the count is read through the writer's port, up to the limit.
// There is no lock to show and no ttl.
func (s *session) plainStats(ctx context.Context, limit int) (*segmentadmin.Stats, error) {
	if limit <= 0 {
		limit = segmentadmin.DefaultScanLimit
	}

	layout := store.LayoutSet
	if s.target.Layout == redissegment.LayoutKeys {
		layout = store.LayoutKeys
	}

	count, more, err := s.seg.Count(ctx, &store.Ref{Name: s.target.Name, Key: s.target.Key, Layout: layout}, limit)
	if err != nil {
		return nil, wrapPlainStoreErr("count", err)
	}

	out := &segmentadmin.Stats{Count: count, AtLeast: more, Exists: count > 0}

	if s.target.VersionKey != "" {
		out.Version, out.HasVersion, err = s.seg.Value(ctx, s.target.VersionKey)
		if err != nil {
			return nil, wrapPlainStoreErr("version", err)
		}
	}

	return out, nil
}
