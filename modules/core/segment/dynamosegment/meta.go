package dynamosegment

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
)

var _ segment.MetaWatcher = (*Provider)(nil)

// metaEntry is what the provider read of the metadata item of one segment.
type metaEntry struct {
	// at is when the item was read, on the monotonic clock.
	at   time.Time
	meta dynamoproto.Meta
	// read is true once a read of the item completed: the segment is then known to be managed (found) or not.
	read bool
	// found is true when the item exists and could be decoded.
	found bool
	// bad is true when the item exists and cannot be decoded: it is read as absent.
	bad bool
}

// stale tells that the entry must be read again by a call of Contains.
func (e *metaEntry) stale(now time.Time, interval time.Duration) bool {
	return !e.read || now.Sub(e.at) >= interval
}

func metaKeyOf(name string) itemKey {
	return itemKey{pk: dynamoproto.MetaPK(name), sk: dynamoproto.SKMeta}
}

// entryOf returns the held entry of a segment.
func (p *Provider) entryOf(name string) metaEntry {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	return p.meta[name]
}

// applyMeta stores what a read of the metadata items of names found: an item that was read replaces the entry, a key
// that failed keeps the entry and makes the version of the segment an error until a read works. An item that cannot be
// decoded is read as absent and reported once, in the errors.
func (p *Provider) applyMeta(names []string, res *fetched) []error {
	readAt := clock.Mono()

	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	var errs []error

	for _, name := range names {
		key := metaKeyOf(name)

		if _, failed := res.failed[key]; failed {
			cause := sentinelOf(max(res.class, ClassUnavailable), false)
			failure := fmt.Errorf("dynamodb segment: metadata of %q: %w", name, cause)
			p.failed[name] = failure
			errs = append(errs, failure)

			continue
		}

		delete(p.failed, name)

		old := p.meta[name]
		entry := metaEntry{at: readAt, read: true}

		if held, ok := res.items[key]; ok {
			meta, err := dynamoproto.DecodeMeta(held.raw)

			switch {
			case err != nil || held.bad || len(held.ids) > 0:
				entry.bad = true

				if !old.bad {
					errs = append(
						errs,
						fmt.Errorf("%w: segment %q: read as a segment with no metadata", ErrBadMeta, name),
					)
				}
			default:
				entry.found, entry.meta = true, meta
			}
		}

		p.meta[name] = entry
	}

	return errs
}

// readMeta reads the metadata items of names (distinct) in one call and applies them.
func (p *Provider) readMeta(call context.Context, classify classifier, names []string) (fetched, []error) {
	keys := make([]itemKey, len(names))
	for i, name := range names {
		keys[i] = metaKeyOf(name)
	}

	res := p.fetchKeys(call, classify, keys, p.consistent)
	errs := p.applyMeta(names, &res)

	return res, errs
}

// readAllMeta reads the metadata items of every segment of the provider in one call.
func (p *Provider) readAllMeta(ctx context.Context) error {
	names := slices.Sorted(maps.Keys(p.segs))
	if len(names) == 0 {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("dynamodb segment: metadata: %w", err)
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	res, errs := p.readMeta(callCtx, p.classifierFor(ctx, callCtx), names)
	p.record(res.class)

	return errors.Join(errs...)
}

// RefreshMeta implements [segment.MetaWatcher]: the metadata items of every segment of the connection, one
// BatchGetItem. A segment with no item is unmanaged, an item that cannot be decoded is read as absent and reported
// once with [ErrBadMeta]. A failure is returned and keeps what was read before for [Provider.MetaOf], but the version
// of the segments whose read failed is that error until a pass works.
func (p *Provider) RefreshMeta(ctx context.Context) error {
	if !p.admit() {
		return ErrClosed
	}
	defer p.inflight.Done()

	return p.readAllMeta(ctx)
}

// MetaOf implements [segment.MetaWatcher]: the metadata that the last read found for the segment, marked Stale while
// the read of the last pass failed.
func (p *Provider) MetaOf(name string) (segment.SDKMeta, bool) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	entry, ok := p.meta[name]
	if !ok || !entry.found {
		return segment.SDKMeta{}, false
	}

	return segment.SDKMeta{
		UpdatedAt: entry.meta.UpdatedAt, Version: entry.meta.Version, Members: entry.meta.Members,
		HasMembers: entry.meta.HasMembers, Pending: entry.meta.Pending != "", Generation: entry.meta.Gen,
		Stale: p.failed[name] != nil,
	}, true
}

// metaVersion is the version token of a segment that follows the metadata: false when it has no announced metadata,
// and the error of the read when the read of this pass failed.
func (p *Provider) metaVersion(name string) (string, bool, error) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	failure := p.failed[name]
	if failure != nil {
		return "", false, failure
	}

	entry := p.meta[name]
	if !entry.found || !entry.meta.HasVersion() {
		return "", false, nil
	}

	return entry.meta.Token(), true, nil
}
