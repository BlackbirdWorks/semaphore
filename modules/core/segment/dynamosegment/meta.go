package dynamosegment

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

var _ segment.MetaWatcher = (*Provider)(nil)

// metaEntry is what the provider read of the metadata item of one segment.
type metaEntry struct {
	// ignored lists the informational attributes that have the wrong type and are read as absent, sorted.
	ignored string
	meta    dynamoproto.Meta
	// found is true when the item exists and could be decoded.
	found bool
	// bad is true when the item exists and cannot be decoded: it is read as absent.
	bad bool
}

func metaKeyOf(name string) itemKey {
	return itemKey{pk: dynamoproto.MetaPK(name), sk: dynamoproto.SKMeta}
}

// applyMeta stores what a read of the metadata items of names found: an item that was read replaces the entry, a key
// that failed keeps the entry and makes the version of the segment an error until a read works. An item that cannot be
// decoded is read as absent and reported once, in the errors.
func (p *Provider) applyMeta(names []string, res *fetched, callerDeadline bool) []error {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	var errs []error

	for _, name := range names {
		key := metaKeyOf(name)

		if _, failed := res.failed[key]; failed {
			cause := sentinelOf(failureClass(res.class), callerDeadline)
			failure := fmt.Errorf("dynamodb segment: metadata of %q: %w", name, cause)
			p.failed[name] = failure
			errs = append(errs, failure)

			continue
		}

		delete(p.failed, name)

		old := p.meta[name]
		entry := metaEntry{}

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
				entry.ignored = ignoredOf(meta.Ignored, held.ignored)

				if entry.ignored != "" && entry.ignored != old.ignored {
					errs = append(errs, fmt.Errorf(
						"%w: segment %q: the attributes %s have the wrong type and are ignored",
						ErrBadMeta, name, entry.ignored,
					))
				}
			}
		}

		p.meta[name] = entry
		p.noteTokenLocked(name, entry.token())
	}

	return errs
}

// ignoredOf joins the names of the attributes that were ignored, sorted and without repeats.
func ignoredOf(lists ...[]string) string {
	all := slices.Concat(lists...)
	slices.Sort(all)

	return strings.Join(slices.Compact(all), ",")
}

// token is the version token of the entry: empty when the segment has no announced metadata.
func (e *metaEntry) token() string {
	if !e.found || !e.meta.HasVersion() {
		return ""
	}

	return e.meta.Token()
}

// noteTokenLocked records the version token that a segment follows. A token that differs from the one seen before, in
// either direction (a restored table lowers it, a deleted item removes it), opens the consistent window of the
// segment: for one metadata interval its members are read with a consistent read, so that a version that is seen
// implies members that are visible. The first token a provider sees opens the window too: a start whose first read
// failed, or a provider rebuilt on reload, may hold answers (in the resolver) filled under no version or an older one.
// The caller holds metaMu.
func (p *Provider) noteTokenLocked(name, token string) {
	old, seen := p.tokens[name]
	p.tokens[name] = token

	if !seen || old != token {
		p.window[name] = p.now().Add(p.windowLen)
		p.windows.Store(int64(len(p.window)))
	}
}

// noteToken is [Provider.noteTokenLocked] for the version item that a definition names.
func (p *Provider) noteToken(name, token string) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	p.noteTokenLocked(name, token)
}

// inWindow reports whether a segment of names is inside its consistent window now. A window that has ended is dropped.
func (p *Provider) inWindow(names []string) bool {
	if p.windows.Load() == 0 {
		return false
	}

	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	now := p.now()
	inside := false

	for _, name := range names {
		until, ok := p.window[name]
		if !ok {
			continue
		}

		if now.Before(until) {
			inside = true
		} else {
			delete(p.window, name)
			p.windows.Store(int64(len(p.window)))
		}
	}

	return inside
}

// readMeta reads the metadata items of names (distinct) in one call and applies them.
func (p *Provider) readMeta(
	ctx, call context.Context, classify classifier, names []string,
) (fetched, []error) {
	keys := make([]itemKey, len(names))
	for i, name := range names {
		keys[i] = metaKeyOf(name)
	}

	// the metadata is always read consistently: one small request for each interval, and a version that was seen never
	// goes back to an older one between two reads
	res := p.fetchKeys(call, classify, keys, true)
	errs := p.applyMeta(names, &res, segmentcall.CallerDeadlineOf(ctx))

	return res, errs
}

// followers are the names of the segments that follow the metadata of the writer, sorted: the only ones whose metadata
// is read (a segment with a version item of its own, or with no cache, has nothing to follow, and the status page shows
// the metadata of the segments that follow it only).
func (p *Provider) followers() []string {
	var names []string

	for name, cfg := range p.segs {
		if cfg.metaVersion && cfg.versionKey == "" {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	return names
}

// readAllMeta reads the metadata items of the segments that follow it in one call. A connection with no such segment
// reads nothing.
func (p *Provider) readAllMeta(ctx context.Context) error {
	names := p.followers()
	if len(names) == 0 {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("dynamodb segment: metadata: %w", err)
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	res, errs := p.readMeta(ctx, callCtx, p.classifierFor(ctx, callCtx), names)
	p.record(res.class)

	return errors.Join(errs...)
}

// probeKey is the key that Init reads when no segment follows the metadata: no segment can have it (a segment name
// is never empty), so the read answers absent from a table that works. It warms the client (the connection, the
// credentials) and tells a missing table or a denied read at the start.
func probeKey() itemKey { return itemKey{pk: dynamoproto.MetaPK(""), sk: "init"} }

// probe reads the table once, with a key that cannot exist, to tell at the start whether the table can be read, and
// to warm the client. It keeps nothing.
func (p *Provider) probe(ctx context.Context) error {
	if len(p.segs) == 0 {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("dynamodb segment: probe: %w", err)
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	key := probeKey()
	res := p.fetchKeys(callCtx, p.classifierFor(ctx, callCtx), []itemKey{key}, true)
	p.record(res.class)

	if _, failed := res.failed[key]; failed {
		return fmt.Errorf(
			"dynamodb segment: %w",
			sentinelOf(failureClass(res.class), segmentcall.CallerDeadlineOf(ctx)),
		)
	}

	return nil
}

// probeAccelerator reads a key that cannot exist through the DAX client, to tell whether the cluster can be reached and
// the relay may read through it. The outcome only feeds the state of the accelerator (and its log line for a failure):
// it never fails the start, the lookups report a failing cluster as unknown. A client that is still being built is no
// outcome (see [Accelerator]).
func (p *Provider) probeAccelerator(ctx context.Context) {
	if p.accel == nil || len(p.segs) == 0 || ctx.Err() != nil {
		return
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	res := p.fetchFrom(callCtx, p.accel, p.classifierFor(ctx, callCtx), []itemKey{probeKey()}, false)
	p.accelStats.record(ctx, p.now(), res.trips, res.class, res.cause)
}

// NeedsAcceleratorCheck implements [segment.AcceleratorChecker]: true while the state is not ok, and while it is ok
// but no lookup went through the cache since the last time this said false or a check was sent. A lookup that went
// through the cache is as good as a check, so the relay sends none then. A provider without segments or one that is
// closed sends none: there is nothing to read through the cache, and its state could not change.
func (p *Provider) NeedsAcceleratorCheck() bool {
	return p.accelStats != nil && len(p.segs) > 0 && !p.closed.Load() && p.accelStats.needsCheck()
}

// CheckAccelerator implements [segment.AcceleratorChecker]: one request to the DAX client, and the state after it. A
// client that is still being built is no outcome (see [Accelerator]).
func (p *Provider) CheckAccelerator(ctx context.Context) string {
	if p.accelStats == nil || !p.admit() {
		return segment.AcceleratorIdle
	}
	defer p.inflight.Done()

	p.probeAccelerator(ctx)
	p.accelStats.untouch()

	return p.accelStats.Status().State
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
		HasMembers: entry.meta.HasMembers, Pending: entry.meta.Pending != "", Stale: p.failed[name] != nil,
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
