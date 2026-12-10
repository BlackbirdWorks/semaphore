package segments

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// Source gives the members of a call one at a time, and [io.EOF] at the end. [NewSource] makes one of a slice;
// [segmentadmin.NewReader] reads lines or CSV from a file or a pipe.
type Source = segmentadmin.Source

// NewSource returns a [Source] of ids that are already separated.
func NewSource(ids []string) *segmentadmin.SliceSource { return segmentadmin.NewSliceSource(ids) }

// member states of the map that a diff builds.
const (
	stateStale uint8 = iota // in the store, not in the list: to remove
	stateKept               // in the store and in the list
	stateNew                // in the list, not in the store: to add
)

// run is the state of one call that writes.
type run struct {
	writer  *Writer
	seg     *segment
	rep     *Report
	members map[string]uint8
	token   string
	chunk   []string
	call    callConfig
	locked  bool
	sent    bool
}

func (w *Writer) begin(name string, calls []CallOption) (*run, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	r := &run{writer: w, seg: seg, rep: &Report{}, members: map[string]uint8{}}

	for _, opt := range calls {
		if opt != nil {
			opt(&r.call)
		}
	}

	r.rep.DryRun = r.call.dryRun

	r.token, err = newToken(tokenBytes)
	if err != nil {
		return nil, err
	}

	return r, nil
}

// Set makes the members of the segment exactly the given list: it reads what the store holds, compares, and sends
// only what differs, under the lock of the segment. The same list again writes nothing and announces nothing.
func (w *Writer) Set(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	return w.SetFrom(ctx, name, NewSource(members), opts...)
}

// SetFrom is [Writer.Set] for a source that streams the members.
func (w *Writer) SetFrom(ctx context.Context, name string, src Source, opts ...CallOption) (*Report, error) {
	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	err = r.diff(ctx, src)

	r.unlock(ctx)

	return r.rep, err
}

// Add adds members to the segment and leaves the others as they are.
func (w *Writer) Add(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	return w.change(ctx, name, members, false, opts)
}

// Remove takes members out of the segment and leaves the others as they are.
func (w *Writer) Remove(ctx context.Context, name string, members []string, opts ...CallOption) (*Report, error) {
	return w.change(ctx, name, members, true, opts)
}

func (w *Writer) change(
	ctx context.Context, name string, members []string, remove bool, opts []CallOption,
) (*Report, error) {
	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	err = r.applyAll(ctx, NewSource(members), remove)

	r.unlock(ctx)

	return r.rep, err
}

// start takes the lock (not for a dry run: nothing is written).
func (r *run) start(ctx context.Context) error {
	if r.call.dryRun {
		return nil
	}

	var held bool

	err := r.writer.retry(ctx, func() error {
		var lockErr error

		held, lockErr = r.writer.store.Lock(ctx, &r.seg.ref, r.token, r.writer.cfg.lockTTL)
		if lockErr != nil {
			return fmt.Errorf("lock: %w", lockErr)
		}

		return nil
	})
	if err != nil {
		r.locked = true // it may have been taken: release it by token
		r.unlock(ctx)

		return fmt.Errorf("take the lock: %w", err)
	}

	if !held {
		return ErrWriterRunning
	}

	r.locked = true

	return nil
}

// unlock releases the lock, on a context of its own: the one of the call may be the failure.
func (r *run) unlock(ctx context.Context) {
	if !r.locked {
		return
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	_ = r.writer.store.Unlock(cctx, &r.seg.ref, r.token) // the ttl removes a lock that stays

	r.locked = false
}

// accept normalises an id as the relay does before a lookup. An id with a control character is rejected.
func (w *Writer) accept(rec *segmentadmin.Record) (string, segmentadmin.Reason) {
	if rec.Reason != "" {
		return "", rec.Reason
	}

	id, ok := resolver.NormalizeID(w.cfg.normalize, rec.ID)

	switch {
	case !ok:
		return "", segmentadmin.ReasonInvalid
	case id == "":
		return "", segmentadmin.ReasonEmpty
	case w.cfg.maxID > 0 && len(id) > w.cfg.maxID:
		return "", segmentadmin.ReasonTooLong
	case strings.ContainsFunc(id, unicode.IsControl):
		return "", segmentadmin.ReasonInvalid
	}

	return id, ""
}

func (r *run) diff(ctx context.Context, src Source) error {
	err := r.readStore(ctx)
	if err != nil {
		return err
	}

	err = r.readInput(ctx, src)
	if err != nil {
		return err
	}

	if r.rep.Accepted == 0 && !r.call.allowEmpty {
		return ErrEmptyInput
	}

	var stale, fresh int64

	for _, state := range r.members {
		switch state {
		case stateStale:
			stale++
		case stateNew:
			fresh++
		}
	}

	r.rep.Unchanged = int64(len(r.members)) - stale - fresh

	switch {
	case stale+fresh == 0:
		return nil // nothing to do: no write, no signal
	case r.call.dryRun:
		r.rep.Added, r.rep.Removed = fresh, stale

		return nil
	case r.swapWanted(stale, fresh):
		err = r.swap(ctx, stale, fresh)
	default:
		err = r.inPlace(ctx)
	}

	if err != nil {
		return err
	}

	return r.complete(ctx, &store.MetaWrite{Members: r.rep.Unchanged + r.rep.Added})
}

// swapWanted tells whether the changed share is large enough for a whole replacement: a snapshot set only.
func (r *run) swapWanted(stale, fresh int64) bool {
	share := r.writer.cfg.swapShare

	return share > 0 && r.seg.mode == ModeSnapshot && r.seg.ref.Layout == LayoutSet &&
		float64(stale+fresh) >= share*float64(len(r.members))
}

// readStore puts every member of the store in the map, as one that the list has not named yet.
func (r *run) readStore(ctx context.Context) error {
	err := r.writer.store.Scan(ctx, &r.seg.ref, func(ids []string) error {
		for _, id := range ids {
			r.members[id] = stateStale
		}

		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("stopped: %w", err)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("read the segment: %w", err)
	}

	return nil
}

// readInput marks the members that the list names.
func (r *run) readInput(ctx context.Context, src Source) error {
	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("stopped: %w", err)
		}

		rec, err := src.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return fmt.Errorf("read the input: %w", err)
		}

		r.rep.Read++

		id, reason := r.writer.accept(&rec)
		if reason != "" {
			r.rep.Rejected.Add(reason)

			continue
		}

		r.rep.Accepted++

		switch state, found := r.members[id]; {
		case !found:
			r.members[id] = stateNew
		case state == stateStale:
			r.members[id] = stateKept
		default:
			r.rep.Duplicates++
		}
	}
}

// inPlace sends the adds, then the removes.
func (r *run) inPlace(ctx context.Context) error {
	err := r.send(ctx, stateNew, false)
	if err == nil {
		err = r.send(ctx, stateStale, true)
	}

	if err != nil {
		return r.partial(ctx, err)
	}

	return nil
}

// send sends the members in a state, a pipeline of batches at a time.
func (r *run) send(ctx context.Context, state uint8, remove bool) error {
	size := r.writer.cfg.batch * r.writer.cfg.pipeline
	r.chunk = r.chunk[:0]

	for id, got := range r.members {
		if got != state {
			continue
		}

		r.chunk = append(r.chunk, id)

		if len(r.chunk) < size {
			continue
		}

		err := r.apply(ctx, r.chunk, remove)
		if err != nil {
			return err
		}

		r.chunk = r.chunk[:0]
	}

	return r.apply(ctx, r.chunk, remove)
}

// apply sends ids as batches in one pipeline.
func (r *run) apply(ctx context.Context, ids []string, remove bool) error {
	if len(ids) == 0 {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("stopped: %w", err)
	}

	if r.call.dryRun {
		return nil
	}

	r.sent = true // from here on, a lost reply may hide a batch that was applied

	batches := slices.Collect(slices.Chunk(ids, r.writer.cfg.batch))
	for i := range batches {
		batches[i] = slices.Clone(batches[i]) // the pipeline of the adapter must not see the chunk change
	}

	changed, held, err := r.writer.store.Apply(ctx, &r.seg.ref, &store.Change{
		Token: r.token, Batches: batches, TTL: r.writer.cfg.lockTTL, Remove: remove,
	})
	r.rep.Writes += int64(len(batches))

	if remove {
		r.rep.Removed += changed
	} else {
		r.rep.Added += changed
	}

	if err != nil {
		return fmt.Errorf("write a batch: %w", err)
	}

	if !held {
		return ErrLockLost
	}

	return nil
}

// swap replaces the set with the ids of the map in one step.
func (r *run) swap(ctx context.Context, stale, fresh int64) error {
	ids := func(yield func(string) bool) {
		for id, state := range r.members {
			if state != stateStale && !yield(id) {
				return
			}
		}
	}

	err := r.writer.store.Replace(ctx, &r.seg.ref, &store.Replacement{
		IDs: ids, Token: r.token, BatchSize: r.writer.cfg.batch, TTL: r.writer.cfg.lockTTL,
		AllowEmpty: r.call.allowEmpty,
	})
	if err != nil {
		return fmt.Errorf("replace the members: %w", err)
	}

	r.rep.Swapped = true
	r.rep.Added, r.rep.Removed = fresh, stale
	r.rep.Writes = (r.rep.Unchanged+fresh+int64(r.writer.cfg.batch)-1)/int64(r.writer.cfg.batch) + 1

	return nil
}

// partial is the end of a call that stopped after a batch was sent: the relays are told, on a context of its own.
func (r *run) partial(ctx context.Context, err error) error {
	if !r.sent {
		return err
	}

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	announceErr := r.announce(fctx)

	return fmt.Errorf("%w: %d added and %d removed were confirmed: %w",
		ErrPartial, r.rep.Added, r.rep.Removed, errors.Join(err, announceErr))
}

// complete announces a change that was applied and records it, on a context of its own.
func (r *run) complete(ctx context.Context, meta *store.MetaWrite) error {
	if r.call.dryRun || r.rep.Added+r.rep.Removed == 0 {
		return nil // nothing changed: the relay has nothing to learn
	}

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	announceErr := r.announce(fctx)
	metaErr := r.writeMeta(fctx, meta)

	return errors.Join(announceErr, metaErr)
}

// announce writes a new value to the version key of a snapshot segment. The value is the time, a dot and 16 random
// hex characters, so that two writes never leave the same value: a relay that compares it always sees a change.
func (r *run) announce(ctx context.Context) error {
	if r.seg.mode != ModeSnapshot || r.seg.versionKey == "" {
		return nil
	}

	suffix, err := newToken(versionBytes)
	if err != nil {
		return err
	}

	version := stamp() + "." + suffix

	err = r.writer.retry(ctx, func() error {
		return r.writer.store.Announce(ctx, r.seg.versionKey, version)
	})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNotAnnounced, err)
	}

	r.rep.Version = version

	return nil
}

func (r *run) writeMeta(ctx context.Context, meta *store.MetaWrite) error {
	meta.UpdatedAt = stamp()
	meta.Layout, meta.Mode = string(r.seg.ref.Layout), string(r.seg.mode)

	version, err := r.writer.store.WriteMeta(ctx, r.seg.metaKey, meta)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMetaNotWritten, err)
	}

	r.rep.MetaVersion = version

	return nil
}

// applyAll reads the list and applies it in batches, without reading the store.
func (r *run) applyAll(ctx context.Context, src Source, remove bool) error {
	size := r.writer.cfg.batch * r.writer.cfg.pipeline

	flush := func() error {
		err := r.apply(ctx, r.chunk, remove)
		r.chunk = r.chunk[:0]

		return err
	}

	for {
		err := ctx.Err()
		if err != nil {
			return r.partial(ctx, fmt.Errorf("stopped: %w", err))
		}

		rec, err := src.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return r.partial(ctx, fmt.Errorf("read the input: %w", err))
		}

		r.rep.Read++

		id, reason := r.writer.accept(&rec)
		if reason != "" {
			r.rep.Rejected.Add(reason)

			continue
		}

		r.rep.Accepted++
		r.chunk = append(r.chunk, id)

		if len(r.chunk) >= size {
			err = flush()
			if err != nil {
				return r.partial(ctx, err)
			}
		}
	}

	err := flush()
	if err != nil {
		return r.partial(ctx, err)
	}

	changed := r.rep.Added + r.rep.Removed
	r.rep.Unchanged = r.rep.Accepted - changed

	return r.complete(ctx, &store.MetaWrite{Members: r.rep.Added - r.rep.Removed, Relative: true})
}

// Bump announces the segment again without a change of members: it writes a new value to the version key, when a
// snapshot definition has one, and counts the metadata up. Use it when a call returned [ErrNotAnnounced] or
// [ErrMetaNotWritten].
func (w *Writer) Bump(ctx context.Context, name string) (*Report, error) {
	r, err := w.begin(name, nil)
	if err != nil {
		return nil, err
	}

	err = r.announce(ctx)
	if err != nil {
		return r.rep, err
	}

	err = r.writeMeta(ctx, &store.MetaWrite{Relative: true})

	return r.rep, err
}
