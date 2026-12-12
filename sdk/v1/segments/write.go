package segments

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// inPlace sends the removes, then the adds: a store with a size limit then never holds more than the final list
// (which [run.checkFit] approved), so a list that fits after its removes is never refused half way.
func (r *run) inPlace(ctx context.Context) error {
	err := r.send(ctx, stateStale, true)
	if err == nil {
		err = r.send(ctx, stateNew, false)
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
		return r.plan(ctx, ids, remove)
	}

	err = r.markPending(ctx)
	if err != nil {
		return err
	}

	r.out.sent = true // from here on, a lost reply may hide a batch that was applied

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
		if !r.refused(err) && !errors.Is(err, store.ErrRefused) {
			r.hold.unproven = true // no answer about the write: the call cannot prove what it did
		}

		return fmt.Errorf("write a batch: %w", err)
	}

	if !held {
		r.hold.lostLock = true

		return ErrLockLost
	}

	return nil
}

// plan is the apply of a dry run: it asks the store which of the ids are members, in one round trip (a read: no lock,
// no write), and counts what the call would add or remove. An id counts once, however often the list names it.
func (r *run) plan(ctx context.Context, ids []string, remove bool) error {
	fresh := make([]string, 0, len(ids))

	for _, id := range ids {
		if _, again := r.planned[id]; !again {
			r.planned[id] = struct{}{}
			fresh = append(fresh, id)
		}
	}

	if len(fresh) == 0 {
		return nil
	}

	found, err := r.writer.store.Contains(ctx, &r.seg.ref, fresh)
	if err != nil {
		return fmt.Errorf("look up: %w", err)
	}

	if len(found) != len(fresh) {
		return fmt.Errorf("%w: the store answered %d of %d ids", ErrBadReply, len(found), len(fresh))
	}

	for _, member := range found {
		switch {
		case remove && member:
			r.rep.Removed++
		case !remove && !member:
			r.rep.Added++
		}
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

	err := r.markPending(ctx)
	if err != nil {
		return err
	}

	// Replace needs a live lock of the token and takes none itself: the store decides, before anything is staged.
	writes, err := r.writer.store.Replace(ctx, &r.seg.ref, &store.Replacement{
		IDs: ids, Token: r.token, BatchSize: r.writer.cfg.batch, TTL: r.writer.cfg.lockTTL,
		AllowEmpty: r.call.allowEmpty,
	})
	r.rep.Writes = writes

	if errors.Is(err, store.ErrMaybeChanged) {
		r.out.sent = true // the swap may have happened: the relays are told as for a partial change
		r.hold.unproven = true

		return r.partial(ctx, fmt.Errorf("replace the members: %w", err))
	}

	// the lock was taken over: nothing was swapped
	if errors.Is(err, store.ErrLockNotHeld) || errors.Is(err, segmentadmin.ErrLockLost) {
		r.hold.lostLock = true

		return fmt.Errorf("replace the members: %w: %w", ErrLockLost, err)
	}

	if errors.Is(err, store.ErrRefused) && !r.pend.inherited {
		r.dropPending(ctx) // the store refused the swap before it wrote anything: nothing to announce
	}

	if err != nil {
		return fmt.Errorf("replace the members: %w", err)
	}

	r.rep.Swapped = true
	r.rep.Added, r.rep.Removed = fresh, stale

	return nil
}

// nextRecord reads one record of a streaming call: it stops for a context that ended and renews the lock first, because
// the source may be slow and the lock lives a minute. The end of the input is [io.EOF], unwrapped.
func (r *run) nextRecord(ctx context.Context, src source) (segmentadmin.Record, error) {
	err := ctx.Err()
	if err != nil {
		return segmentadmin.Record{}, fmt.Errorf("stopped: %w", err)
	}

	err = r.keepLock(ctx)
	if err != nil {
		return segmentadmin.Record{}, err
	}

	rec, err := src.Next()
	if errors.Is(err, io.EOF) {
		return rec, io.EOF
	}

	if err != nil {
		return rec, fmt.Errorf("read the input: %w", err)
	}

	return rec, nil
}

// applyAll reads the list and applies it in batches, without reading the store.
func (r *run) applyAll(ctx context.Context, src source, remove bool) error {
	size := r.writer.cfg.batch * r.writer.cfg.pipeline

	flush := func() error {
		err := r.apply(ctx, r.chunk, remove)
		r.chunk = r.chunk[:0]

		return err
	}

	for {
		rec, err := r.nextRecord(ctx, src)
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return r.partial(ctx, err)
		}

		r.rep.Read++

		id, reason := r.writer.accept(r.seg, &rec)
		if reason != "" {
			r.rep.Rejected.add(reason)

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

	if r.pend.pending == "" && !r.call.dryRun {
		err = r.inheritMark(ctx) // no id was sent: a mark that an earlier call left is still announced
		if err != nil {
			return err
		}
	}

	r.rep.Unchanged = r.rep.Accepted - r.rep.Added - r.rep.Removed

	return r.complete(ctx)
}
