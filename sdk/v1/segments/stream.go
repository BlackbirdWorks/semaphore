package segments

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// ErrStagingLost is returned by a streamed call whose staging set vanished while it ran (it expired, or was removed by
// hand): nothing more was written, because without it every member would look like one to remove. The call can be run
// again.
var ErrStagingLost = errors.New("segments: the staging set of the call is gone: nothing more was written, run it again")

// stagingTTL is the life of the staging set of a streamed call; every batch of the first phase pushes it forward.
const stagingTTL = time.Hour

// SetStream makes the members of the segment exactly the given list, for a list that is too large to hold: the input
// is read once, a batch at a time ([WithBatchSize]), and the batches run up to [WithConcurrency] at once, so that no
// more than batch size times (concurrency plus one) members are in memory, and the segment is never read whole into
// memory either. The end state is that of [Writer.Set].
//
// It works in two phases. First every batch of the input is recorded in a staging set in the store (one temporary key
// in the slot of the segment, one round trip for each batch, removed at the end of the call, also when it fails or
// its context ends, and expiring after an hour at the latest). Then the writer compares the segment with it, page by
// page: the staged ids that the segment lacks are added first, then the members that are not staged are removed, so a
// member that the list names is never missing while the call runs. Both layouts and both modes work the same way: a
// snapshot segment is announced once, at the end, and only when something changed; a lookup segment is not announced.
//
// With [WithDryRun] nothing of the segment is written: the call only uses the staging set (and so takes the lock of
// the segment, as a write does) and the report holds the counts (Added, Removed, Unchanged). To list the ids, give
// [WithOnAdded] and [WithOnRemoved]. A call is safe to run again after a failure or a cancel: it ends in the same
// state.
//
// The first error of a batch ends the call; the report holds what was done until then. A store with no staging set
// (DynamoDB) returns [store.ErrNoStaging]. An input that yields an error ends the call with it, except [Reject].
//
// Errors: as [Writer.Set], [ErrStagingLost] and the error of the input.
func (w *Writer) SetStream(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	src := newSeqSource(members)
	defer src.stop()

	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	r.kind.streamed = true

	ctx, err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	defer func() { _ = r.unlock(ctx) }()
	defer r.unstage(ctx)

	err = r.setStreamed(ctx, src)

	return r.rep, r.lostErr(err)
}

// unstage removes the staging set, on a context of its own: best effort, the life of the key ends it otherwise.
func (r *run) unstage(ctx context.Context) {
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	_ = r.writer.store.Unstage(fctx, &r.seg.ref, r.token)
}

func (r *run) setStreamed(ctx context.Context, src source) error {
	staging, err := r.writer.store.Staging(&r.seg.ref, r.token)
	if err != nil {
		return fmt.Errorf("stage: %w", err)
	}

	err = r.observe(ctx)
	if err != nil {
		return err
	}

	err = r.fan(ctx, r.inputBatches(ctx, src), r.stage)
	if err != nil {
		return r.partial(ctx, err)
	}

	if r.rep.Accepted == 0 && !r.call.allowEmpty {
		return ErrEmptyInput
	}

	unique := int64(0)

	if r.rep.Accepted > 0 {
		unique, _, err = r.writer.store.Count(ctx, staging, math.MaxInt)
		if err != nil {
			return fmt.Errorf("count the staged members: %w", err)
		}
	}

	r.rep.Duplicates = r.rep.Accepted - unique

	// the adds first, so that a member that the list names is never missing while the call runs
	err = r.fan(ctx, r.scanBatches(ctx, staging), func(ctx context.Context, ids []string) error {
		return r.compareBatch(ctx, ids, staging, false)
	})
	if err == nil {
		err = r.fan(ctx, r.scanBatches(ctx, &r.seg.ref), func(ctx context.Context, ids []string) error {
			return r.compareBatch(ctx, ids, staging, true)
		})
	}

	if err != nil {
		return r.partial(ctx, err)
	}

	r.rep.Unchanged = unique - r.rep.Added
	if r.call.dryRun {
		return nil
	}

	if r.rep.Added+r.rep.Removed == 0 {
		return r.reconcile(ctx) // nothing to write; a signal that was lost earlier is sent now
	}

	return r.complete(ctx)
}

// stage records a batch of the input in the staging set.
func (r *run) stage(ctx context.Context, ids []string) error {
	err := r.writer.store.Stage(ctx, r.lease(), ids, stagingTTL)
	if err != nil {
		r.mu.Lock()
		defer r.mu.Unlock()

		if r.refused(err) {
			return fmt.Errorf("%w: stage a batch: %w", ErrLockLost, err)
		}

		return fmt.Errorf("stage a batch: %w", err)
	}

	r.mu.Lock()
	r.rep.Writes++
	r.mu.Unlock()

	return nil
}

// compareBatch handles a batch of the second phase. With remove false the ids are staged ids: those that the segment
// lacks are added. With remove true they are members of the segment: those that are not staged are removed.
func (r *run) compareBatch(ctx context.Context, ids []string, staging *store.Ref, remove bool) error {
	against := &r.seg.ref

	if remove {
		against = staging
	}

	found, err := r.writer.store.Contains(ctx, against, ids)
	if err != nil {
		return fmt.Errorf("look up: %w", err)
	}

	if len(found) != len(ids) {
		return fmt.Errorf("%w: the store answered %d of %d ids", ErrBadReply, len(found), len(ids))
	}

	todo := make([]string, 0, len(ids))

	for i, id := range ids {
		if !found[i] { // not in the segment (add), or not staged (remove)
			todo = append(todo, id)
		}
	}

	if len(todo) == 0 {
		return nil
	}

	if remove && r.rep.Accepted > 0 {
		err = r.stagingAlive(ctx, staging)
		if err != nil {
			return err
		}
	}

	err = r.report(todo, remove)
	if err != nil {
		return err
	}

	if r.call.dryRun {
		r.mu.Lock()
		defer r.mu.Unlock()

		if remove {
			r.rep.Removed += int64(len(todo))
		} else {
			r.rep.Added += int64(len(todo))
		}

		return nil
	}

	return r.apply(ctx, todo, remove)
}

// stagingAlive refuses to remove anything when the staging set is gone: it would make every member look unlisted.
func (r *run) stagingAlive(ctx context.Context, staging *store.Ref) error {
	n, _, err := r.writer.store.Count(ctx, staging, 1)
	if err != nil {
		return fmt.Errorf("check the staged members: %w", err)
	}

	if n == 0 {
		return ErrStagingLost
	}

	return nil
}

// report hands ids to the callback of the call, one batch at a time.
func (r *run) report(ids []string, remove bool) error {
	hook := r.call.onAdded
	if remove {
		hook = r.call.onRemoved
	}

	if hook == nil {
		return nil
	}

	r.cbMu.Lock()
	defer r.cbMu.Unlock()

	err := hook(ids)
	if err != nil {
		return fmt.Errorf("report the ids: %w", err)
	}

	return nil
}

// inputBatches reads the input and gives the accepted ids in batches of the size of the writer. The batch slices are
// the callee's own: a new one is made for each.
func (r *run) inputBatches(ctx context.Context, src source) func(emit func([]string) error) error {
	size := r.writer.cfg.batch

	return func(emit func([]string) error) error {
		batch := make([]string, 0, size)

		for {
			rec, err := r.nextRecord(ctx, src)
			if errors.Is(err, io.EOF) {
				break
			}

			if err != nil {
				return err
			}

			r.rep.Read++

			id, reason := r.writer.accept(r.seg, &rec)
			if reason != "" {
				r.rep.Rejected.add(reason)

				continue
			}

			r.rep.Accepted++

			batch = append(batch, id)

			if len(batch) < size {
				continue
			}

			err = emit(batch)
			if err != nil {
				return err
			}

			batch = make([]string, 0, size)
		}

		if len(batch) == 0 {
			return nil
		}

		return emit(batch)
	}
}

// scanBatches reads a segment with the scan of the store and gives its ids in batches of the size of the writer.
func (r *run) scanBatches(ctx context.Context, ref *store.Ref) func(emit func([]string) error) error {
	size := r.writer.cfg.batch

	return func(emit func([]string) error) error {
		err := r.writer.store.Scan(ctx, ref, func(ids []string) error {
			for chunk := range slices.Chunk(ids, size) {
				err := emit(slices.Clone(chunk))
				if err != nil {
					return err
				}
			}

			err := r.keepLock(ctx)
			if err != nil {
				return err
			}

			err = ctx.Err()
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
}

// fan runs produce, which hands batches to emit, and gives each batch to one of the workers of the writer, which run
// work up to the concurrency of the writer at once. emit waits for a free worker, so the producer is held back and at
// most one batch for each worker plus the one it fills are in memory. The first error of a worker stops the producer
// and the other workers, and is returned.
func (r *run) fan(
	ctx context.Context,
	produce func(emit func([]string) error) error,
	work func(ctx context.Context, ids []string) error,
) error {
	cctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		batch = make(chan []string)
	)

	fail := func(err error) {
		once.Do(func() {
			first = err

			cancel(err)
		})
	}

	for range r.writer.cfg.concurrency {
		wg.Go(func() {
			for ids := range batch {
				if cctx.Err() != nil {
					continue // drain: the call is over
				}

				err := work(cctx, ids)
				if err != nil {
					fail(err)
				}
			}
		})
	}

	emit := func(ids []string) error {
		select {
		case batch <- ids:
			return nil
		case <-cctx.Done():
			return fmt.Errorf("stopped: %w", context.Cause(cctx))
		}
	}

	perr := produce(emit)

	close(batch)
	wg.Wait()

	if first != nil {
		return first
	}

	return perr
}
