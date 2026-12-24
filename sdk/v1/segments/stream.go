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

	"github.com/blackbirdworks/semaphore/internal/segseam"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// lockTries is how often a streamed call tries for the short lock that it needs at its start and its end.
const lockTries = 5

const (
	streamCheck streamKind = iota
	streamAdd
	streamRemove
)

// BatchResult is what one batch of a streamed call found and did. It is handed to [WithOnBatch] as the batch ends.
// The id slices are the batch's own (at most [WithBatchSize] ids): the SDK keeps none of them, so the caller may log,
// write or keep them.
type BatchResult struct {
	// Err is the error that ended the batch, nil for a batch that went through.
	Err error
	// PresentIDs are the ids of the batch that are members of the segment, as the store holds them (normalised).
	PresentIDs []string
	// MissingIDs are the ids of the batch that are not members.
	MissingIDs []string
	// Duration is how long the batch took, from its check to its end.
	Duration time.Duration
	// Index is the number of the batch, from zero, given as a worker starts it: one number for each batch, never
	// repeated. Under concurrency results arrive out of order, and a batch that was cut later may start first.
	Index int
	// Size is the number of ids that the batch was cut with, repeated ids included.
	Size int
	// Present and Missing count the ids of the batch (repeats removed) that are, and are not, members of the segment.
	Present int
	Missing int
	// Added is how many members the batch added ([Writer.AddStream]), Removed how many it removed
	// ([Writer.RemoveStream]). For [Writer.CheckStream] and a dry run they are what the real call would change (the
	// ids that are missing, the ids that are present).
	Added   int64
	Removed int64
}

type streamKind uint8

// swapCounts are what the batches of a swap found in the live segment.
type swapCounts struct{ present, missing int64 }

// inputFailure holds the error that ended an input.
type inputFailure struct{ err error }

// CheckStream says, for a list that is too large to hold, which of its ids are members of the segment, and writes
// nothing: no lock, no mark, no write, only reads, so it works on a read-only replica too. The input is read once and
// cut into batches of [WithBatchSize] ids (default [DefaultBatchSize]); up to [WithConcurrency] batches run at once,
// and each one asks the store in one pipelined round trip. Give [WithOnBatch] to get the result of each batch as it
// ends.
//
// At most batch size times (concurrency plus one) ids are in memory at a time: one batch for each worker and the one
// that is being read. The Report holds counts only: Unchanged is the ids that are members, Added is the ids that
// [Writer.AddStream] would add, and Rejected the lines that were not ids. An id that the list names twice in one batch
// is checked once there (and counted in Duplicates); in two batches it is checked twice.
//
// When a batch fails, no new batch is started, the batches that run finish, and the call returns the first error with
// the totals of what was done. The call writes nothing, so it can simply be run again.
//
// Errors: [ErrUnknownSegment], [ErrStore], [ErrBadReply], and the error of the input.
func (w *Writer) CheckStream(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	return w.streamed(ctx, name, members, opts, streamCheck)
}

// AddStream adds the ids of a list that is too large to hold to the segment: each batch is checked in the store (one
// pipelined round trip) and the missing ids are added (another one), so it reports for each batch which ids were new.
// It works as [Writer.CheckStream] for the input, the batches, the concurrency, the memory bound and [WithOnBatch].
//
// Here, unlike [Writer.AddFrom] and the other writes, the writer holds no lock while the batches run: two writers on
// one segment at the same time interleave, and each member ends as the last of them left it. Re-running converges. The
// lock is taken for a moment at the start (to set the pending mark) and at the end, to announce: a snapshot segment is
// announced once, at the end, and only when something changed; a lookup segment is not announced. When the end cannot
// take the lock the error matches [ErrNotAnnounced]: call [Writer.Bump].
//
// When a batch fails, no new batch is started, the batches that run finish, and the call returns the first error with
// the totals so far, after it has announced what was written (the error then matches [ErrPartial]). Every batch is
// idempotent, so the same call again finishes the work. A store that cannot write without a lock (DynamoDB) returns
// [store.ErrNoUnlockedWrite]: use [Writer.AddFrom] there. With [WithDryRun] it checks every batch and writes nothing
// (no lock either), and reports the counts that the real call would (Added is the ids that are missing).
//
// Errors: as [Writer.CheckStream], [ErrReadOnly], [ErrNoPermission], [ErrWriterRunning], [ErrPartial] and
// [ErrNotAnnounced].
func (w *Writer) AddStream(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	return w.streamed(ctx, name, members, opts, streamAdd)
}

// RemoveStream removes the ids of a list that is too large to hold from the segment: each batch is checked in the
// store and the ids that are members are removed. It is [Writer.AddStream] the other way: the same batches,
// concurrency, no lock while the batches run, announcement and errors. Report.Removed counts the members that were
// removed; with [WithDryRun] it is the members that would be removed, and nothing is written.
//
// Errors: as [Writer.AddStream], and [ErrIDTooLong].
func (w *Writer) RemoveStream(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	return w.streamed(ctx, name, members, opts, streamRemove)
}

func (w *Writer) streamed(
	ctx context.Context, name string, members iter.Seq2[string, error], opts []CallOption, kind streamKind,
) (*Report, error) {
	src := newSeqSource(members)
	defer src.stop()

	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	r.rep.Path = PathBatched

	if kind == streamCheck {
		r.call.dryRun, r.rep.DryRun = true, true
	}

	if !r.call.dryRun {
		err = r.locked(ctx, r.markPending)
		if err != nil {
			return r.rep, err
		}
	}

	index := 0

	runErr := r.fan(ctx, r.inputBatches(src, kind == streamRemove), func(ctx context.Context, ids []string) error {
		r.mu.Lock()
		at := index
		index++
		r.mu.Unlock()

		return r.runBatch(ctx, at, ids, kind)
	})

	return r.rep, r.lostErr(r.endStream(ctx, runErr))
}

// endStream is the end of a streamed call, under the lock for a moment: it announces what was written, also after an
// error.
func (r *run) endStream(ctx context.Context, runErr error) error {
	if r.call.dryRun {
		return runErr
	}

	// the caller's context may be the failure (a cancel): the last lock is taken on a context of its own, bounded
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()

	if runErr != nil && r.out.sent {
		err := r.locked(fctx, func(ctx context.Context) error { return r.partial(ctx, runErr) })
		if err != nil && !errors.Is(err, ErrPartial) {
			return fmt.Errorf("%w: %w: %w", ErrPartial, runErr, errors.Join(ErrNotAnnounced, err))
		}

		return err
	}

	err := r.locked(fctx, r.complete) // nothing was written: the mark is dropped, nothing is announced

	if runErr != nil {
		return runErr
	}

	told := errors.Is(err, ErrNotAnnounced) || errors.Is(err, ErrMetaNotWritten) // the error already says so

	if err != nil && r.rep.Added+r.rep.Removed > 0 && !told {
		return fmt.Errorf("%w: %w", ErrNotAnnounced, err)
	}

	return err
}

// locked runs fn under the lock of the segment, taken for the moment: a lock that another writer holds is tried again a
// few times, as a streamed call holds none while its batches run.
func (r *run) locked(ctx context.Context, step func(context.Context) error) error {
	lockCtx, err := r.takeLock(ctx)
	if err != nil {
		return err
	}

	//nolint:errcheck // best-effort lock release during teardown
	defer func() { _ = r.unlock(lockCtx) }()

	return step(lockCtx)
}

func (r *run) takeLock(ctx context.Context) (context.Context, error) {
	for try := range lockTries {
		lockCtx, err := r.start(ctx)
		if err == nil {
			return lockCtx, nil
		}

		if !errors.Is(err, ErrWriterRunning) || try == lockTries-1 || segseam.Wait(ctx, retryDelay<<try) != nil {
			return ctx, err
		}
	}

	return ctx, ErrWriterRunning
}

// runBatch checks one batch and, for an add or a remove, writes what differs.
func (r *run) runBatch(ctx context.Context, index int, ids []string, kind streamKind) error {
	started := clock.Start()
	res := BatchResult{Index: index, Size: len(ids)}

	uniq := slices.Clone(ids)
	slices.Sort(uniq)

	uniq = slices.Compact(uniq)
	dups := int64(len(ids) - len(uniq))

	err := r.checkBatch(ctx, uniq, kind, &res)
	res.Err = err
	res.Duration = clock.Since(started)

	r.mu.Lock()
	r.rep.Duplicates += dups
	r.rep.Batches++
	r.rep.Missing += int64(res.Missing)

	if err != nil {
		r.rep.Failed++
	}

	r.rep.Present += int64(res.Present)
	r.rep.Added += res.Added
	r.rep.Removed += res.Removed

	if kind == streamRemove {
		r.rep.Unchanged += int64(res.Missing)
	} else {
		r.rep.Unchanged += int64(res.Present)
	}

	r.mu.Unlock()

	r.deliver(&res)

	return err
}

func (r *run) checkBatch(ctx context.Context, ids []string, kind streamKind, res *BatchResult) error {
	found, err := r.writer.store.Contains(ctx, &r.seg.ref, ids)
	if err != nil {
		return fmt.Errorf("look up: %w", err)
	}

	if len(found) != len(ids) {
		return fmt.Errorf("%w: the store answered %d of %d ids", ErrBadReply, len(found), len(ids))
	}

	for i, id := range ids {
		if found[i] {
			res.PresentIDs = append(res.PresentIDs, id)
		} else {
			res.MissingIDs = append(res.MissingIDs, id)
		}
	}

	res.Present, res.Missing = len(res.PresentIDs), len(res.MissingIDs)

	if r.call.dryRun {
		res.dryCounts(kind)

		return nil
	}

	todo := res.MissingIDs
	if kind == streamRemove {
		todo = res.PresentIDs
	}

	if len(todo) == 0 {
		return nil
	}

	r.mu.Lock()
	r.out.sent = true // from here on, a lost reply may hide a write
	r.mu.Unlock()

	write := r.writer.store.Add
	if kind == streamRemove {
		write = r.writer.store.Remove
	}

	changed, err := write(ctx, &r.seg.ref, todo)
	if errors.Is(err, store.ErrNoUnlockedWrite) {
		// a refusal, not a lost reply: nothing was sent, so there is nothing to announce or to call partial
		r.mu.Lock()
		r.out.sent = r.rep.Writes > 0
		r.mu.Unlock()

		return fmt.Errorf("write a batch: %w", err)
	}

	if kind == streamRemove {
		res.Removed = changed
	} else {
		res.Added = changed
	}

	r.mu.Lock()
	r.rep.Writes++
	r.mu.Unlock()

	if err != nil {
		return fmt.Errorf("write a batch: %w", err)
	}

	return nil
}

// dryCounts fills the counts that the real call would report: a check fills both (what an add would add, what a remove
// would remove).
func (res *BatchResult) dryCounts(kind streamKind) {
	if kind != streamRemove {
		res.Added = int64(res.Missing)
	}

	if kind != streamAdd {
		res.Removed = int64(res.Present)
	}
}

// deliver hands a result to the callback of the call, one at a time.
func (r *run) deliver(res *BatchResult) {
	if r.call.onBatch == nil {
		return
	}

	r.cbMu.Lock()
	defer r.cbMu.Unlock()

	r.call.onBatch(*res)
}

// inputBatches reads the input and gives the accepted ids in batches of the size of the writer. The batch slices are
// the callee's own: a new one is made for each.
func (r *run) inputBatches(src source, failTooLong bool) func(ctx context.Context, emit func([]string) error) error {
	size := r.writer.cfg.batch

	return func(ctx context.Context, emit func([]string) error) error {
		batch := make([]string, 0, size)

		for {
			id, ok, err := r.nextBatchID(ctx, src, failTooLong)
			if errors.Is(err, io.EOF) {
				break
			}

			if err != nil {
				return err
			}

			if !ok {
				continue
			}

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

func (r *run) nextBatchID(ctx context.Context, src source, failTooLong bool) (string, bool, error) {
	rec, err := r.nextRecord(ctx, src)
	if err != nil {
		return "", false, err
	}

	r.rep.Read++

	id, reason := r.writer.accept(r.seg, &rec)
	if reason != "" {
		if failTooLong && reason == segmentadmin.ReasonTooLong && rec.Reason == "" {
			return "", false, fmt.Errorf("remove: %w (%d bytes)", ErrIDTooLong, r.writer.cfg.maxID)
		}

		r.rep.Rejected.add(reason)

		return "", false, nil
	}

	r.rep.Accepted++

	return id, true, nil
}

// fan runs produce, which hands batches to emit, and gives each batch to one of the workers of the writer, which run
// work up to the concurrency of the writer at once. produce gets a context that ends when a worker fails. emit waits
// for a free worker, so the producer is held back and at most one batch for each worker plus the one it fills are in
// memory. The first error of a worker stops the producer (no new batch is fed); the batches that run finish, and the
// error is returned.
func (r *run) fan(
	ctx context.Context,
	produce func(ctx context.Context, emit func([]string) error) error,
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

				// a panic of the batch (the WithOnBatch callback of the caller runs in it) ends the call with an
				// error: the waiter is released and the process lives on
				var workErr error

				panicErr := panicguard.Call(ctx, "segments batch", func() { workErr = work(ctx, ids) })

				switch {
				case workErr != nil:
					fail(workErr)
				case panicErr != nil:
					fail(panicErr)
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

	perr := produce(cctx, emit)

	close(batch)
	wg.Wait()

	if first != nil {
		return first
	}

	if perr != nil {
		return perr
	}

	// a call that ended while the input still had batches ends with the cause, never as a success that dropped them
	cause := context.Cause(cctx)
	if cause != nil {
		return fmt.Errorf("stopped: %w", cause)
	}

	return nil
}

// SetStream makes the members of the segment the given list, for a list that is too large to hold, as [Writer.Set]
// does for the set layout and as [Writer.AddStream] does for the keys layout: the SDK picks the way from the
// definition of the segment ([Report.Path] says which ran). On the keys layout it ONLY ADDS the members that are
// missing and does NOT remove members that the list does not name (Report.Removed is 0): remove those with
// [Writer.RemoveStream]. On the set layout it replaces the segment exactly. Read the difference first.
//
// Set layout ([PathSwap]): the list is read once, a batch at a time, into a fresh key of this run (a name made of the
// run's own token, in the slot of the segment, with a ttl), and one atomic swap puts it on the segment at the end, so a
// reader sees the old list or the new one, never a part. The swap moves the old set aside under a key that expires and
// the fresh key into its place in one step, then frees the old set with UNLINK, so a large set does not stall the
// server. When the call fails before the swap or its context ends, the fresh key is removed and the live segment is
// untouched; when only the announcement after a confirmed swap fails, the error matches [ErrNotAnnounced]: call
// [Writer.Bump]. This
// path needs the lock of the segment for the whole run (the swap checks it): one writer at a time, and its batches run
// one after the other, so there are no per-batch results.
//
// With [WithDryRun] nothing is written (no lock, no fresh key, no bump) and the report holds the counts below that the
// real call would report.
//
// Counts: each batch also asks the live segment which of its ids are members, and the live count is read before the
// swap. Report.Added is the ids that were not members, Unchanged the ids that were, Removed the old count less
// Unchanged. They are exact when one writer works on the segment and no id is repeated in two batches; a repeat
// counts again in Unchanged (so Removed can be too low), and another writer that changes the segment during the run
// makes them approximate. A swap that changes nothing announces nothing.
//
// Keys layout ([PathBatched]): there is no atomic swap, so the call is [Writer.AddStream]: it adds the members that
// are missing and does NOT remove the members that the list does not name. Remove those with [Writer.RemoveStream]
// from a list of the ids that you know are gone. Report.Removed is 0.
//
// Errors: as [Writer.Set] for the set layout (plus [ErrIDTooLong] when an input id exceeds [WithMaxIDBytes]), as
// [Writer.AddStream] for the keys layout.
func (w *Writer) SetStream(
	ctx context.Context, name string, members iter.Seq2[string, error], opts ...CallOption,
) (*Report, error) {
	seg, err := w.segment(name)
	if err != nil {
		return nil, err
	}

	if seg.ref.Layout == LayoutKeys {
		return w.AddStream(ctx, name, members, opts...)
	}

	src := newSeqSource(members)
	defer src.stop()

	r, err := w.begin(name, opts)
	if err != nil {
		return nil, err
	}

	r.rep.Path = PathSwap

	ctx, err = r.start(ctx)
	if err != nil {
		return r.rep, err
	}

	//nolint:errcheck // best-effort lock release during teardown
	defer func() { _ = r.unlock(ctx) }()

	err = r.streamSwap(ctx, src)

	return r.rep, r.lostErr(err)
}

// streamSwap feeds the stream to the replacement of the store, which stages it in a key of its own and swaps it in.
// Each batch also asks the live key which of its ids are members (the counts of the swap), and the live count is
// read before the swap: Removed is that count less the ids that stay.
func (r *run) streamSwap(ctx context.Context, src source) error {
	var failed inputFailure

	// an input that fails must not end as a short list that is swapped in: the failure cancels the replacement
	swapCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var counts swapCounts

	ids := r.countedIDs(swapCtx, src, &failed, cancel, &counts)

	if r.call.dryRun {
		return r.drySwap(ctx, ids, &failed, &counts)
	}

	err := r.markPending(ctx)
	if err != nil {
		return err
	}

	before, _, err := r.writer.store.Count(ctx, &r.seg.ref, math.MaxInt)
	if err != nil {
		if !r.pend.inherited {
			r.dropPending(ctx)
		}

		return fmt.Errorf("count the members: %w", err)
	}

	writes, err := r.writer.store.Replace(swapCtx, &r.seg.ref, &store.Replacement{
		IDs: ids, Token: r.token, BatchSize: r.writer.cfg.batch, TTL: r.writer.cfg.lockTTL,
		AllowEmpty: r.call.allowEmpty,
	})
	r.rep.Writes = writes

	if failed.err != nil {
		if !r.pend.inherited {
			r.dropPending(ctx)
		}

		return failed.err
	}

	if errors.Is(err, store.ErrMaybeChanged) {
		r.out.sent, r.hold.unproven = true, true

		return r.partial(ctx, fmt.Errorf("replace the members: %w", err))
	}

	if errors.Is(err, store.ErrLockNotHeld) || errors.Is(err, segmentadmin.ErrLockLost) {
		r.hold.lostLock = true

		return fmt.Errorf("replace the members: %w: %w", ErrLockLost, err)
	}

	if err != nil {
		if !r.pend.inherited {
			r.dropPending(ctx)
		}

		return fmt.Errorf("replace the members: %w", err)
	}

	r.rep.Swapped = true
	r.swapCounts(&counts, before)

	r.exactRemoved(ctx, before)

	return r.complete(ctx)
}

// swapCounts puts the counts of a swap in the report, as the real run and the dry run alike. They are exact for one
// writer; a writer that changed the segment during the run, or an id that the list repeats in two batches, makes them
// approximate.
func (r *run) swapCounts(counts *swapCounts, before int64) {
	r.rep.Added, r.rep.Missing = counts.missing, counts.missing
	r.rep.Present, r.rep.Unchanged = counts.present, counts.present
	r.rep.Removed = max(before-counts.present, 0)
}

// exactRemoved makes Removed exact when no id of the list was missing from the live segment: then the list is a part of
// the old members, and what the swap removed is the old count less the new one. It is what keeps a repeat across two
// batches (which counts a present id twice) from hiding a change: a swap that removed members is announced.
func (r *run) exactRemoved(ctx context.Context, before int64) {
	if r.rep.Added != 0 {
		return
	}

	after, _, err := r.writer.store.Count(ctx, &r.seg.ref, math.MaxInt)
	if err != nil {
		return // the counts stay approximate; the swap is done
	}

	r.rep.Removed = max(before-after, 0)
}

// drySwap counts what a swap would do and writes nothing: no lock, no mark, no fresh key.
func (r *run) drySwap(ctx context.Context, ids iter.Seq[string], failed *inputFailure, counts *swapCounts) error {
	before, _, err := r.writer.store.Count(ctx, &r.seg.ref, math.MaxInt)
	if err != nil {
		return fmt.Errorf("count the members: %w", err)
	}

	for range ids {
	}

	if failed.err != nil {
		return failed.err
	}

	if r.rep.Accepted == 0 && !r.call.allowEmpty {
		return ErrEmptyInput
	}

	r.swapCounts(counts, before)

	return nil
}

// countedIDs gives the accepted ids one at a time, and asks the live segment about each batch of them.
func (r *run) countedIDs(
	ctx context.Context, src source, failed *inputFailure, stop context.CancelFunc, counts *swapCounts,
) iter.Seq[string] {
	size := r.writer.cfg.batch

	return func(yield func(string) bool) {
		batch := make([]string, 0, size)

		for id := range r.acceptedIDs(ctx, src, failed, stop) {
			batch = append(batch, id)

			if len(batch) < size {
				continue
			}

			if !r.yieldCounted(ctx, batch, failed, stop, counts, yield) {
				return
			}

			batch = batch[:0]
		}

		if failed.err == nil && len(batch) > 0 {
			r.yieldCounted(ctx, batch, failed, stop, counts, yield)
		}
	}
}

// yieldCounted counts a batch against the live segment and yields its ids, each once and in the order they came first;
// false stops the sequence.
func (r *run) yieldCounted(
	ctx context.Context, batch []string, failed *inputFailure, stop context.CancelFunc, counts *swapCounts,
	yield func(string) bool,
) bool {
	uniq := make([]string, 0, len(batch))
	seen := make(map[string]struct{}, len(batch))

	for _, id := range batch {
		if _, dup := seen[id]; dup {
			continue
		}

		seen[id] = struct{}{}
		uniq = append(uniq, id)
	}

	r.rep.Duplicates += int64(len(batch) - len(uniq))

	found, err := r.writer.store.Contains(ctx, &r.seg.ref, uniq)
	if err == nil && len(found) != len(uniq) {
		err = ErrBadReply
	}

	if err != nil {
		failed.err = fmt.Errorf("look up: %w", err)

		stop()

		return false
	}

	for _, isMember := range found {
		if isMember {
			counts.present++
		} else {
			counts.missing++
		}
	}

	return !slices.ContainsFunc(uniq, func(id string) bool { return !yield(id) })
}

// acceptedIDs gives the accepted ids of the input one at a time; an error of the input ends the sequence and is kept in
// failed.
func (r *run) acceptedIDs(
	ctx context.Context, src source, failed *inputFailure, stop context.CancelFunc,
) iter.Seq[string] {
	return func(yield func(string) bool) {
		for {
			rec, err := r.nextRecord(ctx, src)
			if errors.Is(err, io.EOF) {
				return
			}

			if err != nil {
				failed.err = err

				stop()

				return
			}

			r.rep.Read++

			id, reason := r.writer.accept(r.seg, &rec)
			if reason != "" {
				if reason == segmentadmin.ReasonTooLong && rec.Reason == "" {
					failed.err = fmt.Errorf("set stream: %w (%d bytes)", ErrIDTooLong, r.writer.cfg.maxID)

					stop()

					return
				}

				r.rep.Rejected.add(reason)

				continue
			}

			r.rep.Accepted++

			if !yield(id) {
				return
			}
		}
	}
}
