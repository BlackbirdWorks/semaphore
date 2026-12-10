package segmentadmin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// The bounds of a diff.
const (
	// DefaultPipeline is how many commands of a diff go out in one round trip when DiffOptions.Pipeline is zero.
	DefaultPipeline = 16
	// MaxPipeline is the most commands of one round trip.
	MaxPipeline = 1024
	// DefaultSwapShare is the share of changed members from which a diff of a snapshot set is swapped in whole: half.
	DefaultSwapShare = 0.5
)

// member states of the map that a diff builds.
const (
	stateStale     uint8 = iota // in the store, not in the input: to remove
	stateKept                   // in the store and in the input
	stateNew                    // in the input, not in the store: to add
)

// DiffOptions set how a diff or an add or remove under the lock runs.
type DiffOptions struct {
	// Wait pauses between the tries of a step that may have lost its reply. Nil means a timer.
	Wait func(ctx context.Context, delay time.Duration) error
	// Token identifies the run in the lock. Empty means a random token.
	Token string
	// Reserved are keys under the prefix of a keys layout segment that are not members (the metadata key, say).
	Reserved []string
	// SwapShare is the share of changed ids (the ids to add and to remove, of every id of the store and of the input)
	// from which a set is replaced with the atomic swap of [Import] instead of being changed in place. Zero never swaps.
	SwapShare float64
	// TempTTL is the life of the lock, refreshed by every batch, and of the temporary key of a swap. Zero means
	// [DefaultTempTTL].
	TempTTL time.Duration
	// BatchSize is the members of one command. Zero means [DefaultBatchSize].
	BatchSize int
	// Pipeline is the commands that go out in one round trip. Zero means [DefaultPipeline].
	Pipeline int
	// AllowEmpty lets an input without a valid id empty the segment.
	AllowEmpty bool
	// DryRun reads, plans and writes nothing: the report says what would change.
	DryRun bool
	// Bump writes a new version to the version key of the target after a change.
	Bump bool
}

func (opts *DiffOptions) fill() error {
	imp := ImportOptions{BatchSize: opts.BatchSize, TempTTL: opts.TempTTL, Wait: opts.Wait}

	err := imp.fill()
	if err != nil {
		return err
	}

	opts.BatchSize, opts.TempTTL, opts.Wait = imp.BatchSize, imp.TempTTL, imp.Wait

	if opts.Pipeline == 0 {
		opts.Pipeline = DefaultPipeline
	}

	if opts.Pipeline < 0 || opts.Pipeline > MaxPipeline {
		return fmt.Errorf("%w: pipeline must be 1 to %d", ErrBadOptions, MaxPipeline)
	}

	if opts.SwapShare < 0 || opts.SwapShare > 1 {
		return fmt.Errorf("%w: swap share must be 0 to 1", ErrBadOptions)
	}

	return nil
}

// diffRun is the state of one diff, or of one add or remove under the lock.
type diffRun struct {
	store    Store
	target   *Target
	rep      *Report
	acc      *importRun
	members  map[string]uint8
	reserved map[string]struct{}
	token    string
	keys     RunKeys
	opts     DiffOptions
	chunk    []string
	locked   bool
	sent     bool
}

func newDiffRun(store Store, target *Target, opts DiffOptions) (*diffRun, error) {
	err := opts.fill()
	if err != nil {
		return nil, err
	}

	run := &diffRun{
		store: store, target: target, opts: opts, rep: &Report{DryRun: opts.DryRun},
		acc: &importRun{target: target}, token: opts.Token, members: map[string]uint8{},
		reserved: map[string]struct{}{},
	}

	if run.token == "" {
		run.token, err = newToken()
		if err != nil {
			return nil, err
		}
	}

	run.keys, err = ImportKeys(target.Key, run.token)
	if err != nil {
		return nil, err
	}

	run.reserved[run.keys.Lock] = struct{}{}

	for _, key := range append([]string{target.VersionKey}, opts.Reserved...) {
		if key != "" {
			run.reserved[key] = struct{}{}
		}
	}

	return run, nil
}

// Diff makes the members of the segment exactly the ids of src: it reads what the store holds (SSCAN or SCAN, a page
// at a time), compares, and sends only the ids to add and to remove, in pipelined batches, under the lock of the
// segment (one writer at a time: a second one gets [ErrImportRunning]). Nothing is written when the two are the same.
//
// An input without a valid id is refused with [ErrEmptyInput] before anything is written, unless AllowEmpty is set.
// With SwapShare set, a set whose changed share reaches it is replaced with [Import] (the same token, so the lock is
// held across it) instead of being changed in place. The keys layout is always changed in place.
//
// Memory: one map holds every id of the store and of the input once (the ids of both sides, not two copies); a swap
// reads its ids back from that map, so it needs nothing more.
//
// A failure after a batch was sent leaves the segment partly changed: the version key is still bumped (when Bump is
// set), on a context of its own, and the error is [ErrPartial]. A run that is run again finishes the work.
func Diff(ctx context.Context, store Store, target *Target, src Source, opts DiffOptions) (*Report, error) {
	run, err := newDiffRun(store, target, opts)
	if err != nil {
		return nil, err
	}

	err = run.start(ctx)
	if err != nil {
		return run.rep, err
	}

	err = run.diff(ctx, src)

	run.unlock(ctx)

	return run.rep, err
}

// ApplyIDs adds the ids of src to the segment (or removes them) under the same lock as [Diff], in pipelined batches,
// without reading what the store holds. The report counts what changed; an id that was there (or was not) is
// Unchanged. A failure is as for [Diff].
func ApplyIDs(
	ctx context.Context, store Store, target *Target, src Source, remove bool, opts DiffOptions,
) (*Report, error) {
	run, err := newDiffRun(store, target, opts)
	if err != nil {
		return nil, err
	}

	err = run.start(ctx)
	if err != nil {
		return run.rep, err
	}

	err = run.applyAll(ctx, src, remove)

	run.unlock(ctx)

	return run.rep, err
}

// start takes the lock (not for a dry run: nothing is written).
func (run *diffRun) start(ctx context.Context) error {
	if run.opts.DryRun {
		return nil
	}

	var (
		held bool
		err  error
	)

	for try := range tries {
		held, err = run.store.Lock(ctx, run.keys.Lock, run.token, run.opts.TempTTL)
		if err == nil || ctx.Err() != nil || try == tries-1 {
			break
		}

		if run.opts.Wait(ctx, retryPause(try)) != nil {
			break
		}
	}

	if err != nil {
		run.locked = true // it may have been taken: release it by token
		run.unlock(ctx)

		return fmt.Errorf("take the lock: %w", err)
	}

	if !held {
		return ErrImportRunning
	}

	run.locked = true

	return nil
}

// unlock releases the lock if the token is still the run's, on a context of its own: the one of the run may be the
// failure.
func (run *diffRun) unlock(ctx context.Context) {
	if !run.locked {
		return
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	err := run.store.Unlock(cctx, run.keys.Lock, run.keys.Last, run.keys.Committed, run.token)
	run.rep.CleanupFailed = run.rep.CleanupFailed || err != nil // the ttl removes the lock
	run.locked = false
}

func (run *diffRun) diff(ctx context.Context, src Source) error {
	err := run.readStore(ctx)
	if err != nil {
		return err
	}

	err = run.readInput(ctx, src)
	if err != nil {
		return err
	}

	if run.rep.Accepted == 0 && !run.opts.AllowEmpty {
		return ErrEmptyInput
	}

	var stale, fresh int64

	for _, state := range run.members {
		switch state {
		case stateStale:
			stale++
		case stateNew:
			fresh++
		}
	}

	run.rep.Unchanged = int64(len(run.members)) - stale - fresh

	if stale+fresh == 0 {
		return nil // nothing to do: no write, no bump
	}

	if run.opts.DryRun {
		run.rep.Added, run.rep.Removed = fresh, stale

		return nil
	}

	if run.swapWanted(stale, fresh) {
		return run.swap(ctx, stale, fresh)
	}

	return run.inPlace(ctx)
}

// swapWanted tells whether the changed share is large enough for the atomic swap.
func (run *diffRun) swapWanted(stale, fresh int64) bool {
	if run.opts.SwapShare == 0 || run.target.Layout == redisproto.LayoutKeys {
		return false
	}

	return float64(stale+fresh) >= run.opts.SwapShare*float64(len(run.members))
}

// readStore puts every member of the store in the map, as one that the input has not named yet.
func (run *diffRun) readStore(ctx context.Context) error {
	if run.target.Layout == redisproto.LayoutKeys {
		err := run.store.EachKey(ctx, run.target.Key, func(keys []string) error {
			for _, key := range keys {
				if _, skip := run.reserved[key]; skip || len(key) == len(run.target.Key) {
					continue
				}

				run.members[key[len(run.target.Key):]] = stateStale
			}

			return ctx.Err()
		})
		if err != nil {
			return fmt.Errorf("read the segment: %w", err)
		}

		return nil
	}

	err := run.store.EachMember(ctx, run.target.Key, func(members []string) error {
		for _, member := range members {
			run.members[member] = stateStale
		}

		return ctx.Err()
	})
	if err != nil {
		return fmt.Errorf("read the segment: %w", err)
	}

	return nil
}

// readInput marks the members that the input names.
func (run *diffRun) readInput(ctx context.Context, src Source) error {
	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("diff stopped: %w", err)
		}

		rec, err := src.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return fmt.Errorf("read the input: %w", err)
		}

		run.rep.Read++

		id, reason := run.acc.accept(&rec)
		if reason != "" {
			run.rep.Rejected.Add(reason)

			continue
		}

		run.rep.Accepted++

		switch state, found := run.members[id]; {
		case !found:
			run.members[id] = stateNew
		case state == stateStale:
			run.members[id] = stateKept
		default:
			run.rep.Duplicates++
		}
	}
}

// inPlace sends the adds, then the removes, to the live key.
func (run *diffRun) inPlace(ctx context.Context) error {
	err := run.send(ctx, stateNew, false)
	if err == nil {
		err = run.send(ctx, stateStale, true)
	}

	if err != nil {
		return run.partial(ctx, err)
	}

	return run.announce(ctx)
}

// send sends the members in a state, a pipeline of batches at a time.
func (run *diffRun) send(ctx context.Context, state uint8, remove bool) error {
	size := run.opts.BatchSize * run.opts.Pipeline
	run.chunk = run.chunk[:0]

	for id, got := range run.members {
		if got != state {
			continue
		}

		run.chunk = append(run.chunk, id)

		if len(run.chunk) < size {
			continue
		}

		err := run.apply(ctx, run.chunk, remove)
		if err != nil {
			return err
		}

		run.chunk = run.chunk[:0]
	}

	return run.apply(ctx, run.chunk, remove)
}

// apply sends ids as batches in one pipeline.
func (run *diffRun) apply(ctx context.Context, ids []string, remove bool) error {
	if len(ids) == 0 {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("stopped: %w", err)
	}

	if run.opts.DryRun {
		run.rep.Applied += int64(len(ids))

		return nil
	}

	run.sent = true // from here on, a lost reply may hide a batch that was applied

	var (
		changed int64
		held    = true
	)

	if run.target.Layout == redisproto.LayoutKeys {
		changed, err = run.applyKeys(ctx, ids, remove)
		run.rep.Writes++
	} else {
		batches := make([][]string, 0, len(ids)/run.opts.BatchSize+1)
		for batch := range slices.Chunk(ids, run.opts.BatchSize) {
			batches = append(batches, batch)
		}

		changed, held, err = run.store.ApplySet(ctx, &Apply{
			Lock: run.keys.Lock, Token: run.token, Key: run.target.Key, Batches: batches, TTL: run.opts.TempTTL,
			Remove: remove,
		})
		run.rep.Writes += int64(len(batches))
	}

	if remove {
		run.rep.Removed += changed
	} else {
		run.rep.Added += changed
	}

	run.rep.Applied += int64(len(ids))

	if err != nil {
		return fmt.Errorf("write a batch: %w", err)
	}

	if !held {
		return ErrLockLost
	}

	return nil
}

func (run *diffRun) applyKeys(ctx context.Context, ids []string, remove bool) (int64, error) {
	keys := prefixed(run.target.Key, ids)

	if remove {
		removed, _, err := run.store.Unlink(ctx, keys...)
		if err != nil {
			return removed, fmt.Errorf("remove the member keys: %w", err)
		}

		return removed, nil
	}

	created, err := run.store.SetKeys(ctx, keys)
	if err != nil {
		return created, fmt.Errorf("create the member keys: %w", err)
	}

	return created, nil
}

// partial is the end of a run that stopped after a batch was sent: the relays are told, on a context of its own.
func (run *diffRun) partial(ctx context.Context, err error) error {
	if !run.sent {
		return err
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	var bumpErr error
	if run.opts.Bump {
		bumpErr = BumpWithRetry(cctx, run.store, run.target, run.rep, run.opts.Wait)
	}

	return fmt.Errorf("%w: %d added and %d removed were confirmed: %w",
		ErrPartial, run.rep.Added, run.rep.Removed, errors.Join(err, bumpErr))
}

// announce bumps the version key after the batches, on a context of its own.
func (run *diffRun) announce(ctx context.Context) error {
	if !run.opts.Bump {
		return nil
	}

	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	return BumpWithRetry(bctx, run.store, run.target, run.rep, run.opts.Wait)
}

// swap replaces the set with the ids of the map in one atomic step: [Import] with the token of this run, so that the
// lock that the run holds is the one that the import takes (and releases).
func (run *diffRun) swap(ctx context.Context, stale, fresh int64) error {
	next, stop := iter.Pull(func(yield func(string) bool) {
		for id, state := range run.members {
			if state != stateStale && !yield(id) {
				return
			}
		}
	})
	defer stop()

	imp, err := Import(ctx, run.store, run.target, &pulled{next: next}, ImportOptions{
		Wait: run.opts.Wait, Token: run.token, BatchSize: run.opts.BatchSize, TempTTL: run.opts.TempTTL,
		AllowEmpty: run.opts.AllowEmpty,
	})

	if imp != nil {
		run.rep.Swapped, run.rep.Version = imp.Swapped, imp.Version
		run.rep.CleanupFailed = run.rep.CleanupFailed || imp.CleanupFailed
		run.rep.FellBackToDel, run.rep.FallbackLarge = imp.FellBackToDel, imp.FallbackLarge
		run.rep.Writes = (imp.Added+int64(run.opts.BatchSize)-1)/int64(run.opts.BatchSize) + 1
	}

	if err != nil {
		return err
	}

	run.rep.Added, run.rep.Removed = fresh, stale

	return nil
}

// pulled is a [Source] over a pull iterator of ids.
type pulled struct {
	next func() (string, bool)
	line int
}

// Next implements [Source].
func (p *pulled) Next() (Record, error) {
	id, ok := p.next()
	if !ok {
		return Record{Line: p.line}, io.EOF
	}

	p.line++

	return Record{ID: id, Line: p.line}, nil
}

// applyAll reads the input and applies it in batches, without reading the store.
func (run *diffRun) applyAll(ctx context.Context, src Source, remove bool) error {
	size := run.opts.BatchSize * run.opts.Pipeline

	flush := func() error {
		err := run.apply(ctx, run.chunk, remove)
		run.chunk = run.chunk[:0]

		return err
	}

	for {
		err := ctx.Err()
		if err != nil {
			return run.partial(ctx, fmt.Errorf("stopped: %w", err))
		}

		rec, err := src.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return run.partial(ctx, fmt.Errorf("read the input: %w", err))
		}

		run.rep.Read++

		id, reason := run.acc.accept(&rec)
		if reason != "" {
			run.rep.Rejected.Add(reason)

			continue
		}

		run.rep.Accepted++
		run.chunk = append(run.chunk, id)

		if len(run.chunk) >= size {
			err = flush()
			if err != nil {
				return run.partial(ctx, err)
			}
		}
	}

	err := flush()
	if err != nil {
		return run.partial(ctx, err)
	}

	changed := run.rep.Added + run.rep.Removed
	run.rep.Unchanged = run.rep.Applied - changed

	if changed == 0 || run.opts.DryRun {
		return nil // nothing changed: the relay has nothing to learn
	}

	return run.announce(ctx)
}

