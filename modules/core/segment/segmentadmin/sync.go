package segmentadmin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// DefaultSyncInterval is the pause between two checks of a source.
const DefaultSyncInterval = time.Minute

// The bounds of the interval of a sync, and of the pause after failures.
const (
	// MinSyncInterval and MaxSyncInterval bound SyncOptions.Interval.
	MinSyncInterval = time.Second
	MaxSyncInterval = 24 * time.Hour
	// maxBackoffShift bounds the pause after failures to 1<<maxBackoffShift intervals, and never above the longest
	// interval.
	maxBackoffShift = 4
)

const (
	// OutcomeUnchanged means that the source has the fingerprint of the live set: nothing was written.
	OutcomeUnchanged Outcome = "unchanged"
	// OutcomeChanged means that the source was imported.
	OutcomeChanged Outcome = "changed"
	// OutcomeSkipped means that another import holds the lock: this round did nothing.
	OutcomeSkipped Outcome = "skipped"
	// OutcomeFailed means that the check or the import failed: the live set is what it was.
	OutcomeFailed Outcome = "failed"
	// OutcomeStopped means that the context ended during the round: the live set is what it was, or the new one.
	OutcomeStopped Outcome = "stopped"
)

// componentSegmentSync is the value of the component attribute of the line of a round.
const componentSegmentSync = "segmentsync"

// errNeedApply is the refusal of a sync with no [Store] and no Apply.
var errNeedApply = fmt.Errorf("%w: a sync with no store of commands needs Apply", ErrBadOptions)

// errRoundFailed tells the poller that a round failed, which makes the next pause longer.
var errRoundFailed = errors.New("segmentadmin: sync round failed")

// Outcome is how a round of a sync ended.
type Outcome string

// SyncOptions set how a sync runs.
type SyncOptions struct {
	// Log gets one line for each round (counts only, never an id), with component=segmentsync. Nil logs nothing.
	Log *slog.Logger
	// Wait pauses between rounds. Nil means a timer; a test injects one that returns at once.
	Wait func(ctx context.Context, delay time.Duration) error
	// Apply, when set, takes the place of [Import] for a changed source: it makes the segment the ids of src and
	// records the fingerprint with it (with a [Target.MetaKey], as [FingerprintStamp] of the version of its own
	// record; a callback that forwards the fingerprint to [ImportOptions.Fingerprint] has no metadata key and stores
	// it as it is), and its report and error are the round's. Nil runs [Import] with Import.
	Apply func(ctx context.Context, src Source, fingerprint string) (*Report, error)
	// Reader sets how the objects are read.
	Reader ReaderOptions
	// Import sets how the import of a changed source runs. Its Fingerprint is set by the round.
	Import ImportOptions
	// Interval is the pause between two rounds, from [MinSyncInterval] to [MaxSyncInterval]. Zero means
	// [DefaultSyncInterval].
	Interval time.Duration
}

// Round is the result of one round.
type Round struct {
	// Err is why the round failed or was stopped, nil for the other outcomes.
	Err error
	// Report is the import of a changed or failed round, nil when none ran.
	Report *Report
	// Outcome is how the round ended.
	Outcome Outcome
}

// RoundStore is what a round reads of a store to decide whether the source changed: the stored fingerprint and the
// metadata of the segment. A [Store] is one; a store with no Redis shape (DynamoDB) gives its own.
type RoundStore interface {
	// Value reads the stored fingerprint at key; ok is false when there is none.
	Value(ctx context.Context, key string) (value string, ok bool, err error)
	// Fields reads the metadata of the segment at key (the fields version and pending); ok is false when it does not
	// exist.
	Fields(ctx context.Context, key string) (fields []Field, ok bool, err error)
}

// Validate checks the interval.
func (o *SyncOptions) Validate() error {
	if o.Interval != 0 && (o.Interval < MinSyncInterval || o.Interval > MaxSyncInterval) {
		return fmt.Errorf("%w: the interval must be %s to %s", ErrBadOptions, MinSyncInterval, MaxSyncInterval)
	}

	return nil
}

// SyncRound checks the source once and imports it when it changed. The fingerprint of the source that is recorded
// next to the live set is compared first, with one read and no write; an import writes the new fingerprint in the step
// of its swap, so a crash can neither skip a change nor leave a fingerprint that does not describe the live set.
func SyncRound(
	ctx context.Context, store Store, target *Target, src *ObjectSource, opts *SyncOptions,
) Round {
	return runOneRound(ctx, store, store, target, src, opts)
}

// SyncRoundWith is [SyncRound] for a store that is not a [Store]: opts.Apply is required, it makes the segment the ids
// of the source and records the fingerprint, as with a [Store].
func SyncRoundWith(ctx context.Context, rounds RoundStore, target *Target, src *ObjectSource, opts *SyncOptions) Round {
	if opts.Apply == nil {
		return Round{Outcome: OutcomeFailed, Err: errNeedApply}
	}

	return runOneRound(ctx, rounds, nil, target, src, opts)
}

func runOneRound(
	ctx context.Context, rounds RoundStore, store Store, target *Target, src *ObjectSource, opts *SyncOptions,
) Round {
	started := clock.Start()
	round := runRound(ctx, rounds, store, target, src, opts)

	if round.Outcome == OutcomeFailed && ctx.Err() != nil {
		round.Outcome = OutcomeStopped
	}

	if opts.Log != nil {
		logRound(syncLogContext(ctx, opts), &round, clock.Since(started))
	}

	return round
}

// syncLogContext is the context for the lines of a sync: the logger of opts.Log with component=segmentsync, or, with
// no logger, one that drops them.
func syncLogContext(ctx context.Context, opts *SyncOptions) context.Context {
	if opts.Log == nil {
		return logctx.With(ctx, slog.New(slog.DiscardHandler))
	}

	return logctx.With(ctx, logctx.Component(opts.Log, componentSegmentSync))
}

func runRound(
	ctx context.Context, rounds RoundStore, store Store, target *Target, src *ObjectSource, opts *SyncOptions,
) Round {
	keys, err := ImportKeys(target.Key, "")
	if err != nil {
		return Round{Outcome: OutcomeFailed, Err: err}
	}

	fingerprint, err := src.Fingerprint(ctx)
	if err != nil {
		return Round{Outcome: OutcomeFailed, Err: err}
	}

	stored, _, err := rounds.Value(ctx, keys.Source)
	if err != nil {
		return Round{Outcome: OutcomeFailed, Err: err}
	}

	// The stamp is read before the import: a change after it moves the version, so the record that follows is stale
	// and the next round does its work again.
	stamp, trusted, err := currentStamp(ctx, rounds, target, fingerprint)
	if errors.Is(err, ErrWrongType) && opts.Apply != nil {
		stamp, trusted, err = "", false, nil // not a hash: the callback's import reports it, with its own text
	}

	if err != nil {
		return Round{Outcome: OutcomeFailed, Err: err}
	}

	if trusted && stored == stamp {
		return Round{Outcome: OutcomeUnchanged}
	}

	stream, err := src.Open(ctx, fingerprint, opts.Reader)
	if err != nil {
		return Round{Outcome: OutcomeFailed, Err: err}
	}

	defer closeStream(syncLogContext(ctx, opts), stream)

	importOpts := opts.Import
	importOpts.Fingerprint = stamp

	var rep *Report
	if opts.Apply != nil {
		rep, err = opts.Apply(ctx, stream, fingerprint)
	} else {
		rep, err = Import(ctx, store, target, stream, &importOpts)
	}

	switch {
	case errors.Is(err, ErrImportRunning):
		return Round{Outcome: OutcomeSkipped, Report: rep}
	case err != nil:
		return Round{Outcome: OutcomeFailed, Report: rep, Err: err}
	}

	return Round{Outcome: OutcomeChanged, Report: rep}
}

// closeStream closes the stream of a round, after its read: a failure loses nothing, it is logged.
func closeStream(ctx context.Context, stream io.Closer) {
	err := stream.Close()
	if err != nil {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "closing the segment object stream failed", slogkit.Err(err))
	}
}

// Sync runs rounds until ctx ends. A round that fails keeps the live set, and the next one comes after a longer pause
// (the interval doubled for each failure in a row, up to sixteen intervals and never above [MaxSyncInterval]); any
// other round is followed by the interval. It returns when ctx ends: the round in flight has stopped before its swap,
// or finished it. The error is a bad option or a loop that did not run.
func Sync(ctx context.Context, store Store, target *Target, src *ObjectSource, opts *SyncOptions) error {
	return syncLoop(ctx, store, store, target, src, opts)
}

// SyncWith is [Sync] for a store that is not a [Store]; see [SyncRoundWith].
func SyncWith(ctx context.Context, rounds RoundStore, target *Target, src *ObjectSource, opts *SyncOptions) error {
	if opts.Apply == nil {
		return errNeedApply
	}

	return syncLoop(ctx, rounds, nil, target, src, opts)
}

func syncLoop(
	ctx context.Context, rounds RoundStore, store Store, target *Target, src *ObjectSource, opts *SyncOptions,
) error {
	err := opts.Validate()
	if err != nil {
		return err
	}

	interval := opts.Interval
	if interval == 0 {
		interval = DefaultSyncInterval
	}

	wait := poller.Wait
	if opts.Wait != nil {
		// A seam of a test: its failure while ctx lives only ends the pause, as it always did.
		wait = func(ctx context.Context, delay time.Duration, _ <-chan struct{}) error {
			_ = opts.Wait(ctx, delay) // a failing seam while ctx lives only ends the pause

			if ctx.Err() != nil {
				// a round never starts after the end of ctx, whatever the seam returned
				return fmt.Errorf("segment sync wait: %w", context.Cause(ctx))
			}

			return nil
		}
	}

	cfg := &poller.Config{
		Wait:      wait,
		Interval:  interval,
		Immediate: true,
		// The interval doubled for each failure in a row, up to 1<<maxBackoffShift intervals and never above
		// MaxSyncInterval.
		Backoff: poller.Backoff{
			Base:   interval,
			Factor: poller.DefaultFactor,
			Max:    backoffCap(interval),
		},
		Wake:        nil,
		Rand:        nil,
		Ticks:       nil,
		Spread:      0,
		MinWait:     0,
		StartSpread: 0,
	}

	// The end of ctx is the normal end of a sync; any other error is a loop that did not run.
	err = poller.Run(ctx, cfg, func(ctx context.Context) error {
		if runOneRound(ctx, rounds, store, target, src, opts).Outcome == OutcomeFailed {
			return errRoundFailed
		}

		return nil
	})
	if err != nil && (ctx.Err() == nil || poller.Refused(err)) {
		return fmt.Errorf("segment sync: %w", err)
	}

	return nil
}

// backoffCap is the longest pause after failures: sixteen intervals, never above [MaxSyncInterval]. It saturates, so an
// interval that no option check bounded cannot wrap to a negative cap.
func backoffCap(interval time.Duration) time.Duration {
	if interval > MaxSyncInterval>>maxBackoffShift {
		return MaxSyncInterval
	}

	return interval << maxBackoffShift
}

// logRound writes the line of a round: counts and the duration, never an id. A skipped round and a failed one are
// warnings with their reason; a round that the end of the context stopped is information.
func logRound(ctx context.Context, round *Round, took time.Duration) {
	attrs := []slog.Attr{slog.String("outcome", string(round.Outcome)), slog.Duration("duration", took)}

	if rep := round.Report; rep != nil {
		attrs = append(attrs, slog.Int64("read", rep.Read), slog.Int64("accepted", rep.Accepted),
			slog.Int64("added", rep.Added), slog.Bool("swapped", rep.Swapped))
	}

	level := slog.LevelInfo

	switch {
	case round.Outcome == OutcomeSkipped:
		level = slog.LevelWarn

		attrs = append(attrs, slog.String("reason",
			"another import holds the lock of the segment (a dead run's lock expires by its ttl: see segment stat)"))
	case round.Outcome == OutcomeStopped:
		attrs = append(attrs, slog.String("reason", "the command is stopping"))
	case round.Err != nil:
		level = slog.LevelWarn

		attrs = append(attrs, slogkit.Err(round.Err))
	}

	logctx.From(ctx).LogAttrs(ctx, level, "segment sync round", attrs...)
}

// FingerprintStamp is the value that is stored for the fingerprint of a source: epoch|version|fingerprint, with the
// epoch and the version that the metadata of the segment has once the members are the source's. A fingerprint is valid
// only for that record and that version: any later change by any writer moves the version, so a stamp that was written
// late, or that another writer's change left behind, never matches; and a record that was lost and created again has
// another epoch, so it never matches a stamp of the old record even when it has counted up to the same version. A
// stamp with an empty epoch (the record has none, as one written before the epoch existed) is never valid.
func FingerprintStamp(epoch string, version int64, fingerprint string) string {
	return epoch + "|" + strconv.FormatInt(version, 10) + "|" + fingerprint
}

// currentStamp is the stamp that a stored fingerprint of the source must equal for the round to skip its work. It is
// not trusted (trusted is false) while the metadata holds a pending mark (a writer began a change that it has not
// announced, or died in it, and the members may be half changed whatever the version says), and while the record has no
// epoch (a record written before the epoch existed: the first round after the upgrade imports once, and the write of
// that import sets the epoch).
func currentStamp(
	ctx context.Context, store RoundStore, target *Target, fingerprint string,
) (string, bool, error) {
	if target.MetaKey == "" {
		return fingerprint, true, nil // no metadata, no version: the fingerprint stands alone, as the library stores it
	}

	fields, found, err := store.Fields(ctx, target.MetaKey)
	if err != nil {
		return "", false, fmt.Errorf("read the metadata: %w", err)
	}

	version, epoch := "0", ""
	pending := false

	if found {
		version = ""

		for _, field := range fields {
			switch field.Name {
			case "version":
				version = field.Value
			case "epoch":
				epoch = field.Value
			case "pending":
				pending = field.Value != ""
			}
		}
	}

	return epoch + "|" + version + "|" + fingerprint, !pending && version != "" && epoch != "", nil
}
