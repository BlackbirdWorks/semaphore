package flagruntime

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// objectStateCount is the number of states of a source object.
const objectStateCount = 5

// reloadStats is what one applied round changed. It is computed once per applied round, off the request path.
type reloadStats struct {
	setsCreated, setsUpdated, setsDeleted    int
	flagsCreated, flagsUpdated, flagsDeleted int
	// inProcessRefused is the number of flags, in the flag sets of the round, that the configuration route serves
	// disabled to an in-process provider.
	inProcessRefused int
}

// tally adds one rebuilt flag set, with the diff that [Engine.enqueue] computed for it, to the counts of the round.
func (stats *reloadStats) tally(item *Rebuilt, diff *notifier.DiffCache, countRefused bool) {
	switch {
	case item.New.State == StateWithdrawn:
		stats.setsDeleted++
	case item.Old == nil:
		stats.setsCreated++
	default:
		stats.setsUpdated++
	}

	if countRefused && item.New.State != StateWithdrawn {
		stats.inProcessRefused += item.New.inProcessRefusedCount()
	}

	stats.flagsCreated += len(diff.Added)
	stats.flagsUpdated += len(diff.Updated)
	stats.flagsDeleted += len(diff.Deleted)
}

// logInProcessRefused says, once for an applied round, how many flags of the flag sets that round loaded the
// configuration route serves disabled to an in-process provider (they use segments or hold integers outside the
// 32-bit range): a count only, no flag content. Flag sets the round did not rebuild are not counted, and the attribute
// name says so.
func (e *Engine) logInProcessRefused(ctx context.Context, stats reloadStats) {
	if stats.inProcessRefused == 0 {
		return
	}

	e.logger.LogAttrs(ctx, slog.LevelWarn,
		"flags that use segments or hold integers outside the 32-bit range are served disabled to in-process "+
			"providers; they are evaluated on the relay only",
		slog.Int("flags_in_reloaded_flag_sets", stats.inProcessRefused),
		slog.String("metadata", flagdef.MetadataInProcessRefused))
}

// objectCounts counts the source objects of a status by state, and the flags that were rejected in them.
func objectCounts(status *Status) (map[ObjectState]int, int) {
	byState := make(map[ObjectState]int, objectStateCount)
	rejected := 0

	for _, obj := range status.Objects {
		byState[obj.State]++
		rejected += len(obj.Rejected)
	}

	return byState, rejected
}

// logApplied writes the one line of an applied reload: what changed, the state of the objects and how long the
// round took. It carries counts and names of states only, never an API key or flag content. A rejected round is
// logged by [Engine.logRejected]; a round that changed nothing (an unchanged poll) logs nothing.
func (e *Engine) logApplied(ctx context.Context, res *Reload, stats reloadStats, took time.Duration) {
	if !e.logger.Enabled(ctx, slog.LevelInfo) {
		return
	}

	byState, rejected := objectCounts(e.cur.Status)

	e.logger.LogAttrs(ctx, slog.LevelInfo, "runtime reload",
		slog.String("outcome", string(res.Outcome)), slog.String("code", res.Code),
		slog.Uint64("generation", res.Generation), slog.Uint64("snapshot", res.Snapshot),
		slog.Group("flagsets",
			slog.Int("created", stats.setsCreated), slog.Int("updated", stats.setsUpdated),
			slog.Int("deleted", stats.setsDeleted)),
		slog.Group("flags",
			slog.Int("created", stats.flagsCreated), slog.Int("updated", stats.flagsUpdated),
			slog.Int("deleted", stats.flagsDeleted)),
		slog.Group("objects",
			slog.Int(string(ObjectOK), byState[ObjectOK]), slog.Int(string(ObjectStale), byState[ObjectStale]),
			slog.Int(string(ObjectMissing), byState[ObjectMissing]),
			slog.Int(string(ObjectPending), byState[ObjectPending]),
			slog.Int(string(ObjectInvalid), byState[ObjectInvalid])),
		slog.Int("rejected", rejected), slog.Duration("duration", took))
}

// logRejected writes the one line of a rejected generation, with its stable code and the reason.
func (e *Engine) logRejected(ctx context.Context, res *Reload) {
	e.logger.LogAttrs(ctx, slog.LevelWarn, "runtime reload",
		slog.String("outcome", string(res.Outcome)), slog.String("code", res.Code),
		slog.Uint64("generation", res.Generation), slog.String("detail", res.Detail))
}

// roundDuration is the time since the round started, on the injected clock.
func (e *Engine) roundDuration() time.Duration { return clock.Since(e.roundStart) }

// logPendingRestart says, once for each change of the list, which settings of the file the relay did not apply because
// they need a restart: the names of the settings, never their values. was is the list the status held before the round.
func logPendingRestart(ctx context.Context, boot *bootPlan, was []string) {
	if !boot.apply || len(boot.pending) == 0 || slices.Equal(boot.pending, was) {
		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
		"bootstrap settings changed that need a restart; the relay keeps running with the ones it started with",
		slog.Any("settings", boot.pending))
}
