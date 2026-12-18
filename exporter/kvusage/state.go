package kvusage

import (
	"context"
	"log/slog"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	dropAfter    = 3
	dropAfterAge = time.Minute
)

type failRun struct {
	since time.Time
	count int
}

type flushed struct {
	done map[string]struct{}
	sent map[string]struct{}
}

type failureTally struct {
	failing map[string]setTally
	passed  int
}

type setTally struct {
	records int64
	counts  int64
}

func (e *Engine) failed(
	ctx context.Context, cfg *Config, events []exporter.ExportableEvent, result flushed, now time.Time, err error,
) error {
	done := result.done
	if done == nil {
		return err
	}

	events = e.unwritten(events)
	tally := tallyOf(events, done)

	e.mu.Lock()
	e.track(events)
	e.countFailures(result, tally, now)
	over := len(e.written)+tally.passed > maxRemembered(cfg)
	drop := e.persistent(tally, result.sent, now)

	if !over {
		e.overFlushes = 0
		drop = nil
	}

	e.mu.Unlock()

	switch {
	case len(drop) > 0:
		return e.dropSets(ctx, cfg, events, done, tally, drop, err)
	case over && len(tally.failing) == 0 && e.releaseApplied():
		e.noteCap(ctx, cfg, 0, 0, 0)
		e.forgetWritten()

		return nil
	}

	e.remember(events, done)

	return err
}

func (e *Engine) dropSets(
	ctx context.Context, cfg *Config, events []exporter.ExportableEvent, done map[string]struct{},
	tally failureTally, drop map[string]struct{}, err error,
) error {
	var counts, records int64

	skip := make(map[string]struct{}, len(done)+len(drop))
	for name := range done {
		skip[name] = struct{}{}
	}

	for name := range drop {
		skip[name] = struct{}{}
		counts += tally.failing[name].counts
		records += tally.failing[name].records
	}

	e.dropped.Add(counts)

	e.mu.Lock()
	unconfirmed := 0

	for name := range drop {
		delete(e.fails, name)

		if _, open := e.markers[name]; open {
			unconfirmed++
		}

		delete(e.markers, name)
	}
	e.mu.Unlock()

	e.noteCap(ctx, cfg, int(records), counts, unconfirmed)

	if len(drop) == len(tally.failing) {
		e.forgetWritten()

		return nil
	}

	e.remember(events, skip)

	return err
}

func (e *Engine) releaseApplied() bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.overFlushes++

	return e.overFlushes >= dropAfter
}

func tallyOf(events []exporter.ExportableEvent, done map[string]struct{}) failureTally {
	out := failureTally{failing: map[string]setTally{}}

	for _, event := range events {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			continue
		}

		if _, wrote := done[rec.FlagSet]; wrote {
			out.passed++

			continue
		}

		set := out.failing[rec.FlagSet]
		set.records++
		set.counts += rec.Count
		out.failing[rec.FlagSet] = set
	}

	return out
}

func (e *Engine) countFailures(result flushed, tally failureTally, now time.Time) {
	if e.fails == nil {
		e.fails = map[string]failRun{}
	}

	for name := range result.done {
		delete(e.fails, name)
	}

	for name := range tally.failing {
		if _, sent := result.sent[name]; !sent {
			continue
		}

		run := e.fails[name]
		if run.count == 0 {
			run.since = now
		}

		run.count++
		e.fails[name] = run
	}
}

func (e *Engine) track(events []exporter.ExportableEvent) {
	if e.openBatch == nil {
		e.openBatch = map[*exporter.UsageEvent]struct{}{}
	}

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			e.openBatch[rec] = struct{}{}
		}
	}
}

func (e *Engine) newBatch(events []exporter.ExportableEvent) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.openBatch) == 0 {
		return false
	}

	for _, event := range events {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			continue
		}

		if _, known := e.openBatch[rec]; known {
			return false
		}

		if _, known := e.written[rec]; known {
			return false
		}
	}

	return true
}

func (e *Engine) forgetEvicted(events []exporter.ExportableEvent) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.openBatch) == 0 && len(e.written) == 0 && len(e.markers) == 0 {
		return
	}

	held := make(map[*exporter.UsageEvent]struct{}, len(events))
	sets := make(map[string]struct{}, len(e.fails))

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			held[rec] = struct{}{}
			sets[rec.FlagSet] = struct{}{}
		}
	}

	for name := range e.fails {
		if _, ok := sets[name]; !ok {
			delete(e.fails, name)
		}
	}

	e.pruneAttempts(held)

	for rec := range e.openBatch {
		if _, ok := held[rec]; !ok {
			delete(e.openBatch, rec)
		}
	}

	for rec := range e.written {
		if _, ok := held[rec]; !ok {
			delete(e.written, rec)
		}
	}

	e.remembered.Store(int64(len(e.written)))
}

func (e *Engine) pruneAttempts(held map[*exporter.UsageEvent]struct{}) {
	for name, atts := range e.markers {
		kept := atts[:0]

		for _, att := range atts {
			for rec := range att.records {
				if _, ok := held[rec]; !ok {
					delete(att.records, rec)
				}
			}

			if len(att.records) > 0 {
				kept = append(kept, att)
			}
		}

		// the attempts that were dropped stay in the backing array behind the kept ones: they must not hold their records
		clear(atts[len(kept):])

		if len(kept) == 0 {
			delete(e.markers, name)

			continue
		}

		e.markers[name] = kept
	}
}

func (e *Engine) persistent(tally failureTally, sent map[string]struct{}, now time.Time) map[string]struct{} {
	out := map[string]struct{}{}

	for name := range tally.failing {
		if _, was := sent[name]; !was {
			continue
		}

		run := e.fails[name]
		if run.count >= dropAfter && now.Sub(run.since) >= dropAfterAge {
			out[name] = struct{}{}
		}
	}

	return out
}

func (e *Engine) noteCap(ctx context.Context, cfg *Config, records int, counts int64, unconfirmed int) {
	e.mu.Lock()
	changed := !e.capped
	e.capped = true
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if records == 0 {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter ends a batch that a server without MULTI keeps failing: the memory of written records is full",
			slog.Int("limit", maxRemembered(cfg)),
		)

		return
	}

	logger.LogAttrs(
		ctx,
		slog.LevelWarn,
		"the usage exporter drops the counts of flag sets that cannot be written: the memory of written records is full",
		slog.Int("limit", maxRemembered(cfg)),
		slog.Int("records", records),
		slog.Int64("counts", counts),
		slog.Int("unconfirmed_sets", unconfirmed),
		slog.Int64("total", e.dropped.Load()),
	)
}

func (e *Engine) noteUnconfirmed(ctx context.Context, tally unconfirmedTally) {
	if tally.sets == 0 {
		return
	}

	logctx.Component(logctx.From(ctx), "exporter").LogAttrs(
		ctx,
		slog.LevelWarn,
		"the usage exporter drops the counts of lost answers whose marker may have expired: "+
			"they may or may not be on the server",
		slog.Int("records", tally.records),
		slog.Int64("counts", tally.counts),
		slog.Int("unconfirmed_sets", tally.sets),
		slog.Int64("total", e.dropped.Load()),
	)
}

func (e *Engine) noteDropped(ctx context.Context, lost lossTally) {
	e.dropped.Add(lost.lost)

	e.mu.Lock()
	counts := lost.lost > 0
	changed := lost.code != e.droppedCode || counts != e.droppedCounts
	hadLoss := e.droppedCounts
	e.droppedCode = lost.code
	e.droppedCounts = counts
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if lost.cmds > 0 && lost.lost == 0 {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter runs without a command that the store refuses for good: no count is lost",
			slog.String("code", lost.code),
			slog.String("cause", causeOf(lost.code)),
			slog.String("command", lost.command),
			slog.Int("commands", lost.cmds),
		)

		return
	}

	if lost.cmds > 0 {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter drops counts that the store refuses for good",
			slog.String("code", lost.code),
			slog.String("cause", causeOf(lost.code)),
			slog.Int("commands", lost.cmds),
			slog.Int64("counts", lost.lost),
			slog.Int64("total", e.dropped.Load()),
		)

		return
	}

	if !hadLoss {
		logger.LogAttrs(ctx, slog.LevelInfo, "the store accepts the command that it refused for good again")

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter drops no counts again")
}

func (e *Engine) forgetWritten() {
	e.mu.Lock()
	e.written = nil
	e.slow = nil
	e.fails = nil
	e.openBatch = nil
	e.markers = nil
	e.overFlushes = 0
	e.mu.Unlock()

	e.remembered.Store(0)
}

func (e *Engine) unwritten(events []exporter.ExportableEvent) []exporter.ExportableEvent {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.written) == 0 {
		return events
	}

	out := make([]exporter.ExportableEvent, 0, len(events))

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			if _, done := e.written[rec]; done {
				continue
			}
		}

		out = append(out, event)
	}

	return out
}

func (e *Engine) remember(events []exporter.ExportableEvent, done map[string]struct{}) {
	if len(done) == 0 {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.written == nil {
		e.written = map[*exporter.UsageEvent]struct{}{}
	}

	for _, event := range events {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			continue
		}

		if _, wrote := done[rec.FlagSet]; wrote {
			e.written[rec] = struct{}{}
		}
	}

	e.remembered.Store(int64(len(e.written)))
}

func (e *Engine) settleDelivered(prior attempt) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.written == nil {
		e.written = map[*exporter.UsageEvent]struct{}{}
	}

	for rec := range prior.records {
		e.written[rec] = struct{}{}
	}

	e.remembered.Store(int64(len(e.written)))
}

func (e *Engine) forget(ctx context.Context) {
	e.mu.Lock()
	e.written = nil
	e.slow = nil
	e.fails = nil
	e.openBatch = nil
	e.markers = nil
	e.overFlushes = 0
	was := e.capped
	e.capped = false
	e.mu.Unlock()

	e.remembered.Store(0)

	if was {
		logctx.Component(logctx.From(ctx), "exporter").LogAttrs(ctx, slog.LevelInfo,
			"the usage exporter is under its memory cap again")
	}
}

func (e *Engine) sendOrder(names []string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.slow) == 0 {
		return names
	}

	order := make([]string, 0, len(names))

	for _, name := range names {
		if _, late := e.slow[name]; !late {
			order = append(order, name)
		}
	}

	for _, name := range names {
		if _, late := e.slow[name]; late {
			order = append(order, name)
		}
	}

	return order
}

func (e *Engine) markSlow(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.slow == nil {
		e.slow = map[string]struct{}{}
	}

	e.slow[name] = struct{}{}
}

func (e *Engine) settleSlow(done map[string]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name := range done {
		delete(e.slow, name)
	}
}
