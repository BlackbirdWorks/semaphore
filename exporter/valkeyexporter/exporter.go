package valkeyexporter

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/replycode"
)

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "valkeyexporter: ".
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("valkeyexporter: closed")
	// ErrUnavailable is the class of a failure that is not a reply of the server and not the end of the context: a
	// connection that was refused, broke or timed out. The error of the client holds the address of the server, so
	// only the class reaches a log.
	ErrUnavailable = errors.New("valkeyexporter: store unavailable")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("valkeyexporter: write failed")
	// ErrTransactionsRefused is the class of a flush that the server stopped before any count was sent: the user may not
	// run MULTI (a missing permission class, "transaction" commands). Nothing was sent, dropped or remembered.
	ErrTransactionsRefused = errors.New("valkeyexporter: transactions refused (the user needs MULTI, EXEC and DISCARD)")
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = layout.DefaultPrefix

// Exporter writes usage records to Valkey. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a store that is down at start does not stop the relay.
	Dial func() (valkey.Client, error)
	// Now is the clock of the pruning and of the expiry of the "last" set; nil takes [clock.Now].
	Now    func() time.Time
	client valkey.Client
	// written holds the records of the flag sets that a failed flush left behind written: the event store sends the
	// same records again, and a set that was written is not counted twice. Guarded by mu; see [Exporter.MaxRemembered].
	written map[*exporter.UsageEvent]struct{}
	// slow holds the flag sets whose last call used up the deadline of a flush: they go last in the next flush, so
	// that a node that does not answer cannot keep the sets of healthy nodes from being sent. Guarded by mu.
	slow map[string]struct{}
	// fails holds, for each flag set of the open batch, its run of failed flushes; a pass removes it. It is cleared
	// with the batch. Guarded by mu.
	fails map[string]failRun
	// openBatch holds the records of the batch that the last failed flush left open, to tell the resend of that batch from
	// a new one. It is cleared with the batch, and bounded by the queue of the manager. Guarded by mu.
	openBatch map[*exporter.UsageEvent]struct{}
	// markers holds, for each flag set of the open batch whose last transaction has an unknown outcome (the answer of
	// EXEC was lost), that attempt: the id of its marker and the records it carried. The next attempt asks the server
	// for the marker before it sends the set again; a marker proves the records of its own transaction and no others.
	// It is cleared with the batch. Guarded by mu.
	markers map[string]attempt
	// markerRetryAt is the instant from which the exporter asks the server for markers again after a refusal. Guarded
	// by mu.
	markerRetryAt time.Time
	// KeyPrefix starts every key; it holds no brace. Empty takes [DefaultKeyPrefix].
	KeyPrefix string
	// droppedCode is the code of the refusal of the last flush, empty for none.
	droppedCode string
	// instance is the random name of this exporter in the key and the ids of its markers, made at the first marker.
	// Guarded by mu.
	instance string
	// HourlyRetention is how long after its end an hourly bucket lives; zero turns hourly buckets off.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero turns daily buckets off.
	DailyRetention time.Duration
	// LastUsedRetention is how long after its last use a flag stays in the "last use" set; zero never prunes it. It
	// is independent of the bucket retentions: "unused for 90 days" needs more than the buckets keep.
	LastUsedRetention time.Duration
	// Timeout bounds the calls of one flush, all of them together. Zero means [storekit.DefaultCloudRequestTimeout].
	Timeout time.Duration
	// MaxRemembered caps the records that the exporter remembers as written; zero takes [DefaultMaxRemembered]. When a
	// failed flush would leave more than that, the flag sets that failed three flushes in a row over a minute are
	// dropped (see [Exporter.Dropped]).
	MaxRemembered int

	// dropped is the number of counts (the sum of the increments) lost to a refusal for good.
	dropped atomic.Int64
	// remembered mirrors len(written) for [Exporter.Remembered].
	remembered atomic.Int64
	mu         sync.Mutex
	closed     bool
	// capped is true after a flush that dropped flag sets at the cap, until a flush ends clean.
	capped bool
	// noTx is true while the server refuses MULTI.
	noTx bool
	// droppedCounts is whether the last flush lost counts: a refusal of a command that carries none is another state.
	droppedCounts bool
	// markerRefused is true while the server refuses the marker commands (SET, GET): the exporter then runs without
	// markers, and a lost answer is repeated blind, as before markers existed.
	markerRefused atomic.Bool
	// setRefused and getRefused say which marker command the server refuses; markerRefused is true when either is.
	// Guarded by mu.
	setRefused, getRefused bool
	// overFlushes counts the flushes in a row over the cap with no set left to send. Guarded by mu.
	overFlushes int
	// markerSeq numbers the transactions of this exporter. Guarded by mu.
	markerSeq uint64
}

// DefaultMaxRemembered caps the memory of the written records of a failed flush. Over it, a flag set that failed
// [dropAfter] flushes in a row is dropped (counted in [Exporter.Dropped]); the batch ends when no set is left to
// resend, so the memory clears and no resend counts a record twice.
const DefaultMaxRemembered = 1 << 16

// dropAfter is the number of flushes in a row that a flag set must fail before the cap may drop it: a short failure (a
// failover, a restart) is retried, a set that stays down is not kept for ever.
const dropAfter = 3

// dropAfterAge is how long a flag set must have been failing, from the first flush of its run, before the cap may drop
// it. The retry of the manager calls Export for each attempt, so three failed flushes can be one second of outage: a
// failover is not a reason to drop.
const dropAfterAge = time.Minute

// markerTTL is how long the marker of a flag set lives on the server after its last transaction. A marker is only read
// after a lost answer. A frozen attempt can stay queued for longer than any retry budget (a kept batch, a marker read
// that keeps failing), so the TTL does not bound it: [markerSafeAge] does, by refusing to take an absent marker of an
// older attempt for "not delivered". The server holds one marker for each flag set and exporter instance, and a marker
// of an instance that is gone expires by itself.
const markerTTL = 2 * time.Hour

// markerSlack is the margin between [markerSafeAge] and [markerTTL]: the age of an attempt starts at the flush time,
// before the request is sent, and the TTL of its marker starts when the server runs EXEC (later by at most the request
// timeout), so the clock of the relay can only read an age that is too large, never too small. The margin covers the
// steps of the clock of the relay, the scheduling of the flush and the rounding of the read.
const markerSlack = 10 * time.Minute

// markerSafeAge is the age from which an absent marker no longer proves that its transaction was not applied: a
// transaction that waited longer than this for its read (the server was down, the set stayed queued) may have had its
// marker expire, with the counts applied.
const markerSafeAge = markerTTL - markerSlack

// markerRetryAfter is how long the exporter runs without markers after the server refused the marker commands before it
// asks again, so that a fixed ACL heals without a restart.
const markerRetryAfter = 10 * time.Minute

// failRun is the run of failed flushes of one flag set.
type failRun struct {
	// since is the time of the first failed flush of the run.
	since time.Time
	// count is the failed flushes in a row.
	count int
}

// rounds is the number of times a flag set whose write may pass is sent in one flush: the first time and one repeat.
const rounds = 2

// Dropped is the sum of the counts that this exporter lost for good since it was built: the increments that the
// server refused with an error that a repeat cannot cure (WRONGTYPE, NOPERM, a command that is not allowed). They are
// never sent again, so that one bad key cannot make every later flush fail.
func (e *Exporter) Dropped() int64 { return e.dropped.Load() }

// MarkerRefused is true while the server refuses the commands of the delivery marker (SET, GET): the exporter then
// sends without markers, and counts can be counted twice after a lost answer, as in versions that had no markers. It
// asks the server again every ten minutes and turns false when the server accepts the marker.
func (e *Exporter) MarkerRefused() bool { return e.markerRefused.Load() }

// Remembered is the number of records that the exporter now remembers as written by a flush that failed.
func (e *Exporter) Remembered() int { return int(e.remembered.Load()) }

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.closed = true

	if e.client != nil {
		e.client.Close()
		e.client = nil
	}

	return nil
}

// Export writes the records in one pipelined batch.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	if len(events) == 0 {
		// nothing is queued, so nothing is pending a resend
		e.forget(ctx)

		return nil
	}

	keys, err := e.layout()
	if err != nil {
		return err
	}

	if e.newBatch(events) {
		// the batch that the memory belongs to never came back (the manager ended it without a call): start clean
		e.forget(ctx)
	}

	e.forgetEvicted(events)

	events = e.unwritten(events)
	if len(events) == 0 {
		// a resend of which every record was written by the flush that failed
		e.forget(ctx)

		return nil
	}

	now := e.clockNow()

	batch, err := usagefold.Fold(events, e.foldOptions(now))
	if err != nil {
		return fmt.Errorf("valkeyexporter: %w", err)
	}

	if len(batch.Sets) == 0 {
		// the batch has nothing to write: the manager consumes it
		e.forget(ctx)

		return nil
	}

	done, sent, err := e.flush(ctx, keys, events, batch, now)
	if err != nil {
		return e.failed(ctx, events, flushed{done: done, sent: sent}, now, err)
	}

	e.forget(ctx)

	return nil
}

// foldOptions is the folding of records into counts at the instant now.
func (e *Exporter) foldOptions(now time.Time) usagefold.Options {
	return usagefold.Options{
		HourlyRetention: e.HourlyRetention, DailyRetention: e.DailyRetention,
		LastUsedRetention: e.LastUsedRetention, Now: func() time.Time { return now },
	}
}

// failed handles a flush that must be repeated. The records of the flag sets that passed are remembered, so that the
// resend of the whole batch skips them. Each flag set that did not pass has its failed flushes in a row counted. Over
// the cap (remembering would pass [Exporter.MaxRemembered]) a set that failed [dropAfter] flushes in a row is dropped:
// its counts go to [Exporter.Dropped], one WARN when it starts, and its records are remembered as skipped, so no resend
// counts them. A set that failed fewer flushes stays for the resend, exactly as below the cap. When no set is left to
// resend the batch ends (nil) and the memory clears. A flush that never reached a set (the dial, the probe, or a
// flush that ended before the set was sent) counts for no failure of that set; the records that the queue of the
// manager evicted are forgotten.
func (e *Exporter) failed(
	ctx context.Context, events []exporter.ExportableEvent, result flushed, now time.Time, err error,
) error {
	done := result.done
	if done == nil {
		return err
	}

	// records that a marker proved delivered during the flush are written: they are neither failing nor counted again
	events = e.unwritten(events)
	tally := tallyOf(events, done)

	e.mu.Lock()
	e.track(events)
	e.countFailures(result, tally, now)
	over := len(e.written)+tally.passed > e.maxRemembered()
	drop := e.persistent(tally, result.sent, now)

	if !over {
		e.overFlushes = 0
		drop = nil
	}

	e.mu.Unlock()

	switch {
	case len(drop) > 0:
		return e.dropSets(ctx, events, done, tally, drop, err)
	case over && len(tally.failing) == 0 && e.releaseApplied():
		e.noteCap(ctx, 0, 0, 0)
		e.forgetWritten()

		return nil
	}

	e.remember(events, done)

	return err
}

// dropSets drops the flag sets in drop (counted in Dropped, logged once), and ends the batch when no set is left to
// resend.
func (e *Exporter) dropSets(
	ctx context.Context, events []exporter.ExportableEvent, done map[string]struct{}, tally failureTally,
	drop map[string]struct{}, err error,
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

	e.noteCap(ctx, int(records), counts, unconfirmed)

	if len(drop) == len(tally.failing) {
		e.forgetWritten()

		return nil
	}

	e.remember(events, skip)

	return err
}

// releaseApplied says whether the memory is over the cap for the [dropAfter]th flush in a row with no set left to send:
// the server ran the commands without MULTI, so the records are applied and only the error keeps the batch.
func (e *Exporter) releaseApplied() bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.overFlushes++

	return e.overFlushes >= dropAfter
}

// failureTally is what a failed flush says of its records.
type failureTally struct {
	failing map[string]setTally
	// passed is the number of records of the sets that passed.
	passed int
}

// setTally is the records and the counts of one flag set that did not pass.
type setTally struct {
	records int64
	counts  int64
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

// flushed is what a failed flush says of the flag sets: the ones that left nothing to send again, and the ones that
// were really sent to the server (a flush that ended before it reached a set did not).
type flushed struct {
	done map[string]struct{}
	sent map[string]struct{}
}

// countFailures counts one more failed flush for each set that was sent and did not pass, and forgets the count of the
// sets that passed. A set that the flush never reached keeps its run as it was. The caller holds the lock.
func (e *Exporter) countFailures(result flushed, tally failureTally, now time.Time) {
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

// track remembers the records of the open batch. The caller holds the lock.
func (e *Exporter) track(events []exporter.ExportableEvent) {
	if e.openBatch == nil {
		e.openBatch = map[*exporter.UsageEvent]struct{}{}
	}

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			e.openBatch[rec] = struct{}{}
		}
	}
}

// newBatch says whether the memory belongs to a batch that is not this one: it holds records, and none of them is in
// events. The manager sends the whole batch again after a failure, so a resend holds at least one remembered record.
func (e *Exporter) newBatch(events []exporter.ExportableEvent) bool {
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

// forgetEvicted drops from the memory the records that the batch does not hold any more: the queue of the manager can
// evict its oldest records while the batch is open, and a record that left the queue is never sent again, so nothing
// of it needs to be known, nor the failure run of a set with no record left. The memory then never holds more than the
// records of the queue.
func (e *Exporter) forgetEvicted(events []exporter.ExportableEvent) {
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

	// a run of failures belongs to the records it was counted for: a set that left the queue starts fresh if it returns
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

// pruneAttempts keeps in each open attempt only the records that the queue still holds, with its own id and time: an
// evicted record is counted by the manager and must neither be sent again nor be counted in Dropped. An attempt with no
// record left goes. The caller holds the lock.
func (e *Exporter) pruneAttempts(held map[*exporter.UsageEvent]struct{}) {
	for name, att := range e.markers {
		for rec := range att.records {
			if _, ok := held[rec]; !ok {
				delete(att.records, rec)
			}
		}

		if len(att.records) == 0 {
			delete(e.markers, name)
		}
	}
}

// persistent returns the failing sets that were sent in this flush and failed [dropAfter] flushes in a row, the first
// of them at least [dropAfterAge] ago. The caller holds the lock.
func (e *Exporter) persistent(tally failureTally, sent map[string]struct{}, now time.Time) map[string]struct{} {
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

// noteCap logs when the cap starts to drop flag sets, or to release applied records (WARN); the INFO that it stopped
// comes from forget.
func (e *Exporter) noteCap(ctx context.Context, records int, counts int64, unconfirmed int) {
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
			slog.Int("limit", e.maxRemembered()),
		)

		return
	}

	logger.LogAttrs(
		ctx,
		slog.LevelWarn,
		"the usage exporter drops the counts of flag sets that cannot be written: the memory of written records is full",
		slog.Int("limit", e.maxRemembered()),
		slog.Int("records", records),
		slog.Int64("counts", counts),
		slog.Int("unconfirmed_sets", unconfirmed),
		slog.Int64("total", e.dropped.Load()),
	)
}

// noteUnconfirmed logs, once for each flush that did it, the frozen records that were not sent again because their
// marker is older than [markerSafeAge] and absent: they may be on the server. Each such drop is a loss that nothing
// else reports, so none is left out; the cap flag is not used (it belongs to the cap alone).
func (e *Exporter) noteUnconfirmed(ctx context.Context, tally unconfirmedTally) {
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

// forgetWritten clears the memory of written records, keeping the state of the cap for the log of the next clean flush.
func (e *Exporter) forgetWritten() {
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

func (e *Exporter) maxRemembered() int {
	if e.MaxRemembered <= 0 {
		return DefaultMaxRemembered
	}

	return e.MaxRemembered
}

// unwritten leaves out the records that an earlier failed flush wrote. The event store hands the same record values
// (pointers) of a batch back when a flush fails; a new batch holds new values, even when its counts are equal.
func (e *Exporter) unwritten(events []exporter.ExportableEvent) []exporter.ExportableEvent {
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

// remember keeps the records of the flag sets in done, which a failed flush left behind written.
func (e *Exporter) remember(events []exporter.ExportableEvent, done map[string]struct{}) {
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

// forget clears the memory of written records, after an export that the manager consumes (it returned nil).
func (e *Exporter) forget(ctx context.Context) {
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

// flush writes each flag set as one transaction (MULTI, the commands, EXEC) each as one pipeline. A set that the server
// did not commit and that may pass (a connection that broke, a server that is loading, a login that failed) is sent
// again once, alone: a committed set never is. A set that the server refuses for good is dropped and counted. It
// returns the sets that left nothing to send again (written or dropped), and an error when the flush must be repeated.
func (e *Exporter) flush(
	ctx context.Context, keys layout.Layout, events []exporter.ExportableEvent, batch usagefold.Batch, now time.Time,
) (map[string]struct{}, map[string]struct{}, error) {
	e.mu.Lock()
	err := e.open()
	client := e.client
	e.mu.Unlock()

	if err != nil {
		return nil, nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

	err = e.probe(ctx, client)
	if err != nil {
		return nil, nil, err
	}

	var (
		state   = newFlushState(events, batch)
		first   error
		pending = e.sendOrder(batch.SetNames())
	)

	for round := 0; round < rounds && len(pending) > 0; round++ {
		var failed error

		pending, failed = e.round(ctx, client, keys, pending, now, &state)
		first = cmpErr(first, failed)
	}

	e.noteDropped(ctx, state.lost)
	e.noteUnconfirmed(ctx, state.unconfirmed)

	done := make(map[string]struct{}, len(batch.Sets))
	for name := range batch.Sets {
		done[name] = struct{}{}
	}

	for _, name := range pending {
		delete(done, name)
	}

	e.settleSlow(done)
	e.settleMarkers(done)

	switch {
	case len(pending) > 0:
		return done, state.sent, fmt.Errorf(
			"%w: %d of %d flag sets not written: %w", ErrBatch, len(pending), len(batch.Sets), first)
	case state.outage != nil:
		return done, state.sent, fmt.Errorf("%w: the server refused MULTI: %w", ErrBatch, state.outage)
	}

	return done, state.sent, nil
}

// sendOrder puts the flag sets whose last call used up the deadline of a flush after all others, so that a node that
// does not answer holds back the sets of healthy nodes only in the flush that first meets it.
func (e *Exporter) sendOrder(names []string) []string {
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

func (e *Exporter) markSlow(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.slow == nil {
		e.slow = map[string]struct{}{}
	}

	e.slow[name] = struct{}{}
}

// settleSlow forgets the slow flag sets that this flush delivered.
func (e *Exporter) settleSlow(done map[string]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name := range done {
		delete(e.slow, name)
	}
}

// probe proves that the connection accepts transactions before any count is sent: MULTI and DISCARD in one round trip.
// Both are keyless, so the valkey-go cluster client sends them to one node of its choice (the primary of the first slot
// it knows), not to the node of the first flag set; ACLs are per user and normally the same on every node, and a node
// that refuses MULTI later is judged by [judgeMultiRefused] when its set is sent. A refused MULTI fails the flush with
// nothing sent, dropped or remembered.
func (e *Exporter) probe(ctx context.Context, client valkey.Client) error {
	replies := client.DoMulti(ctx, client.B().Multi().Build(), client.B().Discard().Build())

	err := replies[0].Error()
	e.noteTransactions(ctx, err)

	if err == nil {
		return nil
	}

	cause := replyOnly(err)

	if code, replied := replyCodeOf(err); replied && code == codeNoPerm {
		return fmt.Errorf("%w: %w: %w", ErrBatch, ErrTransactionsRefused, cause)
	}

	return fmt.Errorf("%w: %w", ErrBatch, cause)
}

// noteTransactions logs when the server starts to refuse MULTI (WARN) and when it accepts it again (INFO).
func (e *Exporter) noteTransactions(ctx context.Context, err error) {
	refused := err != nil

	e.mu.Lock()
	changed := refused != e.noTx
	e.noTx = refused
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if refused {
		code, _ := replyCodeOf(err)
		logger.LogAttrs(ctx, slog.LevelWarn, "the usage exporter cannot start a transaction: nothing is sent",
			slog.String("code", code))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter can start a transaction again")
}

// flushState is what the rounds of one flush collect.
type flushState struct {
	// sent holds the flag sets whose transaction was sent while the context of the flush was alive: a set after the
	// end of the flush never reached the server.
	sent map[string]struct{}
	// outage is the first failure of a set whose commands ran without a transaction (the server refused MULTI only):
	// the set is written and not sent again, and the flush fails so that the operator sees the refusal.
	outage error
	// bySet holds the records of the flush for each flag set. A transaction takes its records from [Exporter.owed]
	// only, never from here or from batch directly.
	bySet map[string][]exporter.ExportableEvent
	// batch is the fold of all records of the flush: [Exporter.owed] hands out its set while nothing of it was written.
	batch usagefold.Batch
	lost  lossTally
	// unconfirmed is what this flush dropped because an absent marker was too old to prove "not delivered".
	unconfirmed unconfirmedTally
}

// unconfirmedTally is the frozen attempts that a flush dropped for an absent marker older than [markerSafeAge].
type unconfirmedTally struct {
	sets    int
	records int
	counts  int64
}

func newFlushState(events []exporter.ExportableEvent, batch usagefold.Batch) flushState {
	state := flushState{sent: map[string]struct{}{}, batch: batch, bySet: map[string][]exporter.ExportableEvent{}}

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			state.bySet[rec.FlagSet] = append(state.bySet[rec.FlagSet], event)
		}
	}

	return state
}

// cmpErr keeps the first error that is set.
func cmpErr(first, next error) error {
	if first != nil {
		return first
	}

	return next
}

func (e *Exporter) timeout() time.Duration {
	if e.Timeout <= 0 {
		return storekit.DefaultCloudRequestTimeout
	}

	return e.Timeout
}

// round sends the pending flag sets and returns the ones that may still be sent, with the first error.
func (e *Exporter) round(
	ctx context.Context, client valkey.Client, keys layout.Layout, pending []string, now time.Time, state *flushState,
) ([]string, error) {
	var (
		retry []string
		first error
	)

	// one pipeline for each flag set: on a cluster the commands of one call must share a slot, and a transaction's keys
	// do (the hash tag of the flag set)
	for _, name := range pending {
		again, failure := e.sendSet(ctx, client, keys, name, now, state)
		if again {
			retry = append(retry, name)
			first = cmpErr(first, failure)
		}
	}

	return retry, first
}

// sendSet sends one flag set: it first settles the outcome of an earlier lost answer, then sends what [Exporter.owed]
// says is still owed. It returns true and the failure when the set may still be sent.
//
// A marker proves the records of the transaction that wrote it. When it is present, those records are written, so the
// set owes only the records that came after that transaction (the event store hands back everything that is pending);
// when it is absent, the set owes every record. Every round asks again, so a record that was delivered is never sent.
func (e *Exporter) sendSet(
	ctx context.Context, client valkey.Client, keys layout.Layout, name string, now time.Time, state *flushState,
) (bool, error) {
	stop, err := e.settleEarlier(ctx, client, keys, name, now, state)
	if stop {
		return err != nil, err
	}

	set, carried, err := e.owed(state, name, now)
	if err != nil {
		return true, err
	}

	if set == nil {
		// every record of the set is written
		return false, nil
	}

	marker, verdict, live := e.transmit(ctx, client, keys, name, set, now, state)

	if live && verdict.retry && ctx.Err() != nil {
		// this call used up the deadline: the sets after it never got their turn
		e.markSlow(name)
	}

	if verdict.ambiguous && live && marker.use {
		e.openMarker(name, marker.id, carried, now)
	}

	state.lost.add(verdict)

	if verdict.applied {
		state.outage = cmpErr(state.outage, verdict.err)
	}

	return verdict.retry, verdict.err
}

// transmit sends one transaction of the flag set and reads its replies. A server that refuses the marker command alone
// has applied nothing: the same set goes out again at once, without a marker. It returns the marker that the answered
// transaction carried (use is false when it had none) and whether the context of the flush was alive when it went out.
func (e *Exporter) transmit(
	ctx context.Context, client valkey.Client, keys layout.Layout, name string, set *usagefold.Set, now time.Time,
	state *flushState,
) (marker, verdict, bool) {
	marker := e.newMarker(keys, name, now)
	held := e.transaction(client, keys, name, set, now, marker)
	live := ctx.Err() == nil

	if live {
		state.sent[name] = struct{}{}
	}

	result := judge(client.DoMulti(ctx, held.cmds...), &held, marker.use)

	if result.markerRefused {
		e.noteMarker(ctx, markerSet, true, now)

		marker = marker.without()
		held = e.transaction(client, keys, name, set, now, marker)
		result = judge(client.DoMulti(ctx, held.cmds...), &held, false)
	}

	switch {
	case result.markerDenied:
		e.noteMarker(ctx, markerSet, true, now)
	case result.committed && marker.use:
		e.noteMarker(ctx, markerSet, false, now)
	}

	return marker, result, live
}

// settleEarlier settles the outcome of an earlier lost answer of the flag set. It returns stop with the error when the
// outcome cannot be read (the set is kept, never sent blindly). A marker that proves the attempt delivered writes its
// records, which [Exporter.owed] then leaves out.
func (e *Exporter) settleEarlier(
	ctx context.Context, client valkey.Client, keys layout.Layout, name string, now time.Time, state *flushState,
) (bool, error) {
	live := ctx.Err() == nil
	prior, _ := e.attemptOf(name)

	delivered, unknown, err := e.resolve(ctx, client, keys, name, now)
	if err != nil {
		if live {
			state.sent[name] = struct{}{}

			if ctx.Err() != nil {
				e.markSlow(name)
			}
		}

		return true, err
	}

	switch {
	case delivered:
		e.settleDelivered(prior)
	case unknown:
		// not sent again: a double count is worse than an honest, counted loss
		e.settleDelivered(prior)
		e.dropped.Add(prior.counts())

		state.unconfirmed.sets++
		state.unconfirmed.records += len(prior.records)
		state.unconfirmed.counts += prior.counts()
	}

	return false, nil
}

// owed is the one answer to "what is still owed for this flag set": its records of this flush that no marker or
// earlier round wrote, folded into the set to send, and the records themselves. A nil set means nothing is owed. Every
// transaction of a flush (each round, the marker-less repeat) and every frozen attempt takes its records from here, so
// a record that was delivered is never sent again and a frozen attempt carries exactly what its transaction sent.
func (e *Exporter) owed(
	state *flushState, name string, now time.Time,
) (*usagefold.Set, []exporter.ExportableEvent, error) {
	all := state.bySet[name]
	records := e.unwritten(all)

	switch {
	case len(records) == 0:
		return nil, nil, nil
	case len(records) == len(all):
		return state.batch.Sets[name], records, nil
	}

	set, err := e.refold(name, records, now)

	return set, records, err
}

// settleDelivered writes the records of the delivered attempt into the memory of written records, so that no resend
// counts them again.
func (e *Exporter) settleDelivered(prior attempt) {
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

// refold folds the records of one flag set.
func (e *Exporter) refold(name string, records []exporter.ExportableEvent, now time.Time) (*usagefold.Set, error) {
	batch, err := usagefold.Fold(records, e.foldOptions(now))
	if err != nil {
		return nil, fmt.Errorf("valkeyexporter: %w", err)
	}

	return batch.Sets[name], nil
}

// group is the transaction of one flag set.
type group struct {
	name string
	cmds []valkey.Completed
	// weights holds, for each command between MULTI and EXEC, the increment of a HINCRBY and zero for any other.
	weights []int64
	// verbs holds the name of each of those commands, taken when the command was built: the client takes the buffer of
	// a command back once it was sent.
	verbs []string
}

// verbOf is the name of the i-th command between MULTI and EXEC, the verb only; there is one for each weight.
func (g *group) verbOf(i int) string { return g.verbs[i] }

// verdict is what the replies of one transaction say.
type verdict struct {
	err error
	// code is the code of the refusal that dropped counts, empty for none; command is the name of the first command
	// that was refused (the verb only, never a key or an argument).
	code    string
	command string
	// lost is the sum of the increments that the server refused for good; refused is the number of commands.
	lost    int64
	refused int
	// retry is true when the set was not committed and a repeat may pass.
	retry bool
	// ambiguous is true when the answer of the server was lost (the connection broke, the deadline ended, or the answer
	// of EXEC is not that of a transaction): the server may have applied the set, so a repeat must first ask for its
	// marker. A reply of the server (a refusal) is never ambiguous.
	ambiguous bool
	// committed is true when EXEC answered as a transaction does: the commands ran.
	committed bool
	// markerRefused is true when the server refused the marker command alone: nothing was applied, and the set can go
	// out again without the marker.
	markerRefused bool
	// markerDenied is true when the transaction was committed and the server refused only the marker command, when EXEC
	// ran it: the set is applied, never sent again, and the exporter runs without markers.
	markerDenied bool
	// applied is true when the server refused MULTI but ran the commands that followed, outside a transaction: the set
	// is written as far as the server allowed and is not sent again.
	applied bool
}

// judge reads the replies of one transaction: MULTI, one reply for each queued command, EXEC.
//
// A set is dropped only for a refusal that concerns its own commands and that no later flush can cure: a command that
// the ACL refuses (NOPERM), a key of another type (WRONGTYPE) or a command that is wrong (ERR), each when queued after
// an accepted MULTI. Everything else fails the flush and leaves the set to the next one: a failed login (NOAUTH,
// WRONGPASS), a refusal of MULTI or EXEC themselves (an ACL that misses them is an outage of every set), a server that
// cannot serve now (LOADING, OOM, READONLY, MOVED) and any code this table does not know.
func judge(replies []valkey.ValkeyResult, held *group, marked bool) verdict {
	weights := held.weights

	if replies[0].Error() != nil {
		return judgeMultiRefused(replies, held)
	}

	if marked && markerRefusedOnly(replies) {
		return verdict{retry: true, markerRefused: true, err: &replyError{code: codeNoPerm}}
	}

	execErr := replies[len(replies)-1].Error()
	if execErr == nil {
		return judgeCommitted(replies[len(replies)-1], held, marked)
	}

	for i, reply := range replies[1 : len(replies)-1] {
		code, replied := replyCodeOf(reply.Error())
		if !replied || code == codeExecAbort {
			continue
		}

		if refusedForGood(code) {
			// refused for good before anything ran: the whole set is lost
			var total int64
			for _, weight := range weights {
				total += weight
			}

			return verdict{code: code, command: held.verbOf(i), lost: total, refused: len(weights)}
		}

		return verdict{retry: true, err: replyOnly(reply.Error())}
	}

	// a connection that broke, a deadline, or EXEC itself refused: nothing is known to be applied for the first, and
	// nothing is applied for the others
	return verdict{retry: true, err: execCause(execErr), ambiguous: !replied(execErr)}
}

// markerRefusedOnly says whether the one command that the server refused at queue time is the last one, the SET of the
// marker, by permission: every other command was queued.
func markerRefusedOnly(replies []valkey.ValkeyResult) bool {
	commands := replies[1 : len(replies)-1]

	for _, reply := range commands[:len(commands)-1] {
		if reply.Error() != nil {
			return false
		}
	}

	code, replied := replyCodeOf(commands[len(commands)-1].Error())

	return replied && code == codeNoPerm
}

// replied says whether err is the reply of a server, not a failure of the connection or the end of a context.
func replied(err error) bool {
	_, ok := valkey.IsValkeyErr(err)

	return ok
}

// execCause is [replyOnly] of the failure of EXEC. A server that refuses EXEC by ACL answers EXECABORT and names the
// NOPERM in its text; the class that the operator needs is NOPERM.
func execCause(err error) error {
	code, replied := replyCodeOf(err)
	if replied && code == codeExecAbort && strings.Contains(err.Error(), codeNoPerm) {
		return &replyError{code: codeNoPerm}
	}

	return replyOnly(err)
}

// judgeMultiRefused reads the replies of a transaction whose MULTI the server refused: a failed login or a refusal of
// MULTI itself. The set is repeated. The exception is a server that ran the commands after it (an ACL that refuses
// MULTI only): they were applied outside a transaction, so the set is not sent again, and the flush fails. The records
// of a set are folded into commands, so a command that failed there cannot be sent alone without risking the commands
// that applied: every command that answered an error counts as lost, whatever the code, and is logged.
func judgeMultiRefused(replies []valkey.ValkeyResult, held *group) verdict {
	weights := held.weights
	out := verdict{err: replyOnly(replies[0].Error())}
	commands := replies[1 : len(replies)-1]

	for _, reply := range commands {
		if reply.Error() != nil {
			continue
		}

		queued, err := reply.ToString()
		if err != nil || queued != "QUEUED" {
			out.applied = true
		}
	}

	if !out.applied {
		// nothing ran: the counts are not lost
		return verdict{retry: true, err: out.err, ambiguous: !replied(replies[0].Error())}
	}

	for i, reply := range commands {
		err := reply.Error()
		if err == nil {
			continue
		}

		if out.refused == 0 {
			out.code = failureCode(err)
			out.command = held.verbOf(i)
		}

		out.lost += weights[i]
		out.refused++
	}

	return out
}

// failureCode is the code of the reply of a failed command, or a class word when the server did not reply.
func failureCode(err error) string {
	if code, replied := replyCodeOf(err); replied {
		return code
	}

	return "UNAVAILABLE"
}

// judgeCommitted counts the commands of a committed transaction that failed when they ran (WRONGTYPE on a key that
// holds another type): the server applied the others, so the set is done and the failed counts are lost. A marker SET
// that a server refused by permission when EXEC ran it (an ACL checked at that time) is no lost count: the set was
// applied without its marker, and the verdict says so.
func judgeCommitted(exec valkey.ValkeyResult, held *group, marked bool) verdict {
	weights := held.weights

	elems, err := exec.ToArray()
	if err != nil || len(elems) != len(weights) {
		// not an answer of a transaction: unknown what was applied
		return verdict{retry: true, err: ErrUnavailable, ambiguous: true}
	}

	out := verdict{committed: true}

	for i, elem := range elems {
		code, replied := replyCodeOf(elem.Error())
		if !replied {
			continue
		}

		if marked && i == len(elems)-1 && code == codeNoPerm {
			out.markerDenied = true

			continue
		}

		if out.refused == 0 {
			out.code = code
			out.command = held.verbOf(i)
		}

		out.lost += weights[i]
		out.refused++
	}

	return out
}

// codeExecAbort is the reply of EXEC for a transaction that a refused command discarded.
const codeExecAbort = "EXECABORT"

// codeNoPerm is the reply of a command that the ACL of the user refuses.
const codeNoPerm = "NOPERM"

func replyCodeOf(err error) (string, bool) {
	if err == nil {
		return "", false
	}

	if _, replied := valkey.IsValkeyErr(err); !replied {
		return "", false
	}

	return replycode.Of(err.Error()), true
}

// refusedForGood says whether the reply of a queued command is a refusal that no later flush cures.
func refusedForGood(code string) bool {
	switch code {
	case codeNoPerm, "WRONGTYPE", "ERR":
		return true
	}

	return false
}

// causeOf names the class of a refusal for the log: the code only.
func causeOf(code string) string {
	switch code {
	case codeNoPerm:
		return "a missing permission"
	case "WRONGTYPE":
		return "a key of another type"
	}

	return "a command the server refuses"
}

// lossTally is what a flush dropped for good.
type lossTally struct {
	code    string
	command string
	lost    int64
	cmds    int
}

func (t *lossTally) add(res verdict) {
	if res.refused == 0 {
		return
	}

	if t.cmds == 0 {
		t.code = res.code
		t.command = res.command
	}

	t.lost += res.lost
	t.cmds += res.refused
}

// noteDropped counts the lost increments and logs when a flush first drops some, when the code changes, when counts
// start to be lost after a refusal that lost none, and when a flush drops none again. The record holds the code and
// the numbers, never a key or a flag set.
func (e *Exporter) noteDropped(ctx context.Context, lost lossTally) {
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
		// a command that carries no count was refused (an expiry, a last-used stamp): nothing was dropped
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"the usage exporter runs without a command that Valkey refuses for good: no count is lost",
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
			"the usage exporter drops counts that Valkey refuses for good",
			slog.String("code", lost.code),
			slog.String("cause", causeOf(lost.code)),
			slog.Int("commands", lost.cmds),
			slog.Int64("counts", lost.lost),
			slog.Int64("total", e.dropped.Load()),
		)

		return
	}

	if !hadLoss {
		// the refusal before lost no count: nothing was dropped, the command is accepted again
		logger.LogAttrs(ctx, slog.LevelInfo, "Valkey accepts the command that it refused for good again")

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter drops no counts again")
}

// open makes the client when there is none; the caller holds the lock.
func (e *Exporter) open() error {
	if e.closed {
		return ErrClosed
	}

	if e.client != nil {
		return nil
	}

	client, err := e.Dial()
	if err != nil {
		return fmt.Errorf("valkeyexporter: connect: %w", err)
	}

	e.client = client

	return nil
}

func (e *Exporter) clockNow() time.Time {
	if e.Now != nil {
		return e.Now()
	}

	return clock.Now()
}

// layout is the key layout of the exporter's prefix, the one the reader package uses.
func (e *Exporter) layout() (layout.Layout, error) {
	keys, err := layout.New(e.KeyPrefix)
	if err != nil {
		return layout.Layout{}, fmt.Errorf("valkeyexporter: %w", err)
	}

	return keys, nil
}

// transaction builds the commands of one flag set between MULTI and EXEC. All its keys carry the hash tag of the flag
// set, so they are one cluster slot.
func (e *Exporter) transaction(
	client valkey.Client, keys layout.Layout, name string, set *usagefold.Set, now time.Time, marker marker,
) group {
	out := group{name: name, cmds: []valkey.Completed{client.B().Multi().Build()}}

	add := func(cmd valkey.Completed, weight int64) {
		out.cmds = append(out.cmds, cmd)
		out.weights = append(out.weights, weight)

		// a built command always starts with its name
		out.verbs = append(out.verbs, cmd.Commands()[0])
	}

	horizon := e.LastUsedRetention
	cutoff := usagefold.Cutoff(now, horizon)

	for _, held := range set.KeyedBuckets(keys, name) {
		for _, flag := range held.FlagKeys() {
			add(client.B().Hincrby().Key(held.Key).Field(flag).Increment(held.Counts[flag]).Build(), held.Counts[flag])
		}

		add(client.B().Expireat().Key(held.Key).Timestamp(held.ExpireAt.Unix()).Build(), 0)
	}

	lastKey := keys.LastKey(name)
	members := client.B().Zadd().Key(lastKey).Gt().ScoreMember()

	for _, flag := range set.FlagKeys() {
		members = members.ScoreMember(float64(set.Last[flag]), flag)
	}

	add(members.Build(), 0)

	if horizon <= 0 {
		// never prune: a ttl that a replica of an older setting put back goes with every flush
		add(client.B().Persist().Key(lastKey).Build(), 0)
	} else {
		add(client.B().Zremrangebyscore().Key(lastKey).Min("-inf").Max("("+strconv.FormatInt(cutoff, 10)).Build(), 0)
		add(client.B().Expireat().Key(lastKey).Timestamp(set.LastExpireAt.Unix()).Build(), 0)
	}

	if marker.use {
		// the marker is written by the transaction itself, so it holds the id of this transaction exactly when the
		// commands above were applied; the TTL is relative, so the clock of the relay does not decide it
		add(client.B().Set().Key(marker.key).Value(marker.id).ExSeconds(int64(markerTTL/time.Second)).Build(), 0)
	}

	out.cmds = append(out.cmds, client.B().Exec().Build())

	return out
}

// marker is the proof that one transaction was applied: one key for each flag set and exporter instance (so the same
// cluster slot as the other keys of the set) that the transaction writes with a TTL and with its own id as the value.
type marker struct {
	id  string
	key string
	// use is false when the transaction goes out without a marker (the server refuses the marker commands).
	use bool
}

// without is the same transaction without a marker.
func (marker) without() marker { return marker{} }

// newMarker names the marker of the next transaction of a flag set. The id holds a random name of this exporter and a
// number, so two transactions never share it, whichever relay replica or batch they come from; it holds nothing of the
// records. The key holds the name of the exporter only, so the server keeps one key for each flag set and exporter.
func (e *Exporter) newMarker(keys layout.Layout, name string, now time.Time) marker {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.instance == "" {
		e.instance = rand.Text()
	}

	e.markerSeq++
	id := e.instance + "-" + strconv.FormatUint(e.markerSeq, 10)

	return marker{id: id, key: keys.MarkerKey(name, e.instance), use: e.markerDue(now)}
}

// markerDue says whether the next transaction carries a marker: always, but after a refusal only once for each
// [markerRetryAfter]. The caller holds the lock.
func (e *Exporter) markerDue(now time.Time) bool {
	if !e.markerRefused.Load() {
		return true
	}

	if now.Before(e.markerRetryAt) {
		return false
	}

	e.markerRetryAt = now.Add(markerRetryAfter)

	return true
}

// markerCommand is the marker command that the server accepted or refused.
type markerCommand int

const (
	markerSet markerCommand = iota
	markerGet
)

// noteMarker records whether the server refuses a marker command, and logs the change: WARN when the exporter starts
// to run without markers, INFO when neither command is refused any more. A refusal of GET is cleared by a GET that the
// server answers, never by a SET that it accepts: a marker that cannot be read settles nothing. The log names the
// commands, never a key.
func (e *Exporter) noteMarker(ctx context.Context, command markerCommand, refused bool, now time.Time) {
	if !refused && !e.markerRefused.Load() {
		return
	}

	e.mu.Lock()

	flag := &e.setRefused
	if command == markerGet {
		flag = &e.getRefused
	}

	if *flag == refused {
		e.mu.Unlock()

		return
	}

	*flag = refused
	refusing := e.setRefused || e.getRefused
	changed := e.markerRefused.Swap(refusing) != refusing

	if refused {
		e.markerRetryAt = now.Add(markerRetryAfter)
	}
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if refused {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter runs without delivery markers: the user needs SET and GET on the key prefix; "+
				"until then a count can be counted twice after a lost answer",
			slog.String("code", codeNoPerm))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter writes its delivery markers again")
}

// attempt is a transaction whose outcome is unknown: the id of its marker and the records it carried.
type attempt struct {
	records map[*exporter.UsageEvent]struct{}
	// at is when the transaction, and with it its marker, was sent (the clock of the exporter).
	at time.Time
	id string
}

// counts is the sum of the counts of the records of the attempt.
func (a attempt) counts() int64 {
	var sum int64

	for rec := range a.records {
		sum += rec.Count
	}

	return sum
}

// attemptOf returns the open attempt of the flag set, if there is one.
func (e *Exporter) attemptOf(name string) (attempt, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	held, open := e.markers[name]

	return held, open
}

// openMarker remembers that the outcome of the transaction with this marker, which carried these records, is unknown.
func (e *Exporter) openMarker(name, id string, carried []exporter.ExportableEvent, sent time.Time) {
	records := make(map[*exporter.UsageEvent]struct{}, len(carried))

	for _, event := range carried {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			records[rec] = struct{}{}
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.markers == nil {
		e.markers = map[string]attempt{}
	}

	e.markers[name] = attempt{id: id, records: records, at: sent}
}

// settleMarkers forgets the markers of the flag sets that this flush delivered.
func (e *Exporter) settleMarkers(done map[string]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name := range done {
		delete(e.markers, name)
	}
}

// resolve settles the unknown outcome of an earlier transaction of the flag set, if there is one: one read of its
// marker with one GET. delivered is true when the marker holds the id of that transaction (the server applied it: its
// records are not sent again). Any other value, or none, means it did not: the records are sent as a new transaction.
// An error means the outcome is still unknown. unknown is true when the marker is absent but the attempt is older than
// [markerSafeAge]: the marker may have expired after the server applied the transaction, so nothing may be sent again.
func (e *Exporter) resolve(
	ctx context.Context, client valkey.Client, keys layout.Layout, name string, now time.Time,
) (bool, bool, error) {
	e.mu.Lock()
	prior, open := e.markers[name]
	instance := e.instance
	e.mu.Unlock()

	if !open {
		return false, false, nil
	}

	held, err := client.Do(ctx, client.B().Get().Key(keys.MarkerKey(name, instance)).Build()).ToString()

	switch {
	case err == nil:
	case valkey.IsValkeyNil(err):
		held = ""
	default:
		if code, replied := replyCodeOf(err); replied && code == codeNoPerm {
			// the user may not read markers: the outcome cannot be known, so the set is repeated as it was before
			// markers, and the exporter runs without them until the server accepts them
			e.noteMarker(ctx, markerGet, true, now)
			e.mu.Lock()
			delete(e.markers, name)
			e.mu.Unlock()

			return false, false, nil
		}

		return false, false, fmt.Errorf("%w: the outcome of the last attempt is unknown: %w", ErrBatch, replyOnly(err))
	}

	e.noteMarker(ctx, markerGet, false, now)

	e.mu.Lock()
	delete(e.markers, name)
	e.mu.Unlock()

	if held == prior.id {
		return true, false, nil
	}

	return false, e.clockNow().Sub(prior.at) > markerSafeAge, nil
}

// replyError is the error of a command that the server answered. It keeps the code word of the reply only: the text of
// a reply can hold a key name (an ACL refusal names the key, and so the flag set) or an address (MOVED).
type replyError struct{ code string }

func (e *replyError) Error() string { return "valkeyexporter: store replied " + e.code }

// replyOnly reduces the error of a command. A reply of the server is reduced to its code word (NOPERM, MOVED,
// WRONGTYPE, ERR) and the end of a context is kept; any other failure (the error of the client holds the address of the
// server) is [ErrUnavailable].
func replyOnly(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if _, replied := valkey.IsValkeyErr(err); replied {
		return &replyError{code: replycode.Of(err.Error())}
	}

	return ErrUnavailable
}
