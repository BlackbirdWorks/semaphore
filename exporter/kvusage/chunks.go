package kvusage

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	// FlagsPerTransaction is the most flags that one transaction (one MULTI/EXEC) of a flag set holds. A flag is two
	// counter increments (hour and day) and one member of the last-use set, so a transaction has at most about 1,000
	// commands plus a few of housekeeping, which a store runs in about a millisecond: the single thread of the server
	// serves other clients between two transactions. A flag set with more flags is sent as several transactions.
	FlagsPerTransaction = 500

	// transactionsPerTrip is the most transactions that go in one round trip. The server runs them one after the other
	// and reads other clients between them; a refusal such as READONLY stops the flush before the next trip.
	transactionsPerTrip = 8
)

// chunk is the part of a flag set that one transaction writes: the folded set of its flags and the records of them.
type chunk struct {
	set     *usagefold.Set
	records []exporter.ExportableEvent
}

// chunksOf cuts the records of a flag set into transactions by the position of the flag key in the sorted list of keys
// (500 keys each), so the same records always make the same chunks. A set that fits one transaction is sent as it is.
// The set of each chunk is cut from the folded set: the records are not folded again.
func chunksOf(set *usagefold.Set, records []exporter.ExportableEvent) []chunk {
	if len(set.Last) <= FlagsPerTransaction {
		return []chunk{{set: set, records: records}}
	}

	keys := set.FlagKeys()
	cut := make(map[string]int, len(keys))

	for i, key := range keys {
		cut[key] = i / FlagsPerTransaction
	}

	groups := make([][]exporter.ExportableEvent, (len(keys)+FlagsPerTransaction-1)/FlagsPerTransaction)

	for _, event := range records {
		rec, ok := event.(*exporter.UsageEvent)
		if !ok {
			continue
		}

		if idx, known := cut[rec.Key]; known {
			groups[idx] = append(groups[idx], event)
		}
	}

	parts := set.Partition(len(groups), func(flagKey string) int {
		idx, known := cut[flagKey]
		if !known {
			return -1
		}

		return idx
	})
	out := make([]chunk, 0, len(groups))

	for i, group := range groups {
		if len(group) > 0 && parts[i] != nil {
			out = append(out, chunk{set: parts[i], records: group})
		}
	}

	return out
}

func setNameOf(records []exporter.ExportableEvent) string {
	rec, _ := records[0].(*exporter.UsageEvent)

	return rec.FlagSet
}

// setOutcome is what the transactions of one flag set did in one send.
type setOutcome struct {
	err     error
	settled []exporter.ExportableEvent
	retry   bool
}

// sender sends the transactions of one flag set.
type sender struct {
	eng    *Engine
	cfg    *Config
	client Client
	state  *flushState
	now    time.Time
	keys   layout.Layout
	name   string
	out    setOutcome
	use    bool
}

func (e *Engine) transmit(
	ctx context.Context, snd *sender, chunks []chunk,
) (bool, error) {
	snd.use = e.markersDue(snd.now)

	for start := 0; start < len(chunks) && !snd.state.stopped; {
		size := transactionsPerTrip
		if snd.state.trial {
			// the store refused the last flush: one transaction asks whether it accepts writes now
			size = 1
		}

		end := min(start+size, len(chunks))
		snd.wave(ctx, chunks[start:end], start)
		start = end
	}

	if snd.out.retry && len(snd.out.settled) > 0 {
		// the set is sent again: its transactions that ended (applied, or dropped for good and counted once) are not
		e.markWritten(snd.out.settled)
	}

	return snd.out.retry, snd.out.err
}

func (s *sender) wave(ctx context.Context, wave []chunk, first int) {
	var (
		marks = make([]marker, len(wave))
		txs   = make([][]Op, len(wave))
		live  = ctx.Err() == nil
	)

	for i := range wave {
		marks[i] = s.eng.newMarker(s.keys, s.name, first+i, s.use)
		txs[i] = buildOps(s.cfg.LastUsedRetention, s.keys, s.name, wave[i].set, s.now, marks[i])
	}

	if live {
		s.state.sent[s.name] = struct{}{}
	}

	results := settle(s.client.Exec(ctx, txs), len(wave), s.cfg)
	verdicts := make([]verdict, len(wave))

	var again []int

	for i := range wave {
		verdicts[i] = judge(s.cfg, &results[i], txs[i], marks[i].use)
		if verdicts[i].markerRefused {
			again = append(again, i)
		}
	}

	if len(again) > 0 {
		s.eng.noteMarker(ctx, markerSet, true, s.now)
		s.resendUnmarked(ctx, wave, again, marks, verdicts)
	}

	for i := range wave {
		s.account(ctx, &wave[i], marks[i], verdicts[i], live)
	}

	s.eng.noteWave(ctx, s.state, verdicts)
}

// settle gives a result to each transaction, an unavailable one to each that the client did not answer.
func settle(results []TxResult, want int, cfg *Config) []TxResult {
	if len(results) >= want {
		return results
	}

	out := slices.Grow(results, want-len(results))
	for len(out) < want {
		out = append(out, TxResult{ExecErr: cfg.ErrUnavailable})
	}

	return out
}

// resendUnmarked sends again, without a marker, the transactions whose last command (the marker) the store refused.
func (s *sender) resendUnmarked(ctx context.Context, wave []chunk, again []int, marks []marker, verdicts []verdict) {
	txs := make([][]Op, len(again))

	for pos, i := range again {
		marks[i] = marks[i].without()
		txs[pos] = buildOps(s.cfg.LastUsedRetention, s.keys, s.name, wave[i].set, s.now, marks[i])
	}

	results := settle(s.client.Exec(ctx, txs), len(again), s.cfg)

	for pos, i := range again {
		verdicts[i] = judge(s.cfg, &results[pos], txs[pos], false)
	}
}

// account applies the verdict of one transaction to the memory of the engine.
func (s *sender) account(ctx context.Context, part *chunk, mark marker, res verdict, live bool) {
	switch {
	case res.markerDenied:
		s.eng.noteMarker(ctx, markerSet, true, s.now)
	case res.committed && mark.use:
		s.eng.noteMarker(ctx, markerSet, false, s.now)
	}

	if live && res.retry && ctx.Err() != nil {
		// this call used up the deadline: the sets after it never got their turn
		s.eng.markSlow(s.name)
	}

	if res.ambiguous && live && mark.use {
		s.eng.openMarker(s.name, mark, part.records, s.now)
	}

	s.state.lost.add(res)

	if res.applied {
		s.state.outage = cmp.Or(s.state.outage, res.err)
	}

	if !res.retry {
		// applied or dropped for good: the answer is final, the records are never sent again
		s.out.settled = append(s.out.settled, part.records...)
	}

	if res.retry {
		s.out.retry = true
		s.out.err = cmp.Or(s.out.err, res.err)
	}
}

// noteWave moves the read-only state by what a trip answered.
func (e *Engine) noteWave(ctx context.Context, state *flushState, verdicts []verdict) {
	committed := false

	for i := range verdicts {
		if verdicts[i].readOnly {
			e.suspect.Store(false)
			e.noteReadOnly(ctx, true)

			state.stopped = true

			return
		}

		committed = committed || verdicts[i].committed
	}

	if committed {
		e.suspect.Store(false)
		e.noteReadOnly(ctx, false)

		state.trial = false
	}
}

func (e *Engine) noteReadOnly(ctx context.Context, entering bool) {
	if e.readOnly.Swap(entering) == entering {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if entering {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter's connection points at a read-only endpoint (a replica): nothing is written; "+
				"point the exporter's connection at a writable endpoint (on a Global Datastore, the primary region's "+
				"endpoint); counts wait in the queue until then and the oldest are dropped at its limit",
			slog.String("code", codeReadOnly))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter's store accepts writes again")
}

// markWritten remembers the records of committed transactions of a flag set that is sent again.
func (e *Engine) markWritten(events []exporter.ExportableEvent) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.written == nil {
		e.written = map[*exporter.UsageEvent]struct{}{}
	}

	for _, event := range events {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			e.written[rec] = struct{}{}
		}
	}

	e.remembered.Store(int64(len(e.written)))
}

// startupRole asks a store that was just dialled for its role. A replica is only suspected: a replica can accept
// writes (replica-read-only no), so the exporter is not in the read-only state yet and logs nothing. The first
// flush sends one transaction before the rest (as the read-only state does): if the store refuses it with READONLY
// the state is entered with its warning, before the full flush; if it commits, the rest goes and nothing is
// logged. A client that cannot tell (a cluster client) and a store that refuses ROLE (NOPERM, a managed
// service without the command) leave the state as it is: the check never stops a flush.
func (e *Engine) startupRole(ctx context.Context, client Client) {
	e.mu.Lock()
	check := e.checkRole
	e.checkRole = false
	e.mu.Unlock()

	if !check {
		return
	}

	replica, err := client.Replica(ctx)
	if err != nil {
		logctx.Component(logctx.From(ctx), "exporter").LogAttrs(ctx, slog.LevelDebug,
			"the usage exporter could not read the role of the store: the check is skipped")

		return
	}

	if replica {
		e.suspect.Store(true)
	}
}
