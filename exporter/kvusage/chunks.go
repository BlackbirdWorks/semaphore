package kvusage

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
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
func chunksOf(cfg *Config, set *usagefold.Set, records []exporter.ExportableEvent, now time.Time) ([]chunk, error) {
	keys := set.FlagKeys()
	if len(keys) <= FlagsPerTransaction {
		return []chunk{{set: set, records: records}}, nil
	}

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

	out := make([]chunk, 0, len(groups))

	for _, group := range groups {
		if len(group) == 0 {
			continue
		}

		folded, err := refold(cfg, setNameOf(group), group, now)
		if err != nil {
			return nil, err
		}

		if folded != nil {
			out = append(out, chunk{set: folded, records: group})
		}
	}

	return out, nil
}

func setNameOf(records []exporter.ExportableEvent) string {
	rec, _ := records[0].(*exporter.UsageEvent)

	return rec.FlagSet
}

// setOutcome is what the transactions of one flag set did in one send.
type setOutcome struct {
	err       error
	committed []exporter.ExportableEvent
	retry     bool
}

func (e *Engine) transmit(
	ctx context.Context, cfg *Config, client Client, keys layout.Layout, name string, chunks []chunk, now time.Time,
	state *flushState,
) (bool, error) {
	var (
		out setOutcome
		use = e.markersDue(now)
	)

	for start := 0; start < len(chunks) && !state.stopped; {
		size := transactionsPerTrip
		if state.trial {
			// the store refused the last flush: one transaction asks whether it accepts writes now
			size = 1
		}

		end := min(start+size, len(chunks))
		e.sendWave(ctx, cfg, client, keys, name, chunks[start:end], start, use, now, state, &out)
		start = end
	}

	if out.retry && len(out.committed) > 0 {
		// the set is sent again: what its committed transactions wrote is not
		e.markWritten(out.committed)
	}

	return out.retry, out.err
}

func (e *Engine) sendWave(
	ctx context.Context, cfg *Config, client Client, keys layout.Layout, name string, wave []chunk, first int,
	use bool, now time.Time, state *flushState, out *setOutcome,
) {
	var (
		marks = make([]marker, len(wave))
		txs   = make([][]Op, len(wave))
		live  = ctx.Err() == nil
	)

	for i := range wave {
		marks[i] = e.newMarker(keys, name, first+i, use)
		txs[i] = buildOps(cfg.LastUsedRetention, keys, name, wave[i].set, now, marks[i])
	}

	if live {
		state.sent[name] = struct{}{}
	}

	results := settle(client.Exec(ctx, txs), len(wave), cfg)
	verdicts := make([]verdict, len(wave))

	var again []int

	for i := range wave {
		verdicts[i] = judge(cfg, &results[i], txs[i], marks[i].use)
		if verdicts[i].markerRefused {
			again = append(again, i)
		}
	}

	if len(again) > 0 {
		e.noteMarker(ctx, markerSet, true, now)
		e.resendUnmarked(ctx, cfg, client, keys, name, wave, again, now, marks, verdicts)
	}

	for i := range wave {
		e.account(ctx, name, &wave[i], marks[i], verdicts[i], live, now, state, out)
	}

	e.noteWave(ctx, state, verdicts)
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
func (e *Engine) resendUnmarked(
	ctx context.Context, cfg *Config, client Client, keys layout.Layout, name string, wave []chunk,
	again []int, now time.Time, marks []marker, verdicts []verdict,
) {
	txs := make([][]Op, len(again))

	for n, i := range again {
		marks[i] = marks[i].without()
		txs[n] = buildOps(cfg.LastUsedRetention, keys, name, wave[i].set, now, marks[i])
	}

	results := settle(client.Exec(ctx, txs), len(again), cfg)

	for n, i := range again {
		verdicts[i] = judge(cfg, &results[n], txs[n], false)
	}

}

// account applies the verdict of one transaction to the memory of the engine.
func (e *Engine) account(
	ctx context.Context, name string, c *chunk, mark marker, res verdict, live bool, now time.Time,
	state *flushState, out *setOutcome,
) {
	switch {
	case res.markerDenied:
		e.noteMarker(ctx, markerSet, true, now)
	case res.committed && mark.use:
		e.noteMarker(ctx, markerSet, false, now)
	}

	if live && res.retry && ctx.Err() != nil {
		// this call used up the deadline: the sets after it never got their turn
		e.markSlow(name)
	}

	if res.ambiguous && live && mark.use {
		e.openMarker(name, mark, c.records, now)
	}

	state.lost.add(res)

	if res.applied {
		state.outage = cmpErr(state.outage, res.err)
	}

	if res.committed {
		out.committed = append(out.committed, c.records...)
	}

	if res.retry {
		out.retry = true
		out.err = cmpErr(out.err, res.err)
	}
}

// noteWave moves the read-only state by what a trip answered.
func (e *Engine) noteWave(ctx context.Context, state *flushState, verdicts []verdict) {
	committed := false

	for i := range verdicts {
		if verdicts[i].readOnly {
			e.noteReadOnly(ctx, true)

			state.stopped = true

			return
		}

		committed = committed || verdicts[i].committed
	}

	if committed {
		e.noteReadOnly(ctx, false)

		state.trial = false
	}
}

func (e *Engine) noteReadOnly(ctx context.Context, on bool) {
	if e.readOnly.Swap(on) == on {
		return
	}

	logger := logctx.Component(logctx.From(ctx), "exporter")

	if on {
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
