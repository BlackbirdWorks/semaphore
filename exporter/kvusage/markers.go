package kvusage

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	markerTTL        = 2 * time.Hour
	markerSlack      = 10 * time.Minute
	markerSafeAge    = markerTTL - markerSlack
	markerRetryAfter = 10 * time.Minute
)

// opsAfterBuckets is the most operations buildOps adds after the ones of the buckets: the last-use set, its trim and
// expiry, and the marker.
const opsAfterBuckets = 4

const (
	markerSet markerCommand = iota
	markerGet
)

type marker struct {
	id  string
	key string
	use bool
}

type markerCommand int

// attempt is one transaction whose answer was lost: the records it carried, and the key and id of its marker.
type attempt struct {
	records map[*exporter.UsageEvent]struct{}
	at      time.Time
	id      string
	key     string
}

func buildOps(
	horizon time.Duration, keys layout.Layout, name string, set *usagefold.Set, now time.Time, mark marker,
) []Op {
	cutoff := usagefold.Cutoff(now, horizon)

	// every use is in an hourly and in a daily bucket: the hourly ones name the daily one that holds the same uses
	rollup := map[string]string{}

	for _, held := range set.Hours {
		hour := keys.HourBucket(name, held.Start)
		rollup[hour.Key] = keys.DayBucket(name, hour.Start).Key
	}

	buckets := set.KeyedBuckets(keys, name)

	// the size of the list is known: it is one increment for each count and one expiry for each bucket, and at most
	// four more, so that it is allocated once and not grown by doubling
	size := len(buckets) + opsAfterBuckets

	for _, held := range buckets {
		size += len(held.Counts)
	}

	ops := make([]Op, 0, size)

	for _, held := range buckets {
		group, hourly := rollup[held.Key]
		if !hourly {
			group = held.Key
		}

		for _, flag := range held.FlagKeys() {
			ops = append(ops, Op{
				Kind:      OpHIncrBy,
				Key:       held.Key,
				Field:     flag,
				Increment: held.Counts[flag],
				Weight:    held.Counts[flag],
				Rollup:    group,
			})
		}

		ops = append(ops, Op{
			Kind:      OpExpireAt,
			Key:       held.Key,
			Timestamp: held.ExpireAt.Unix(),
		})
	}

	lastKey := keys.LastKey(name)
	members := make([]ZMember, 0, len(set.Last))

	for _, flag := range set.FlagKeys() {
		members = append(members, ZMember{Score: float64(set.Last[flag]), Member: flag})
	}

	ops = append(ops, Op{
		Kind:    OpZAddGT,
		Key:     lastKey,
		Members: members,
	})

	if horizon <= 0 {
		ops = append(ops, Op{Kind: OpPersist, Key: lastKey})
	} else {
		ops = append(ops,
			Op{
				Kind: OpZRemRangeByScore,
				Key:  lastKey,
				Min:  "-inf",
				Max:  "(" + strconv.FormatInt(cutoff, 10),
			},
			Op{
				Kind:      OpExpireAt,
				Key:       lastKey,
				Timestamp: set.LastExpireAt.Unix(),
			},
		)
	}

	if mark.use {
		ops = append(ops, Op{
			Kind:       OpSetEX,
			Key:        mark.key,
			Value:      mark.id,
			TTLSeconds: int64(markerTTL / time.Second),
		})
	}

	return ops
}

func (marker) without() marker { return marker{} }

// newMarker makes the marker of one transaction (chunk number idx of the flag set): a unique id, written to a key of
// its own, so that the answer of each chunk can be asked for alone. Chunk 0 keeps the key of an unchunked set.
func (e *Engine) newMarker(keys layout.Layout, name string, idx int, use bool) marker {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.instance == "" {
		e.instance = rand.Text()
	}

	e.markerSeq++
	id := e.instance + "-" + strconv.FormatUint(e.markerSeq, 10)
	instance := e.instance

	if idx > 0 {
		instance += "-" + strconv.Itoa(idx)
	}

	return marker{id: id, key: keys.MarkerKey(name, instance), use: use}
}

func (e *Engine) markersDue(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.markerDue(now)
}

func (e *Engine) markerDue(now time.Time) bool {
	if !e.markerRefused.Load() {
		return true
	}

	if now.Before(e.markerRetryAt) {
		return false
	}

	e.markerRetryAt = now.Add(markerRetryAfter)

	return true
}

func (e *Engine) noteMarker(ctx context.Context, command markerCommand, refused bool, now time.Time) {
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

func (a attempt) counts() int64 {
	var sum int64

	for rec := range a.records {
		sum += rec.Count
	}

	return sum
}

// nextAttempt is the first open attempt of the flag set, if any.
func (e *Engine) nextAttempt(name string) (attempt, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	held := e.markers[name]
	if len(held) == 0 {
		return attempt{}, false
	}

	return held[0], true
}

func (e *Engine) openMarker(name string, mark marker, carried []exporter.ExportableEvent, sent time.Time) {
	records := make(map[*exporter.UsageEvent]struct{}, len(carried))

	for _, event := range carried {
		if rec, ok := event.(*exporter.UsageEvent); ok {
			records[rec] = struct{}{}
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.markers == nil {
		e.markers = map[string][]attempt{}
	}

	e.markers[name] = append(e.markers[name], attempt{id: mark.id, key: mark.key, records: records, at: sent})
}

func (e *Engine) settleMarkers(done map[string]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name := range done {
		delete(e.markers, name)
	}
}

// closeAttempt removes the first open attempt of the flag set.
func (e *Engine) closeAttempt(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if held := e.markers[name]; len(held) > 1 {
		// the closed attempt keeps its records (UsageEvent pointers) alive while the backing array does
		held[0] = attempt{}
		e.markers[name] = held[1:]

		return
	}

	delete(e.markers, name)
}

// resolve asks the store for the marker of the first open attempt and closes that attempt: delivered is true when the
// marker holds its id (the transaction was applied); unknown is true when it does not and the marker may have expired.
func (e *Engine) resolve(
	ctx context.Context, cfg *Config, client Client, name string, prior attempt, now time.Time,
) (bool, bool, error) {
	held, found, err := client.Get(ctx, prior.key)
	if err != nil {
		if code, ok := replyCodeOf(err); ok && code == codeNoPerm {
			e.noteMarker(ctx, markerGet, true, now)
			e.mu.Lock()
			delete(e.markers, name)
			e.mu.Unlock()

			return false, false, nil
		}

		return false, false, fmt.Errorf(
			"%w: the outcome of the last attempt is unknown: %w", cfg.ErrBatch, replyOnly(cfg, err),
		)
	}

	if !found {
		held = ""
	}

	e.noteMarker(ctx, markerGet, false, now)
	e.closeAttempt(name)

	if held == prior.id {
		return true, false, nil
	}

	return false, clockNow(cfg.Now).Sub(prior.at) > markerSafeAge, nil
}
