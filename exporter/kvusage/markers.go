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
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
)

const (
	markerTTL        = 2 * time.Hour
	markerSlack      = 10 * time.Minute
	markerSafeAge    = markerTTL - markerSlack
	markerRetryAfter = 10 * time.Minute
)

func buildOps(
	horizon time.Duration, keys layout.Layout, name string, set *usagefold.Set, now time.Time, mark marker,
) []Op {
	var ops []Op

	cutoff := usagefold.Cutoff(now, horizon)

	for _, held := range set.KeyedBuckets(keys, name) {
		for _, flag := range held.FlagKeys() {
			ops = append(ops, Op{
				Kind:      OpHIncrBy,
				Key:       held.Key,
				Field:     flag,
				Increment: held.Counts[flag],
				Weight:    held.Counts[flag],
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

type marker struct {
	id  string
	key string
	use bool
}

func (marker) without() marker { return marker{} }

func (e *Engine) newMarker(keys layout.Layout, name string, now time.Time) marker {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.instance == "" {
		e.instance = rand.Text()
	}

	e.markerSeq++
	id := e.instance + "-" + strconv.FormatUint(e.markerSeq, 10)

	return marker{id: id, key: keys.MarkerKey(name, e.instance), use: e.markerDue(now)}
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

type markerCommand int

const (
	markerSet markerCommand = iota
	markerGet
)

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

type attempt struct {
	records map[*exporter.UsageEvent]struct{}
	at      time.Time
	id      string
}

func (a attempt) counts() int64 {
	var sum int64

	for rec := range a.records {
		sum += rec.Count
	}

	return sum
}

func (e *Engine) attemptOf(name string) (attempt, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	held, open := e.markers[name]

	return held, open
}

func (e *Engine) openMarker(name, id string, carried []exporter.ExportableEvent, sent time.Time) {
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

func (e *Engine) settleMarkers(done map[string]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for name := range done {
		delete(e.markers, name)
	}
}

func (e *Engine) resolve(
	ctx context.Context, cfg *Config, client Client, keys layout.Layout, name string, now time.Time,
) (bool, bool, error) {
	e.mu.Lock()
	prior, open := e.markers[name]
	instance := e.instance
	e.mu.Unlock()

	if !open {
		return false, false, nil
	}

	held, found, err := client.Get(ctx, keys.MarkerKey(name, instance))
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

	e.mu.Lock()
	delete(e.markers, name)
	e.mu.Unlock()

	if held == prior.id {
		return true, false, nil
	}

	return false, clockNow(cfg.Now).Sub(prior.at) > markerSafeAge, nil
}
