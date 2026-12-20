package exporter_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

var errReorderingFirstCall = errors.New("the first export fails")

// keepingExporter keeps the very slice it is given, as an exporter may, and a copy of what the slice held then.
type keepingExporter struct {
	kept  [][]exporter.ExportableEvent
	saved [][]string
	mu    sync.Mutex
}

// reorderingExporter reverses the slice it is given in place, keeps it, and fails its first call.
type reorderingExporter struct {
	kept   [][]exporter.ExportableEvent
	seen   [][]string
	mu     sync.Mutex
	failed bool
}

// managerConfig is the config of an exporter that flushes at the threshold and never by its ticker.
func managerConfig(exp exporter.Exporter, threshold int64) exporter.Config {
	return exporter.Config{
		Exporter:         exp,
		FlushInterval:    time.Hour,
		MaxEventInMemory: threshold,
		Now:              nil,
		MaxQueuedEvents:  0,
		MaxBytes:         0,
		MaxFlushBackoff:  0,
		RetryMaxElapsed:  0,
	}
}

// eventOf is a feature event of the user with the key.
func eventOf(user, key string) *exporter.FeatureEvent {
	event := benchEvent()
	event.UserKey = user
	event.Key = key

	return event
}

func (*keepingExporter) IsBulk() bool { return true }

func (k *keepingExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	k.mu.Lock()
	defer k.mu.Unlock()

	ids := make([]string, len(events))
	for i, event := range events {
		ids[i] = event.GetUserKey() + "/" + event.GetKey()
	}

	k.kept = append(k.kept, events)
	k.saved = append(k.saved, ids)

	return nil
}

// TestManager_AddEvent_keepsEveryEvent: events added from several goroutines while flushes run are all exported,
// once each and in the order of their producer, and a slice that an exporter kept does not change afterwards.
func TestManager_AddEvent_keepsEveryEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		producers int
		perEach   int
		threshold int64
	}{
		{name: "one event", producers: 1, perEach: 1, threshold: 1},
		{name: "one producer, a flush every event", producers: 1, perEach: 50, threshold: 1},
		{name: "many producers, small batches", producers: 8, perEach: 200, threshold: 7},
		{name: "many producers, one batch at the end", producers: 4, perEach: 100, threshold: 1 << 30},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &keepingExporter{}
			mgr := exporter.NewManager[exporter.ExportableEvent](
				[]exporter.Config{managerConfig(exp, tt.threshold)}, time.Hour, nil)

			var wg sync.WaitGroup

			for producer := range tt.producers {
				wg.Go(func() {
					for seq := range tt.perEach {
						mgr.AddEvent(eventOf("p"+strconv.Itoa(producer), strconv.Itoa(seq)))
					}
				})
			}

			wg.Wait()
			require.NoError(t, mgr.Stop(context.Background()))

			exp.mu.Lock()
			defer exp.mu.Unlock()

			var got []string

			for i, batch := range exp.kept {
				now := make([]string, len(batch))
				for j, event := range batch {
					now[j] = event.GetUserKey() + "/" + event.GetKey()
				}

				assert.Equal(t, exp.saved[i], now, "the batch %d changed after the export", i)

				got = append(got, exp.saved[i]...)
			}

			require.Len(t, got, tt.producers*tt.perEach)

			seen := map[string]struct{}{}
			next := map[string]int{}

			for _, id := range got {
				assert.NotContains(t, seen, id, "an event exported twice")
				seen[id] = struct{}{}

				user, key, _ := strings.Cut(id, "/")
				seq, err := strconv.Atoi(key)
				require.NoError(t, err)
				assert.Equal(t, next[user], seq, "the events of %s are out of order", user)
				next[user] = seq + 1
			}
		})
	}
}

func (*reorderingExporter) IsBulk() bool { return true }

func (r *reorderingExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.seen = append(r.seen, keysOf(events))
	r.kept = append(r.kept, events)

	slices.Reverse(events)

	if !r.failed {
		r.failed = true

		return errReorderingFirstCall
	}

	return nil
}

func keysOf(events []exporter.ExportableEvent) []string {
	keys := make([]string, len(events))
	for i, event := range events {
		keys[i] = event.GetKey()
	}

	return keys
}

// TestManager_Export_mayReorderItsBatch: an exporter that reorders and keeps the slice it is given changes nothing for
// the store: the failed batch is sent again whole and in its first order together with the events added since, and
// what the exporter kept is only its own slice.
func TestManager_Export_mayReorderItsBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		add       []string
		wantSeen  [][]string
		wantKept1 []string
	}{
		{
			name:      "failed batch retried with the later events",
			add:       []string{"a", "b", "c", "d", "e", "f", "g"},
			wantSeen:  [][]string{{"a", "b", "c"}, {"a", "b", "c", "d", "e", "f", "g"}},
			wantKept1: []string{"c", "b", "a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &reorderingExporter{}
			mgr := exporter.NewManager[exporter.ExportableEvent](
				[]exporter.Config{managerConfig(exp, 3)}, time.Hour, nil)

			for _, key := range tt.add {
				mgr.AddEvent(eventOf("u", key))
			}

			require.NoError(t, mgr.Stop(context.Background()))

			exp.mu.Lock()
			defer exp.mu.Unlock()

			assert.Equal(t, tt.wantSeen, exp.seen)
			require.NotEmpty(t, exp.kept)
			assert.Equal(t, tt.wantKept1, keysOf(exp.kept[0]))
		})
	}
}
