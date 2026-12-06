package relaycore

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const (
	maxLoggedUnknownFields = 10
)

type unknownSnapshot struct {
	fields []string
	count  int
}

type unknownTracker struct {
	last map[string]unknownSnapshot
	mu   sync.Mutex
}

func (c *Core) noteUnknownFields(ctx context.Context, res *flagruntime.RoundResult) {
	if !res.ContentApplied {
		return
	}

	c.reportUnknownFields(ctx)
}

// reportUnknownFields tells the unknown fields of the applied runtime, against a complete read only.
func (c *Core) reportUnknownFields(ctx context.Context) {
	if !c.readComplete(c.holder.Load()) {
		return
	}

	counts := map[string]int{}
	paths := map[string][]string{}

	current := c.holder.Load()
	for _, name := range slices.Sorted(maps.Keys(current.Status.Objects)) {
		obj := current.Status.Objects[name]
		if obj.UnknownFields == 0 {
			continue
		}

		counts[obj.Kind] += obj.UnknownFields
		for _, field := range obj.UnknownFieldPaths {
			if len(paths[obj.Kind]) >= maxLoggedUnknownFields {
				break
			}

			paths[obj.Kind] = append(paths[obj.Kind], obj.Name+"/"+field)
		}
	}

	kinds := []string{flagspec.KindFlags, flagspec.KindSegments}
	for _, kind := range kinds {
		c.logUnknownFieldsKind(ctx, kind, counts[kind], paths[kind])
	}
}

func (c *Core) logUnknownFieldsKind(ctx context.Context, kind string, count int, fields []string) {
	c.unknownFields.mu.Lock()
	if c.unknownFields.last == nil {
		c.unknownFields.last = map[string]unknownSnapshot{}
	}

	prev := c.unknownFields.last[kind]

	same := prev.count == count && slices.Equal(prev.fields, fields)
	if !same {
		c.unknownFields.last[kind] = unknownSnapshot{fields: slices.Clone(fields), count: count}
	}

	c.unknownFields.mu.Unlock()

	if same {
		return
	}

	if count > 0 {
		c.log.LogAttrs(ctx, slog.LevelWarn, "unknown fields in flag files and segments files",
			slog.String("kind", kind), slog.Int("count", count), slog.Any("fields", fields))

		return
	}

	c.log.LogAttrs(ctx, slog.LevelInfo, "unknown fields cleared in flag files and segments files",
		slog.String("kind", kind))
}
