package valkey

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
)

// zmscore reads the scores of the flags in chunks, in one pipeline, and calls visit for each flag that has one.
func (r *Store) zmscore(ctx context.Context, key string, flags []string, visit func(string, time.Time)) error {
	cmds := make([]valkey.Completed, 0, len(flags)/fieldChunk+1)

	for from := 0; from < len(flags); from += fieldChunk {
		chunk := flags[from:min(from+fieldChunk, len(flags))]
		cmds = append(cmds, r.client.B().Zmscore().Key(key).Member(chunk...).Build())
	}

	offset := 0

	for _, res := range r.client.DoMulti(ctx, cmds...) {
		arr, err := res.ToArray()
		if err != nil {
			return fmt.Errorf("usage valkey adapter: last used: %w", err)
		}

		for pos, msg := range arr {
			if msg.IsNil() {
				continue
			}

			score, convErr := msg.AsFloat64()
			if convErr != nil {
				return fmt.Errorf("%w: %w", ErrUnexpectedReply, convErr)
			}

			visit(flags[offset+pos], time.Unix(int64(score), 0).UTC())
		}

		offset += len(arr)
	}

	return nil
}

// zscanAll reads the whole sorted set page by page into out.
func (r *Store) zscanAll(ctx context.Context, key string, out map[string]time.Time) error {
	var cursor uint64

	for {
		cmd := r.client.B().Zscan().Key(key).Cursor(cursor).Count(scanCount).Build()

		entry, err := r.client.Do(ctx, cmd).AsScanEntry()
		if err != nil {
			return fmt.Errorf("usage valkey adapter: last used scan: %w", err)
		}

		if len(entry.Elements)%2 != 0 {
			return fmt.Errorf("%w: odd scan reply", ErrUnexpectedReply)
		}

		for i := 0; i < len(entry.Elements); i += 2 {
			score, convErr := strconv.ParseFloat(entry.Elements[i+1], 64)
			if convErr != nil {
				return fmt.Errorf("%w: score %q", ErrUnexpectedReply, entry.Elements[i+1])
			}

			out[entry.Elements[i]] = time.Unix(int64(score), 0).UTC()
		}

		cursor = entry.Cursor
		if cursor == 0 {
			return nil
		}
	}
}
