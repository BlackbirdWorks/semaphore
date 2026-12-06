package valkey

import (
	"context"
	"fmt"
	"strconv"

	"github.com/valkey-io/valkey-go"
)

const (
	// fieldChunk is the number of fields of one HMGET.
	fieldChunk = 1000
	// scanCount is the COUNT hint of HSCAN and ZSCAN.
	scanCount = 1000
	// scanWindow is the number of buckets scanned together.
	scanWindow = 32
)

// hmget reads the named flags of each bucket in one pipeline. The result holds one map for each key, with the
// flags that have a count.
func (r *Store) hmget(ctx context.Context, keys, flags []string) ([]map[string]int64, error) {
	size := (len(flags)/fieldChunk + 1) * len(keys)
	cmds := make([]valkey.Completed, 0, size)
	owner := make([]int, 0, size)

	for i, key := range keys {
		for from := 0; from < len(flags); from += fieldChunk {
			chunk := flags[from:min(from+fieldChunk, len(flags))]
			cmds = append(cmds, r.client.B().Hmget().Key(key).Field(chunk...).Build())
			owner = append(owner, i)
		}
	}

	out := make([]map[string]int64, len(keys))
	for i := range out {
		out[i] = map[string]int64{}
	}

	offsets := make([]int, len(keys))

	for seq, res := range r.client.DoMulti(ctx, cmds...) {
		arr, err := res.ToArray()
		if err != nil {
			return nil, fmt.Errorf("usage valkey adapter: counts: %w", err)
		}

		i := owner[seq]
		base := offsets[i]
		offsets[i] += len(arr)

		for pos, msg := range arr {
			if msg.IsNil() {
				continue
			}

			count, convErr := messageInt(msg)
			if convErr != nil {
				return nil, convErr
			}

			out[i][flags[base+pos]] = count
		}
	}

	return out, nil
}

func messageInt(msg valkey.ValkeyMessage) (int64, error) {
	text, err := msg.ToString()
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrUnexpectedReply, err)
	}

	count, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: count %q", ErrUnexpectedReply, text)
	}

	return count, nil
}

// scanAll reads every flag of the buckets with HSCAN, scanWindow buckets at a time, and calls visit with the complete
// map of a bucket as soon as its scan ends. A field seen twice by the scan counts once.
func (r *Store) scanAll(ctx context.Context, keys []string, visit func(i int, counts map[string]int64)) error {
	for from := 0; from < len(keys); from += scanWindow {
		window := keys[from:min(from+scanWindow, len(keys))]

		err := r.scanWindow(ctx, window, func(i int, counts map[string]int64) { visit(from+i, counts) })
		if err != nil {
			return err
		}
	}

	return nil
}

func (r *Store) scanWindow(ctx context.Context, keys []string, visit func(i int, counts map[string]int64)) error {
	cursors := make([]uint64, len(keys))
	held := make([]map[string]int64, len(keys))
	active := make([]int, len(keys))

	for i := range keys {
		held[i] = map[string]int64{}
		active[i] = i
	}

	for len(active) > 0 {
		cmds := make([]valkey.Completed, len(active))
		for n, i := range active {
			cmds[n] = r.client.B().Hscan().Key(keys[i]).Cursor(cursors[i]).Count(scanCount).Build()
		}

		var next []int

		for n, res := range r.client.DoMulti(ctx, cmds...) {
			i := active[n]

			entry, err := res.AsScanEntry()
			if err != nil {
				return fmt.Errorf("usage valkey adapter: counts scan: %w", err)
			}

			err = mergePairs(held[i], entry.Elements)
			if err != nil {
				return err
			}

			cursors[i] = entry.Cursor
			if entry.Cursor == 0 {
				visit(i, held[i])
				held[i] = nil

				continue
			}

			next = append(next, i)
		}

		active = next
	}

	return nil
}

// mergePairs stores flag, count pairs; a pair seen again replaces the earlier one.
func mergePairs(into map[string]int64, elems []string) error {
	if len(elems)%2 != 0 {
		return fmt.Errorf("%w: odd scan reply", ErrUnexpectedReply)
	}

	for i := 0; i < len(elems); i += 2 {
		count, err := strconv.ParseInt(elems[i+1], 10, 64)
		if err != nil {
			return fmt.Errorf("%w: count %q", ErrUnexpectedReply, elems[i+1])
		}

		into[elems[i]] = count
	}

	return nil
}
