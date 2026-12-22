package valkeystore

import (
	"context"
	"fmt"
	"strconv"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var _ kvstore.Commands = commands{}

// commands are the reads of the shared store in the dialect of the valkey-go client.
type commands struct {
	client valkey.Client
}

// reduce turns the error of a command into a class, see [kvstore.Reduce].
func reduce(ctx context.Context, err error) error {
	if valkey.IsParseErr(err) || valkeyerr.IsNil(err) {
		return fmt.Errorf("%w: unreadable reply", store.ErrUnexpectedReply)
	}

	reply, replied := valkeyerr.Reply(err)
	if !replied {
		return fmt.Errorf("valkey command: %w", kvstore.Reduce(ctx, err, false, ""))
	}

	return fmt.Errorf("valkey command: %w", kvstore.Reduce(ctx, err, true, reply.Error()))
}

// HMGet reads the named flags of each bucket in one pipeline.
func (c commands) HMGet(ctx context.Context, keys, flags []string) ([]map[string]int64, error) {
	size := (len(flags)/kvstore.FieldChunk + 1) * len(keys)
	cmds := make([]valkey.Completed, 0, size)
	owner := make([]int, 0, size)
	chunkLens := make([]int, 0, size)

	for i, key := range keys {
		for from := 0; from < len(flags); from += kvstore.FieldChunk {
			chunk := flags[from:min(from+kvstore.FieldChunk, len(flags))]
			cmds = append(cmds, c.client.B().Hmget().Key(key).Field(chunk...).Build())
			owner = append(owner, i)
			chunkLens = append(chunkLens, len(chunk))
		}
	}

	out := make([]map[string]int64, len(keys))
	for i := range out {
		out[i] = map[string]int64{}
	}

	offsets := make([]int, len(keys))

	for seq, res := range c.client.DoMulti(ctx, cmds...) {
		arr, err := res.ToArray()
		if err != nil {
			return nil, reduce(ctx, err)
		}

		if len(arr) != chunkLens[seq] {
			return nil, fmt.Errorf("%w: HMGET returned %d items for %d fields",
				store.ErrUnexpectedReply, len(arr), chunkLens[seq])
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
		return 0, fmt.Errorf("%w: %w", store.ErrUnexpectedReply, err)
	}

	count, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: count %q", store.ErrUnexpectedReply, text)
	}

	return count, nil
}

// HScanWindow reads every flag of the buckets with HSCAN and calls visit with the complete map of a bucket as soon as
// its scan ends.
func (c commands) HScanWindow(ctx context.Context, keys []string, visit func(i int, counts map[string]int64)) error {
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
			cmds[n] = c.client.B().Hscan().Key(keys[i]).Cursor(cursors[i]).Count(kvstore.ScanCount).Build()
		}

		var next []int

		for n, res := range c.client.DoMulti(ctx, cmds...) {
			i := active[n]

			entry, err := res.AsScanEntry()
			if err != nil {
				return reduce(ctx, err)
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
		return fmt.Errorf("%w: odd scan reply", store.ErrUnexpectedReply)
	}

	for i := 0; i < len(elems); i += 2 {
		count, err := strconv.ParseInt(elems[i+1], 10, 64)
		if err != nil {
			return fmt.Errorf("%w: count %q", store.ErrUnexpectedReply, elems[i+1])
		}

		into[elems[i]] = count
	}

	return nil
}

// ZMScore reads the scores of the members in chunks, in one pipeline.
func (c commands) ZMScore(ctx context.Context, key string, members []string, visit func(string, int64)) error {
	cmds := make([]valkey.Completed, 0, len(members)/kvstore.FieldChunk+1)

	chunkLens := make([]int, 0, len(members)/kvstore.FieldChunk+1)

	for from := 0; from < len(members); from += kvstore.FieldChunk {
		chunk := members[from:min(from+kvstore.FieldChunk, len(members))]
		cmds = append(cmds, c.client.B().Zmscore().Key(key).Member(chunk...).Build())
		chunkLens = append(chunkLens, len(chunk))
	}

	offset := 0

	for seq, res := range c.client.DoMulti(ctx, cmds...) {
		arr, err := res.ToArray()
		if err != nil {
			return reduce(ctx, err)
		}

		if len(arr) != chunkLens[seq] {
			return fmt.Errorf("%w: ZMSCORE returned %d items for %d members",
				store.ErrUnexpectedReply, len(arr), chunkLens[seq])
		}

		for pos, msg := range arr {
			if msg.IsNil() {
				continue
			}

			score, convErr := msg.AsFloat64()
			if convErr != nil {
				return fmt.Errorf("%w: %w", store.ErrUnexpectedReply, convErr)
			}

			visit(members[offset+pos], int64(score))
		}

		offset += len(arr)
	}

	return nil
}

// ZScanAll reads the whole sorted set page by page.
func (c commands) ZScanAll(ctx context.Context, key string, visit func(string, int64)) error {
	var cursor uint64

	for {
		cmd := c.client.B().Zscan().Key(key).Cursor(cursor).Count(kvstore.ScanCount).Build()

		entry, err := c.client.Do(ctx, cmd).AsScanEntry()
		if err != nil {
			return reduce(ctx, err)
		}

		if len(entry.Elements)%2 != 0 {
			return fmt.Errorf("%w: odd scan reply", store.ErrUnexpectedReply)
		}

		for i := 0; i < len(entry.Elements); i += 2 {
			score, convErr := strconv.ParseFloat(entry.Elements[i+1], 64)
			if convErr != nil {
				return fmt.Errorf("%w: score %q", store.ErrUnexpectedReply, entry.Elements[i+1])
			}

			visit(entry.Elements[i], int64(score))
		}

		cursor = entry.Cursor
		if cursor == 0 {
			return nil
		}
	}
}

// ZRangeByScore reads the first want entries below end.
func (c commands) ZRangeByScore(ctx context.Context, key string, end int64, want int) ([]kvstore.Member, error) {
	cmd := c.client.B().Zrangebyscore().Key(key).Min("-inf").Max("("+strconv.FormatInt(end, 10)).
		Withscores().Limit(0, int64(want)).Build()

	scores, err := c.client.Do(ctx, cmd).AsZScores()
	if err != nil {
		return nil, reduce(ctx, err)
	}

	return members(scores), nil
}

func members(scores []valkey.ZScore) []kvstore.Member {
	out := make([]kvstore.Member, len(scores))
	for i, entry := range scores {
		out[i] = kvstore.Member{Name: entry.Member, Score: int64(entry.Score)}
	}

	return out
}

// ZProbe asks ZSCORE, ZRANK and two ZCOUNTs in one pipeline.
func (c commands) ZProbe(ctx context.Context, key, member string, score int64) (kvstore.Probe, error) {
	text := strconv.FormatInt(score, 10)
	b := c.client.B()
	res := c.client.DoMulti(ctx,
		b.Zscore().Key(key).Member(member).Build(),
		b.Zrank().Key(key).Member(member).Build(),
		b.Zcount().Key(key).Min("-inf").Max("("+text).Build(),
		b.Zcount().Key(key).Min(text).Max(text).Build(),
	)

	var out kvstore.Probe

	held, err := res[0].ToMessage()
	if err != nil && !valkeyerr.IsNil(err) {
		return out, reduce(ctx, err)
	}

	if err == nil && !held.IsNil() {
		current, scoreErr := held.AsFloat64()
		if scoreErr != nil {
			return out, fmt.Errorf("%w: %w", store.ErrUnexpectedReply, scoreErr)
		}

		out.Held, out.Score = true, int64(current)

		if out.Score == score {
			err = readRank(ctx, &out, res[1])
			if err != nil {
				return out, err
			}
		}
	}

	out.Below, err = res[2].AsInt64()
	if err != nil {
		return out, reduce(ctx, err)
	}

	out.Ties, err = res[3].AsInt64()
	if err != nil {
		return out, reduce(ctx, err)
	}

	return out, nil
}

// readRank reads the ZRANK of the probe. A nil is a member that a prune removed between ZSCORE and ZRANK: it is gone.
func readRank(ctx context.Context, out *kvstore.Probe, reply valkey.ValkeyResult) error {
	rank, err := reply.AsInt64()
	if valkeyerr.IsNil(err) {
		out.Held, out.Score = false, 0

		return nil
	}

	if err != nil {
		return reduce(ctx, err)
	}

	out.Rank = rank

	return nil
}

// ZRange reads the entries of the ranks first to last (both included).
func (c commands) ZRange(ctx context.Context, key string, first, last int64) ([]kvstore.Member, error) {
	cmd := c.client.B().Zrange().Key(key).Start(strconv.FormatInt(first, 10)).Stop(strconv.FormatInt(last, 10)).
		Withscores().Build()

	scores, err := c.client.Do(ctx, cmd).AsZScores()
	if err != nil {
		return nil, reduce(ctx, err)
	}

	return members(scores), nil
}
