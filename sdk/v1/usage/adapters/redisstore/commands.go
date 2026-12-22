package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/kvstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// zmscoreHead is the number of words of a ZMSCORE before its members: the command and the key.
const zmscoreHead = 2

// commands are the reads of the shared store in the dialect of the go-redis client.
type commands struct {
	client redis.UniversalClient
}

var _ kvstore.Commands = commands{}

// reduce turns the error of a command into a class, see [kvstore.Reduce].
func reduce(ctx context.Context, err error) error {
	if errors.Is(err, redis.Nil) {
		// a nil where the command cannot answer one (the Valkey adapter says the same)
		return fmt.Errorf("%w: unreadable reply", store.ErrUnexpectedReply)
	}

	reply, replied := errors.AsType[redis.Error](err)
	if !replied {
		return fmt.Errorf("redis command: %w", kvstore.Reduce(ctx, err, false, ""))
	}

	return fmt.Errorf("redis command: %w", kvstore.Reduce(ctx, err, true, reply.Error()))
}

// HMGet reads the named flags of each bucket in one pipeline.
func (c commands) HMGet(ctx context.Context, keys, flags []string) ([]map[string]int64, error) {
	pipe := c.client.Pipeline()
	cmds := make([]*redis.SliceCmd, 0, (len(flags)/kvstore.FieldChunk+1)*len(keys))
	owner := make([]int, 0, cap(cmds))
	chunkLens := make([]int, 0, cap(cmds))

	for i, key := range keys {
		for from := 0; from < len(flags); from += kvstore.FieldChunk {
			chunk := flags[from:min(from+kvstore.FieldChunk, len(flags))]
			cmds = append(cmds, pipe.HMGet(ctx, key, chunk...))
			owner = append(owner, i)
			chunkLens = append(chunkLens, len(chunk))
		}
	}

	out := make([]map[string]int64, len(keys))
	for i := range out {
		out[i] = map[string]int64{}
	}

	err := exec(ctx, pipe)
	if err != nil {
		return nil, err
	}

	offsets := make([]int, len(keys))

	for seq, cmd := range cmds {
		arr, cmdErr := cmd.Result()
		if cmdErr != nil {
			return nil, reduce(ctx, cmdErr)
		}

		if len(arr) != chunkLens[seq] {
			return nil, fmt.Errorf("%w: HMGET returned %d items for %d fields",
				store.ErrUnexpectedReply, len(arr), chunkLens[seq])
		}

		i := owner[seq]
		base := offsets[i]
		offsets[i] += len(arr)

		for pos, item := range arr {
			if item == nil {
				continue
			}

			count, convErr := countOf(item)
			if convErr != nil {
				return nil, convErr
			}

			out[i][flags[base+pos]] = count
		}
	}

	return out, nil
}

// exec runs the pipeline. A command that the server answered with nil makes Exec return [redis.Nil]: the commands are
// read one by one, so only a failure of the connection (every command has it) or a reply error is an error here.
func exec(ctx context.Context, pipe redis.Pipeliner) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("run pipeline: %w", err)
	}

	_, err = pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return reduce(ctx, err)
	}

	return nil
}

func countOf(item any) (int64, error) {
	text, ok := item.(string)
	if !ok {
		return 0, fmt.Errorf("%w: count of type %T", store.ErrUnexpectedReply, item)
	}

	count, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: count %q", store.ErrUnexpectedReply, text)
	}

	return count, nil
}

// scoreOf reads a score that the server sent as a string (RESP2) or a double (RESP3).
func scoreOf(item any) (int64, error) {
	switch value := item.(type) {
	case float64:
		return int64(value), nil
	case string:
		score, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return 0, fmt.Errorf("%w: score %q", store.ErrUnexpectedReply, value)
		}

		return int64(score), nil
	default:
		return 0, fmt.Errorf("%w: score of type %T", store.ErrUnexpectedReply, item)
	}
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
		pipe := c.client.Pipeline()
		cmds := make([]*redis.ScanCmd, len(active))

		for n, i := range active {
			cmds[n] = pipe.HScan(ctx, keys[i], cursors[i], "", kvstore.ScanCount)
		}

		err := exec(ctx, pipe)
		if err != nil {
			return err
		}

		var next []int

		for n, cmd := range cmds {
			i := active[n]

			elems, cursor, cmdErr := cmd.Result()
			if cmdErr != nil {
				return reduce(ctx, cmdErr)
			}

			cmdErr = mergePairs(held[i], elems)
			if cmdErr != nil {
				return cmdErr
			}

			cursors[i] = cursor
			if cursor == 0 {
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

// ZMScore reads the scores of the members in chunks, in one pipeline. The generic command is used because the typed
// one cannot tell a missing member from a score of zero.
func (c commands) ZMScore(ctx context.Context, key string, members []string, visit func(string, int64)) error {
	pipe := c.client.Pipeline()
	cmds := make([]*redis.Cmd, 0, len(members)/kvstore.FieldChunk+1)
	chunkLens := make([]int, 0, cap(cmds))

	for from := 0; from < len(members); from += kvstore.FieldChunk {
		chunk := members[from:min(from+kvstore.FieldChunk, len(members))]

		args := make([]any, 0, len(chunk)+zmscoreHead)
		args = append(args, "zmscore", key)

		for _, member := range chunk {
			args = append(args, member)
		}

		cmds = append(cmds, pipe.Do(ctx, args...))
		chunkLens = append(chunkLens, len(chunk))
	}

	err := exec(ctx, pipe)
	if err != nil {
		return err
	}

	offset := 0

	for seq, cmd := range cmds {
		arr, cmdErr := cmd.Slice()
		if cmdErr != nil {
			return reduce(ctx, cmdErr)
		}

		if len(arr) != chunkLens[seq] {
			return fmt.Errorf("%w: ZMSCORE returned %d items for %d members",
				store.ErrUnexpectedReply, len(arr), chunkLens[seq])
		}

		for pos, item := range arr {
			if item == nil {
				continue
			}

			score, convErr := scoreOf(item)
			if convErr != nil {
				return convErr
			}

			visit(members[offset+pos], score)
		}

		offset += len(arr)
	}

	return nil
}

// ZScanAll reads the whole sorted set page by page.
func (c commands) ZScanAll(ctx context.Context, key string, visit func(string, int64)) error {
	var cursor uint64

	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("scan sorted set: %w", err)
		}

		elems, next, scanErr := c.client.ZScan(ctx, key, cursor, "", kvstore.ScanCount).Result()
		if scanErr != nil {
			return reduce(ctx, scanErr)
		}

		if len(elems)%2 != 0 {
			return fmt.Errorf("%w: odd scan reply", store.ErrUnexpectedReply)
		}

		for i := 0; i < len(elems); i += 2 {
			score, convErr := scoreOf(elems[i+1])
			if convErr != nil {
				return convErr
			}

			visit(elems[i], score)
		}

		cursor = next
		if cursor == 0 {
			return nil
		}
	}
}

// ZRangeByScore reads the first want entries below end.
func (c commands) ZRangeByScore(ctx context.Context, key string, end int64, want int) ([]kvstore.Member, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("range by score: %w", err)
	}

	scores, err := c.client.ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{
		Min: "-inf", Max: "(" + strconv.FormatInt(end, 10), Count: int64(want),
	}).Result()
	if err != nil {
		return nil, reduce(ctx, err)
	}

	return members(scores)
}

func members(scores []redis.Z) ([]kvstore.Member, error) {
	out := make([]kvstore.Member, len(scores))

	for i, entry := range scores {
		name, ok := entry.Member.(string)
		if !ok {
			return nil, fmt.Errorf("%w: member of type %T", store.ErrUnexpectedReply, entry.Member)
		}

		out[i] = kvstore.Member{Name: name, Score: int64(entry.Score)}
	}

	return out, nil
}

// ZProbe asks ZSCORE, ZRANK and two ZCOUNTs in one pipeline.
func (c commands) ZProbe(ctx context.Context, key, member string, score int64) (kvstore.Probe, error) {
	var out kvstore.Probe

	text := strconv.FormatInt(score, 10)
	pipe := c.client.Pipeline()
	held := pipe.ZScore(ctx, key, member)
	rank := pipe.ZRank(ctx, key, member)
	below := pipe.ZCount(ctx, key, "-inf", "("+text)
	ties := pipe.ZCount(ctx, key, text, text)

	err := exec(ctx, pipe)
	if err != nil {
		return out, err
	}

	current, err := held.Result()

	switch {
	case errors.Is(err, redis.Nil):
	case err != nil:
		return out, reduce(ctx, err)
	default:
		out.Held, out.Score = true, int64(current)

		if out.Score == score {
			out.Rank, err = rank.Result()

			if errors.Is(err, redis.Nil) { // pruned between ZSCORE and ZRANK: the member is gone
				out.Held, out.Score, err = false, 0, nil
			}

			if err != nil {
				return out, reduce(ctx, err)
			}
		}
	}

	out.Below, err = below.Result()
	if err != nil {
		return out, reduce(ctx, err)
	}

	out.Ties, err = ties.Result()
	if err != nil {
		return out, reduce(ctx, err)
	}

	return out, nil
}

// ZRange reads the entries of the ranks first to last (both included).
func (c commands) ZRange(ctx context.Context, key string, first, last int64) ([]kvstore.Member, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("range by rank: %w", err)
	}

	scores, err := c.client.ZRangeWithScores(ctx, key, first, last).Result()
	if err != nil {
		return nil, reduce(ctx, err)
	}

	return members(scores)
}
