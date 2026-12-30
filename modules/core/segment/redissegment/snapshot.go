package redissegment

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

var (
	_ segment.SnapshotSource = (*Provider)(nil)
	_ segment.Versioner      = (*Provider)(nil)
)

// primaryOf returns the client that serves the key of a snapshot read. A cluster client may route a read to a replica
// (RouteRandomly, RouteByLatency, ReadOnly), and a scan cursor belongs to one node, so every read of a snapshot goes to
// the primary of the slot of its key.
//
// A pinned read does not follow MOVED or ASK: during a slot migration a refresh can fail, the holder keeps the last
// known good set, and the next poll succeeds.
func (p *Provider) primaryOf(ctx context.Context, key string) (*redis.Client, error) {
	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	node, err := p.primaries.MasterForKey(callCtx, key)
	if err != nil {
		p.recordError(ctx, callCtx, err)

		return nil, fmt.Errorf("redis segment: finding the primary of a key: %w", err)
	}

	return node, nil
}

// readerOf returns what the single read of a key goes out on: the primary of its slot, or the client of a deployment
// that is no cluster.
//
//nolint:ireturn // the Client interface is what the provider sends its commands through
func (p *Provider) readerOf(ctx context.Context, key string) (Client, error) {
	if p.primaries == nil {
		return p.client, nil
	}

	node, err := p.primaryOf(ctx, key)
	if err != nil {
		return nil, err
	}

	return node, nil
}

// scanConnOf returns the one connection that all pages of a scan of key go out on, and what gives it back: a cursor
// only means something to the server that returned it. It is a connection of the node of the key, which follows no
// redirect and reports a lost connection instead of going on with another one. The node is Options.Node, or the client
// itself when it is a node client; any other client is used as it is.
//
//nolint:ireturn // the Client interface is what the provider sends its commands through
func (p *Provider) scanConnOf(ctx context.Context, key string) (Client, func(), error) {
	node := p.node
	if node == nil {
		if client, ok := p.client.(*redis.Client); ok {
			node = client // a node client that the caller passed without naming it
		}
	}

	if p.primaries != nil {
		primary, err := p.primaryOf(ctx, key)
		if err != nil {
			return nil, nil, err
		}

		node = primary
	}

	if node == nil {
		return p.client, func() {}, nil
	}

	conn := node.Conn()

	//nolint:errcheck // best-effort close during teardown or error rollback
	return conn, func() { _ = conn.Close() }, nil
}

// recordError gives the outcome of a failed snapshot call to the health of the provider, with the class of a lookup.
func (p *Provider) recordError(ctx, callCtx context.Context, err error) {
	res := result{closed: p.closed.Load()}

	p.record(res.classify(ctx, callCtx, err))
}

// run sends one command in its own pipeline on the client, under the timeout of the provider, and returns its
// command. The caller holds an admission (see Version and Members). A reply of nil is the error redis.Nil of the
// command, and counts as a call that worked.
func (p *Provider) run(ctx context.Context, client Client, args ...any) (*redis.Cmd, error) {
	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	pipe := client.Pipeline()
	cmd := pipe.Do(callCtx, args...)

	_, execErr := pipe.Exec(callCtx)

	err := cmd.Err()
	if err == nil && execErr != nil && !errors.Is(execErr, redis.Nil) {
		err = execErr
	}

	if err != nil && !errors.Is(err, redis.Nil) {
		p.recordError(ctx, callCtx, err)

		if isWrongType(err) {
			// the store answered about this set: the key does not hold a set. A consumer tells that from a store that fails.
			return cmd, fmt.Errorf("%w: redis segment: %w", ErrServer, err)
		}

		return cmd, fmt.Errorf("redis segment: %w", err)
	}

	p.record(ClassNone)

	if err != nil {
		return cmd, fmt.Errorf("redis segment: %w", err)
	}

	return cmd, nil
}

func (p *Provider) segmentConfigOf(name string) (*segmentConfig, error) {
	cfg, ok := p.segs[name]
	if !ok {
		return nil, fmt.Errorf("redis segment: %q is not configured: %w", name, segment.ErrSegmentMissing)
	}

	return cfg, nil
}

// Version implements [segment.Versioner]: the value of the version key of the segment (GET), read from the primary of
// its slot and prefixed with "v:". A version key that does not exist is [segment.AbsentVersion], which no stored value
// can be equal to. A segment with no version key has no version: the error wraps [segment.ErrNoVersion].
func (p *Provider) Version(ctx context.Context, name string) (string, error) {
	// the closed check comes before any call to the store, including the search for the primary
	if !p.admit() {
		return "", ErrClosed
	}
	defer p.inflight.Done()

	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return "", err
	}

	if cfg.versionKey == "" {
		return "", fmt.Errorf("%w: %q", ErrNoVersionKey, name)
	}

	node, err := p.readerOf(ctx, cfg.versionKey)
	if err != nil {
		return "", err
	}

	cmd, err := p.run(ctx, node, redisproto.CommandGet, cfg.versionKey)
	if errors.Is(err, redis.Nil) {
		return segment.AbsentVersion, nil
	}

	if err != nil {
		return "", err
	}

	token, err := cmd.Text()
	if err != nil {
		p.record(ClassProtocol)

		return "", fmt.Errorf("%w: version of %q: %w", ErrProtocol, name, err)
	}

	return redisproto.VersionPrefix + token, nil
}

// Members implements [segment.SnapshotSource] for the set layout: SSCAN pages of ScanCount members, all of them read
// from the primary of the slot of the set on one connection (a cursor belongs to one server), streamed as they arrive.
// A redirect (MOVED or ASK), or any failure after the first page, ends the stream with an error that wraps
// [segment.ErrScanInterrupted]: the caller throws away what it read and reads again, see [segment.ReadScan]. SSCAN may
// repeat a member, which the consumer's set absorbs.
// An empty set does not exist in the store, so a segment with no member is
// reported as [segment.ErrSegmentMissing], whatever the MissingKey of the provider: what a missing segment means for
// the snapshot is the policy of the holder, not of the store. A reply that is not a well formed page (a cursor that is
// not a number, members that are not strings, a cursor that comes back, too many pages) is an error that wraps
// [ErrProtocol], never the end of the scan.
//
// The keys layout is refused with [ErrSnapshotLayout]: its members are separate keys, so the only way to list them is
// SCAN with a MATCH over the whole keyspace of every node, which reads every key of the database, not only the
// segment, and on a cluster reaches only one node. That is too slow and not safe for a periodic pull.
func (p *Provider) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		// one admission for the whole stream: Shutdown waits for it, and a closed provider answers before any call
		if !p.admit() {
			yield("", ErrClosed)

			return
		}
		defer p.inflight.Done()

		cfg, err := p.segmentConfigOf(name)
		if err != nil {
			yield("", err)

			return
		}

		if cfg.layout != LayoutSet {
			yield("", fmt.Errorf("%w: %q", ErrSnapshotLayout, name))

			return
		}

		node, release, err := p.scanConnOf(ctx, cfg.key)
		if err != nil {
			yield("", err)

			return
		}

		defer release()

		seen, ok := p.scanSet(ctx, node, name, cfg.key, yield)
		if ok && !seen {
			yield("", fmt.Errorf("redis segment: %q: %w", name, segment.ErrSegmentMissing))
		}
	}
}

// scanSet yields the pages of one SSCAN from one node. It reports whether it saw a member, and false as the second
// value when it stopped on an error or because the consumer stopped.
func (p *Provider) scanSet(
	ctx context.Context, node Client, name, key string, yield func(string, error) bool,
) (bool, bool) {
	cursor, seen := "0", false

	for pages := 0; ; pages++ {
		if pages >= MaxScanPages {
			return seen, p.badPage(name, redisproto.ErrTooManyPages, yield)
		}

		cmd, err := p.run(ctx, node, redisproto.CommandSScan, key, cursor, "COUNT", ScanCount)
		if err != nil {
			if interrupted(ctx, pages, err) {
				err = fmt.Errorf("%w: %q: %w", segment.ErrScanInterrupted, name, err)
			}

			yield("", err)

			return seen, false
		}

		next, members, err := scanPage(cmd)
		if err != nil {
			return seen, p.badPage(name, err, yield)
		}

		for _, member := range members {
			seen = true

			if !yield(member, nil) {
				return seen, false
			}
		}

		if next == "0" {
			return seen, true
		}

		if next == cursor {
			return seen, p.badPage(name, redisproto.ErrCursorLoop, yield)
		}

		cursor = next
	}
}

// interrupted tells whether the failure of the page after pages others means that the scan has to start again: the
// store redirected it, or the connection that holds the cursor failed. A failure of the first page is otherwise an
// ordinary failure of the store, and a key of another kind, a closed provider and the end of the caller are never
// interruptions.
func interrupted(ctx context.Context, pages int, err error) bool {
	if ctx.Err() != nil || errors.Is(err, ErrClosed) || errors.Is(err, ErrServer) {
		return false
	}

	return pages > 0 || redis.HasErrorPrefix(err, "MOVED") || redis.HasErrorPrefix(err, "ASK")
}

// badPage reports a page that is not well formed to the health of the provider and to the consumer.
func (p *Provider) badPage(name string, cause error, yield func(string, error) bool) bool {
	p.record(ClassProtocol)
	yield("", fmt.Errorf("%w: %q: %w", ErrProtocol, name, cause))

	return false
}

// scanPage reads the reply of SSCAN strictly: a cursor that is a non-empty string of digits, and a list of strings.
func scanPage(cmd *redis.Cmd) (string, []string, error) {
	val, err := cmd.Slice()
	if err != nil {
		return "", nil, fmt.Errorf("reading the scan reply: %w", err)
	}

	if len(val) != redisproto.ScanReplyLen {
		return "", nil, redisproto.ErrScanShape
	}

	cursor, isText := val[0].(string)
	items, isList := val[1].([]any)

	if !isText || !isList {
		return "", nil, redisproto.ErrScanShape
	}

	_, parseErr := strconv.ParseUint(cursor, 10, 64)
	if parseErr != nil {
		return "", nil, redisproto.ErrScanCursor
	}

	members := make([]string, 0, len(items))

	for _, item := range items {
		member, ok := item.(string)
		if !ok {
			return "", nil, redisproto.ErrScanShape
		}

		members = append(members, member)
	}

	return cursor, members, nil
}

// isWrongType reports whether the store answered that the key holds another kind of value, see
// [redisproto.IsWrongTypeReply].
func isWrongType(err error) bool {
	reply, ok := errors.AsType[redis.Error](err)
	if !ok {
		return false
	}

	return redisproto.IsWrongTypeReply(reply.Error()) // the reply text, whatever was wrapped around it
}

// Capabilities states what the provider serves, for the check of a definition before any connection is opened: the
// lookup mode, the snapshot mode and the versions. The values are typed nil pointers and are only read for being set.
func Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  (*Provider)(nil),
		Source:    (*Provider)(nil),
		Versioner: (*Provider)(nil),
	}
}
