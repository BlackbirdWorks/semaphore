package valkeysegment

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strconv"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// The snapshot limits are the ones of package redisproto.
const (
	// ScanCount is the COUNT hint of each SSCAN page of [Provider.Members].
	ScanCount = redisproto.ScanCount
	// MaxScanPages is the most pages that one scan may take.
	MaxScanPages = redisproto.MaxScanPages
)

// commandSCard is the command of [Provider.Size]; it is not in package redisproto.
const commandSCard = "SCARD"

var (
	_ segment.SnapshotSource = (*Provider)(nil)
	_ segment.Versioner      = (*Provider)(nil)
	_ segment.Sizer          = (*Provider)(nil)
)

// sender is what a command goes out on: the client of the provider, or the one connection of a scan.
type sender interface {
	DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult
}

// pinned is the one connection of a scan. It is taken at the first page and not before: that page has then waited for
// a reconnect as any call does, see [Provider.heldContext].
type pinned struct {
	client  Client
	conn    valkey.DedicatedClient
	release func()
}

// isSnapshotCommand tells whether a command is one that only a snapshot read sends: SSCAN, SCARD and GET. [Dial] never
// lets the client send them to a replica, because a scan cursor belongs to one node and a version must come from the
// node that has the members.
func isSnapshotCommand(cmd valkey.Completed) bool { return isSnapshotWords(cmd.Commands()) }

// isSnapshotWords is isSnapshotCommand on the words of a command.
func isSnapshotWords(words []string) bool {
	return len(words) > 0 &&
		(words[0] == redisproto.CommandSScan || words[0] == redisproto.CommandGet || words[0] == commandSCard ||
			words[0] == redisproto.CommandHMGet)
}

// DoMulti implements sender.
func (c *pinned) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	if c.conn == nil {
		c.conn, c.release = c.client.Dedicate()
	}

	return c.conn.DoMulti(ctx, multi...)
}

// close gives the connection back, when one was taken.
func (c *pinned) close() {
	if c.release != nil {
		c.release()
	}
}

// run sends one command on the client of the provider under its timeout (a pinned read does not matter here: the
// client never sends GET or SCARD to a replica) and returns its result, see [Provider.runOn].
func (p *Provider) run(ctx context.Context, build func(valkey.Builder) valkey.Completed) (valkey.ValkeyResult, error) {
	return p.runOn(ctx, p.client, build)
}

// runOn sends one command on conn under the timeout of the provider and returns its result. The outcome feeds the
// health of the provider, with the classes of a lookup.
func (p *Provider) runOn(
	ctx context.Context, conn sender, build func(valkey.Builder) valkey.Completed,
) (valkey.ValkeyResult, error) {
	if !p.admit() {
		return valkey.ValkeyResult{}, ErrClosed
	}
	defer p.inflight.Done()

	cmd := build(p.client.B())

	callCtx, cancel, err := p.heldContext(ctx, cmd)
	if err != nil {
		p.record(ClassTimeout)

		return valkey.ValkeyResult{}, err
	}

	defer cancel()

	results := conn.DoMulti(callCtx, cmd)
	if len(results) != 1 {
		p.record(ClassProtocol)

		return valkey.ValkeyResult{}, fmt.Errorf("%w: %d replies for one command", ErrProtocol, len(results))
	}

	err = results[0].Error()
	if err != nil && !errors.Is(err, valkey.Nil) {
		res := newResult(ctx, callCtx, p.closed.Load())
		p.record(res.classify(ctx, callCtx, err))

		if isWrongType(err) {
			// the store answered about this set: the key does not hold a set. A consumer tells that from a store that fails.
			return results[0], fmt.Errorf("%w: valkey segment: %w", ErrServer, err)
		}

		return results[0], fmt.Errorf("valkey segment: %w", err)
	}

	p.record(ClassNone)

	if err != nil {
		return results[0], fmt.Errorf("valkey segment: %w", err)
	}

	return results[0], nil
}

func (p *Provider) segmentConfigOf(name string) (*segmentConfig, error) {
	cfg, ok := p.segs[name]
	if !ok {
		return nil, fmt.Errorf("valkey segment: %q is not configured: %w", name, segment.ErrSegmentMissing)
	}

	return cfg, nil
}

// Version implements [segment.Versioner]: the value of the version key of the segment (GET), prefixed with "v:". A
// version key that does not exist is [segment.AbsentVersion], which no stored value can be equal to. A segment with no
// version key has no version: the error wraps [segment.ErrNoVersion].
func (p *Provider) Version(ctx context.Context, name string) (string, error) {
	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return "", err
	}

	if cfg.unsupportedFormat.Load() {
		return "", fmt.Errorf("valkey segment: %q: %w", name, ErrUnsupportedFormat)
	}

	if cfg.versionKey == "" {
		if !cfg.metaVersion {
			return "", fmt.Errorf("%w: %q", ErrNoVersionKey, name)
		}

		token, ok, metaErr := p.metaVersion(name)
		if metaErr != nil {
			return "", metaErr // the read of the metadata failed in this pass: an outage, as a failed GET of a key
		}

		if ok {
			return token, nil // the segment follows the metadata of its writer, which RefreshMeta read
		}

		return "", fmt.Errorf("%w: %q", ErrNoVersionKey, name)
	}

	res, err := p.run(ctx, func(b valkey.Builder) valkey.Completed { return b.Get().Key(cfg.versionKey).Build() })
	if errors.Is(err, valkey.Nil) {
		return segment.AbsentVersion, nil
	}

	if err != nil {
		return "", err
	}

	token, err := res.ToString()
	if err != nil {
		p.record(ClassProtocol)

		return "", fmt.Errorf("%w: version of %q: %w", ErrProtocol, name, err)
	}

	return redisproto.VersionPrefix + token, nil
}

// Size implements [segment.Sizer] for the set layout: SCARD, one command, so the count and the existence of the set
// are one instant (an empty set does not exist in the store, so 0 means the segment is missing). It goes to the node
// that SSCAN goes to, never to a replica (see [Dial]). The keys layout is refused with [ErrSnapshotLayout]: it has no
// cheap count.
func (p *Provider) Size(ctx context.Context, name string) (int, error) {
	cfg, err := p.segmentConfigOf(name)
	if err != nil {
		return 0, err
	}

	if cfg.unsupportedFormat.Load() {
		return 0, fmt.Errorf("valkey segment: %q: %w", name, ErrUnsupportedFormat)
	}

	if cfg.layout != LayoutSet {
		return 0, fmt.Errorf("%w: %q", ErrSnapshotLayout, name)
	}

	res, err := p.run(ctx, func(b valkey.Builder) valkey.Completed { return b.Scard().Key(cfg.key).Build() })
	if err != nil {
		return 0, err
	}

	size, err := res.AsInt64()
	if err != nil || size < 0 {
		p.record(ClassProtocol)

		return 0, fmt.Errorf("%w: size of %q is not a count", ErrProtocol, name)
	}

	return int(size), nil
}

// Members implements [segment.SnapshotSource] for the set layout: SSCAN pages of ScanCount members, streamed as they
// arrive. All pages of one scan go out on one connection (a dedicated one, so to one server, the primary): a cursor
// only means something to the server that returned it. A redirect (MOVED or ASK), or any failure after the first page
// (a lost or replaced connection, a hand-over of the slot), ends the stream with an error that wraps
// [segment.ErrScanInterrupted]: the caller throws away what it read and reads again, see [segment.ReadScan]. SSCAN may
// repeat a member, which the consumer's set absorbs.
// An empty set does not exist in the store, so a segment with no member is reported as
// [segment.ErrSegmentMissing], whatever the MissingKey of the provider: what a missing segment means for the
// snapshot is the policy of the holder, not of the store. A reply that is not a well formed page (a cursor that is not
// a number, members that are not strings, a cursor that comes back, too many pages) is an error that wraps
// [ErrProtocol], never the end of the scan.
//
// The keys layout is refused with [ErrSnapshotLayout]: its members are separate keys, so the only way to list them is
// SCAN with a MATCH over the whole keyspace of every node, which reads every key of the database, not only the
// segment, and on a cluster reaches only one node. That is too slow and not safe for a periodic pull.
func (p *Provider) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		cfg, err := p.segmentConfigOf(name)
		if err != nil {
			yield("", err)

			return
		}

		if cfg.unsupportedFormat.Load() {
			yield("", fmt.Errorf("valkey segment: %q: %w", name, ErrUnsupportedFormat))

			return
		}

		if cfg.layout != LayoutSet {
			yield("", fmt.Errorf("%w: %q", ErrSnapshotLayout, name))

			return
		}

		seen, ok := p.scanSet(ctx, name, cfg.key, yield)
		if ok && !seen {
			yield("", fmt.Errorf("valkey segment: %q: %w", name, segment.ErrSegmentMissing))
		}
	}
}

// scanSet yields the pages of one SSCAN. It reports whether it saw a member, and false as the second value when it
// stopped on an error or because the consumer stopped.
func (p *Provider) scanSet(ctx context.Context, name, key string, yield func(string, error) bool) (bool, bool) {
	var cursor uint64

	seen := false
	members := make([]string, 0, ScanCount)

	// the client never follows a redirect on a dedicated connection and never opens it again, so the cursor stays with
	// the server that returned it
	conn := &pinned{client: p.client}
	defer conn.close()

	for pages := 0; ; pages++ {
		if pages >= MaxScanPages {
			return seen, p.badPage(name, redisproto.ErrTooManyPages, yield)
		}

		res, err := p.runOn(ctx, conn, func(b valkey.Builder) valkey.Completed {
			return b.Sscan().Key(key).Cursor(cursor).Count(ScanCount).Build()
		})
		if err != nil {
			if interrupted(ctx, pages, err) {
				err = fmt.Errorf("%w: %q: %w", segment.ErrScanInterrupted, name, err)
			}

			yield("", err)

			return seen, false
		}

		var next uint64

		next, members, err = scanPage(res, members[:0])
		if err != nil {
			return seen, p.badPage(name, err, yield)
		}

		for _, member := range members {
			seen = true

			if !yield(member, nil) {
				return seen, false
			}
		}

		if next == 0 {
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

	if pages > 0 {
		return true
	}

	reply, ok := valkeyerr.Reply(err)
	if !ok {
		return false
	}

	_, moved := reply.IsMoved()
	_, ask := reply.IsAsk()

	return moved || ask
}

// badPage reports a page that is not well formed to the health of the provider and to the consumer.
func (p *Provider) badPage(name string, cause error, yield func(string, error) bool) bool {
	p.record(ClassProtocol)
	yield("", fmt.Errorf("%w: %q: %w", ErrProtocol, name, cause))

	return false
}

// scanPage reads the reply of SSCAN strictly, without the coercions of AsScanEntry (it turns a member that is not a
// string into an empty one): a cursor that is a non-empty string of digits, and a list of strings.
func scanPage(res valkey.ValkeyResult, dst []string) (uint64, []string, error) {
	msgs, err := res.ToArray()
	if err != nil {
		return 0, nil, fmt.Errorf("reading the scan reply: %w", err)
	}

	if len(msgs) != redisproto.ScanReplyLen {
		return 0, nil, redisproto.ErrScanShape
	}

	text, err := msgs[0].ToString()
	if err != nil {
		return 0, nil, redisproto.ErrScanShape
	}

	cursor, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, nil, redisproto.ErrScanCursor
	}

	items, err := msgs[1].ToArray()
	if err != nil {
		return 0, nil, redisproto.ErrScanShape
	}

	members := slices.Grow(dst[:0], len(items))

	for _, item := range items {
		member, itemErr := item.ToString()
		if itemErr != nil {
			return 0, nil, redisproto.ErrScanShape
		}

		members = append(members, member)
	}

	return cursor, members, nil
}

// isWrongType reports whether the store answered that the key holds another kind of value, see
// [redisproto.IsWrongTypeReply].
func isWrongType(err error) bool {
	verr, ok := valkeyerr.Reply(err)

	return ok && redisproto.IsWrongTypeReply(verr.Error())
}

// Capabilities states what the provider serves, for the check of a definition before any connection is opened: the
// lookup mode, the snapshot mode and the versions. The values are typed nil pointers and are only read for being set.
func Capabilities() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  (*Provider)(nil),
		Source:    (*Provider)(nil),
		Versioner: (*Provider)(nil),
		Sizer:     (*Provider)(nil),
		Meta:      (*Provider)(nil),
	}
}
