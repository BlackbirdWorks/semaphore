package valkeysegment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

var _ segment.MetaWatcher = (*Provider)(nil)

// metaState is what the provider read of the metadata of the segments that follow it.
type metaState struct {
	seen map[string]segment.SDKMeta
	bad  map[string]bool
	// failed holds the error of the metadata read of this pass for each segment whose read failed (not absent, not
	// denied): the version of such a segment is that error, whatever was read before.
	failed map[string]error
}

// metaKeyOf is the key of the metadata hash of the segment, computed for every configured segment so that format and
// writer settings are checked in the background even when VersionKey is declared.
func metaKeyOf(prefix, name string) string {
	return redisproto.MetaKey(prefix, name)
}

// metaNames returns the names of the segments that follow the SDK metadata, sorted.
func metaNames(segs map[string]*segmentConfig) []string {
	var names []string

	for name, cfg := range segs {
		if cfg.metaKey != "" {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	return names
}

// MetaOf implements [segment.MetaWatcher]: the metadata that the last RefreshMeta read for the segment, marked Stale
// while the read of the last pass failed.
func (p *Provider) MetaOf(name string) (segment.SDKMeta, bool) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	meta, ok := p.meta.seen[name]
	meta.Stale = ok && p.meta.failed[name] != nil

	return meta, ok
}

// metaVersion is the version token of a segment that follows the metadata: false when it has no announced metadata,
// and the error of the read when the read of this pass failed (what was read before is never a fresh token). The token
// is the version and the time of the change as one opaque string, so a hash that is deleted and written again with the
// same counter is still a change; a metadata with no time is the version alone.
func (p *Provider) metaVersion(name string) (string, bool, error) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	failure := p.meta.failed[name]
	if failure != nil {
		return "", false, failure
	}

	meta, ok := p.meta.seen[name]
	if !ok || !meta.HasVersion() {
		return "", false, nil
	}

	token := redisproto.MetaVersionPrefix + strconv.FormatInt(meta.Version, 10)
	if !meta.UpdatedAt.IsZero() {
		token += ":" + meta.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}

	return token, true, nil
}

// failMeta marks the read of every segment that follows the metadata as failed for this pass, keeping what was read,
// and returns err.
func (p *Provider) failMeta(err error) error {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	if p.metaOff.Load() {
		return err // a denied provider keeps no state: a read that was in flight when the denial came is dropped
	}

	failed := make(map[string]error, len(p.metaSegs))
	for _, name := range p.metaSegs {
		failed[name] = err
	}

	p.meta.failed = failed

	return err
}

// RefreshMeta implements [segment.MetaWatcher]: one HMGET for each segment that follows the metadata, all in one
// DoMulti (a cluster client sends each to its node). A segment with no metadata is absent, a hash that cannot be
// decoded is read as absent and reported once with [redisproto.ErrBadMeta] (the error names the segment, never the
// key or a value). A user that is denied HMGET turns the following off for this provider, with one warning. A failure
// of the store is returned and keeps what was read before for [Provider.MetaOf], but the version of the segments whose
// read failed is that error until a pass works: the holder then reports an outage as it does for a failed GET of a
// version key.
func (p *Provider) RefreshMeta(ctx context.Context) error {
	if len(p.metaSegs) == 0 {
		return nil
	}

	if p.metaOff.Load() {
		p.retryMeta(ctx)

		return nil
	}

	if !p.admit() {
		return ErrClosed
	}
	defer p.inflight.Done()

	ctxErr := ctx.Err()
	if ctxErr != nil {
		return p.failMeta(fmt.Errorf("valkey segment: metadata: %w", ctxErr))
	}

	builder := p.client.B()
	cmds := make([]valkey.Completed, 0, len(p.metaSegs))

	for _, name := range p.metaSegs {
		cmds = append(cmds, builder.Hmget().Key(p.segs[name].metaKey).Field(redisproto.MetaReadFields()...).Build())
	}

	callCtx, cancel, heldErr := p.heldContext(ctx, cmds...)
	if heldErr != nil {
		p.record(ClassTimeout)

		return p.failMeta(heldErr)
	}

	defer cancel()

	results := p.client.DoMulti(callCtx, cmds...)
	if len(results) != len(cmds) {
		p.record(ClassProtocol)

		return p.failMeta(fmt.Errorf("%w: %d replies for %d commands", ErrProtocol, len(results), len(cmds)))
	}

	return p.applyMeta(ctx, callCtx, results)
}

// applyMeta reads the replies of RefreshMeta into the state.
func (p *Provider) applyMeta(ctx, callCtx context.Context, results []valkey.ValkeyResult) error {
	seen := make(map[string]segment.SDKMeta, len(results))
	bad := map[string]bool{}
	failed := map[string]error{}
	keepPrior := map[string]bool{}
	denied := false

	var errs []error

	for i, name := range p.metaSegs {
		replyErr := results[i].Error()

		switch {
		case replyErr == nil:
			meta, found, err := decodeMeta(&results[i])

			switch {
			case errors.Is(err, redisproto.ErrUnsupportedFormat):
				seen[name] = meta
			case err != nil:
				bad[name] = true
			case found:
				seen[name] = meta
			}
		case isWrongType(replyErr):
			bad[name] = true // the key holds another kind of value
		case isDenied(replyErr):
			denied = true
			keepPrior[name] = true
		default:
			// the store failed for this one: what was read before stays for the status, and the failure is the version
			res := newResult(ctx, callCtx, p.closed.Load())
			p.record(res.classify(ctx, callCtx, replyErr))

			failure := fmt.Errorf("valkey segment: metadata of %q: %w", name, replyErr)
			errs = append(errs, failure)
			failed[name] = failure
			keepPrior[name] = true
		}
	}

	if denied {
		p.disableMeta(ctx, seen, keepPrior)

		return nil
	}

	if len(errs) == 0 {
		p.record(ClassNone)
	}

	errs = append(errs, p.storeMeta(seen, bad, failed)...)

	return errors.Join(errs...)
}

// storeMeta swaps the new state in and returns an error for each segment whose metadata just became unreadable.
func (p *Provider) storeMeta(seen map[string]segment.SDKMeta, bad map[string]bool, failed map[string]error) []error {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	if p.metaOff.Load() {
		return nil // the denial came while this read was in flight: nothing of it is kept
	}

	// carry over what was read before for any segment whose read failed in this pass
	for name := range failed {
		if meta, ok := p.meta.seen[name]; ok {
			seen[name] = meta
		}

		if p.meta.bad[name] {
			bad[name] = true
		}
	}

	var errs []error

	for _, name := range slices.Sorted(maps.Keys(bad)) {
		if !p.meta.bad[name] {
			errs = append(errs, fmt.Errorf("%w: segment %q: read as a segment with no metadata",
				redisproto.ErrBadMeta, name))
		}
	}

	p.meta = metaState{seen: seen, bad: bad, failed: failed}

	for name, cfg := range p.segs {
		cfg.unsupportedFormat.Store(seen[name].FormatUnsupported)
	}

	return errs
}

// decodeMeta decodes one HMGET reply that is not an error. An unsupported format returns the partial [segment.SDKMeta]
// and [redisproto.ErrUnsupportedFormat]. A reply that is not the list of fields, or a hash that cannot be decoded, is
// [redisproto.ErrBadMeta].
func decodeMeta(res *valkey.ValkeyResult) (segment.SDKMeta, bool, error) {
	msgs, err := res.ToArray()
	if err != nil {
		return segment.SDKMeta{}, false, fmt.Errorf("%w: not a list", redisproto.ErrBadMeta)
	}

	values := make([]string, len(msgs))
	present := make([]bool, len(msgs))

	for i := range msgs {
		text, textErr := msgs[i].ToString()

		switch {
		case textErr == nil:
			values[i], present[i] = text, true
		case valkeyerr.IsNil(textErr):
		default:
			return segment.SDKMeta{}, false, fmt.Errorf("%w: field %d", redisproto.ErrBadMeta, i)
		}
	}

	reply, found, err := redisproto.DecodeMetaReply(values, present)
	if err != nil {
		if errors.Is(err, redisproto.ErrUnsupportedFormat) {
			return segment.SDKMeta{
				Format: reply.Meta.Format, FormatUnsupported: reply.Meta.FormatUnsupported, Pending: reply.Pending,
			}, true, fmt.Errorf("decode the metadata: %w", err)
		}

		return segment.SDKMeta{}, false, fmt.Errorf("decode the metadata: %w", err)
	}

	if !found {
		return segment.SDKMeta{}, false, nil
	}

	meta := reply.Meta

	return segment.SDKMeta{
		UpdatedAt: meta.UpdatedAt, Layout: meta.Layout, Mode: meta.Mode,
		Normalize: meta.Normalize, Writer: meta.Writer,
		Version: meta.Version, Members: meta.Members, HasMembers: meta.HasMembers,
		Format: meta.Format, MaxIDBytes: meta.MaxIDBytes, HasMaxIDBytes: meta.HasMaxIDBytes,
		Pending: reply.Pending, FormatUnsupported: meta.FormatUnsupported,
	}, true, nil
}

// disableMeta turns the following of the metadata off for this provider, with one warning: the user has no HMGET
// permission, and the segments are followed as they were before the feature (a set with no version is read in full at
// every refresh). The following is tried again on the schedule of [recheck], see retryMeta.
func (p *Provider) disableMeta(
	ctx context.Context, seen map[string]segment.SDKMeta, keepPrior map[string]bool,
) {
	if !p.metaOff.CompareAndSwap(false, true) {
		return
	}

	// the flag is set before the lock is taken: a write under the lock either sees it and is dropped, or is cleared here
	p.metaMu.Lock()

	preserved := make(map[string]segment.SDKMeta)

	for name := range p.meta.seen {
		if p.meta.seen[name].FormatUnsupported && (seen == nil || keepPrior[name]) {
			preserved[name] = p.meta.seen[name]
		}
	}

	for name := range seen {
		if seen[name].FormatUnsupported {
			preserved[name] = seen[name]
		}
	}

	if len(preserved) > 0 {
		p.meta = metaState{seen: preserved}
	} else {
		p.meta = metaState{}
	}

	for name, cfg := range p.segs {
		cfg.unsupportedFormat.Store(preserved[name].FormatUnsupported)
	}

	p.metaMu.Unlock()

	p.metaCheck.arm(p.now())

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
		"valkey segments: the user has no HMGET permission (+hmget), so the relay does not follow the metadata of "+
			"the segment writer: a snapshot segment with no version is read in full at every refresh, and a lookup "+
			"segment with a cache keeps its cached answers until their time-to-live; grant the permission: the relay tries "+
			"again after one minute, then at twice the wait up to 15 minutes, and follows it again when it is allowed")
}

// retryMeta tries the read of the metadata again when it is off and the time of the next try has come: the HMGET of
// Init, one command. Only a refusal keeps it off: the following is back on when the command is answered (a key of
// another kind is an answer), and any other failure (a timeout, LOADING) leaves it off until the next try.
func (p *Provider) retryMeta(ctx context.Context) {
	if !p.admit() {
		return
	}
	defer p.inflight.Done()

	if !p.metaCheck.claim(p.now()) {
		return
	}

	// a panic of the client ends the try with no answer: the claim is given back, so that the next try can run
	settled := false

	defer func() {
		if !settled {
			p.metaCheck.release()
		}
	}()

	cmd := p.metaProbe()

	callCtx, cancel, heldErr := p.heldContext(ctx, cmd)
	if heldErr != nil {
		return // no answer of the store: the deferred release leaves the schedule as it was
	}

	defer cancel()

	var err error = ErrProtocol // the answer of the one command replaces it

	for _, answer := range p.client.DoMulti(callCtx, cmd) {
		err = answer.Error()
	}

	switch {
	case err != nil && (ctx.Err() != nil || p.stopCtx.Err() != nil):
		return // the caller left or the provider is stopping: the deferred release leaves the schedule as it was
	case err != nil && !isWrongType(err):
		settled = true

		p.metaCheck.failed(p.now())

		return
	}

	settled = true

	p.metaCheck.done()
	p.metaOff.Store(false)

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo,
		"valkey segments: the user may run HMGET again, so the relay follows the metadata of the segment writer again")
}

// metaProbe is the HMGET that tells whether the user may read the metadata: the one of the first segment that follows
// it.
func (p *Provider) metaProbe() valkey.Completed {
	builder := p.client.B()

	return builder.Hmget().Key(p.segs[p.metaSegs[0]].metaKey).Field(redisproto.MetaFieldVersion).Build()
}

// probeMeta sends the metadata read of the first segment that follows it, the way RefreshMeta sends it: a denial turns
// the following off with one warning and Init goes on; any other failure fails Init.
func (p *Provider) probeMeta(ctx, callCtx context.Context, res *result) error {
	if len(p.metaSegs) == 0 || p.metaOff.Load() {
		return nil
	}

	replies := p.client.DoMulti(callCtx, p.metaProbe())
	if len(replies) != 1 {
		return p.initFailed(ctx, nil, ClassProtocol, "", nil)
	}

	err := replies[0].Error()

	switch {
	case err == nil, isWrongType(err):
		return nil // a key of another kind is read as absent by RefreshMeta
	case isDenied(err):
		p.disableMeta(ctx, nil, nil)

		return nil
	}

	return p.initFailed(ctx, res, res.classify(ctx, callCtx, err), redisproto.CommandHMGet, err)
}
