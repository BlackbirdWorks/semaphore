package valkeysegment

import (
	"context"
	"fmt"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/replycode"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// probe is one command of Init, the name that an error gives for it, and how the lookups use it.
type probe struct {
	name string
	cmd  valkey.Completed
	// lone is true for a command that a call sends outside a transaction on a cluster, see [Provider.do].
	lone bool
	// snapshot is true for a snapshot read: it never runs in a transaction.
	snapshot bool
}

// Init checks that the store answers (a PING under the timeout of the provider; a user that has no PING permission
// is not refused for it: the probes that follow tell that the store answers) and that it has the commands that
// the layouts need: SMISMEMBER for a set segment, EXISTS for the others, on the keys of the configured namespaces
// (at most MaxInitProbes of them). It fails with ErrInit, naming the command that is missing, so an old or
// restricted server is found at the start and not at the first request. When the calls run in a transaction (see
// Options.Atomic) it also sends the same commands in MULTI ... EXEC: if the store denies the transaction commands,
// Init fails when Atomic is true in the options, and otherwise turns the transaction off for this provider and logs
// one warning (see Status); a provider never turns it back on. Only a permission reply (NOPERM) or an unknown command
// counts as a denial: any other error of the probe fails Init and leaves the mode as it is. A provider needs no Init
// to work: a call that meets the denial first turns the transaction off and runs again without it.
func (p *Provider) Init(ctx context.Context) (err error) {
	if !p.admit() {
		return ErrClosed
	}

	defer p.inflight.Done()

	p.initTried.Store(true)

	ctxErr := ctx.Err()
	if ctxErr != nil {
		return fmt.Errorf("%w: %w", ErrInit, contextSentinel(ctxErr))
	}

	defer func() {
		if recover() != nil {
			p.record(ClassUnavailable)

			err = fmt.Errorf("%w: %w", ErrInit, ErrUnavailable)
		}
	}()

	builder := p.client.B()
	pingCmd := builder.Ping().Build()
	probes := p.probeCommands(&builder)
	cmds := make([]valkey.Completed, len(probes))

	for i := range probes {
		cmds[i] = probes[i].cmd
	}

	// PING has no slot, so a cluster client sends it to any node: it waits for a reconnect as every call does, or it
	// would dial the shard that the reconnect opens, under its own timeout
	callCtx, cancel, heldErr := p.heldContext(ctx, append([]valkey.Completed{pingCmd}, cmds...)...)
	if heldErr != nil {
		return p.initFailed(ctx, nil, ClassTimeout, "", nil)
	}

	defer cancel()

	res := newResult(ctx, callCtx, p.closed.Load())

	// PING has no key: a cluster client refuses it in the same DoMulti as commands of keys
	pings := p.client.DoMulti(callCtx, pingCmd)
	if len(pings) != 1 {
		return p.initFailed(ctx, nil, ClassProtocol, "", nil)
	}

	pingErr := p.checkPong(ctx, callCtx, &res, pings[0])
	if pingErr != nil {
		return pingErr
	}

	// Load the shard map as soon as at least one cluster node answers PING so healthy shards still isolate when a
	// paused node fails the segment probe below.
	p.loadShardsWith(callCtx, true, false)

	probeErr := p.runProbes(ctx, callCtx, &res, probes, cmds)
	if probeErr != nil {
		return probeErr
	}

	return p.finishInit(ctx, callCtx, &res)
}

func (p *Provider) runProbes(
	ctx, callCtx context.Context,
	res *result,
	probes []probe,
	cmds []valkey.Completed,
) error {
	if len(cmds) == 0 {
		return nil
	}

	results := p.client.DoMulti(callCtx, cmds...)
	if len(results) != len(cmds) {
		return p.initFailed(ctx, nil, ClassProtocol, "", nil)
	}

	for i := range results {
		replyErr := probeReply(results[i], probes[i].name)
		if replyErr != nil {
			return p.initFailed(ctx, res, res.classify(ctx, callCtx, replyErr), probes[i].name, replyErr)
		}
	}

	return p.probeTransaction(ctx, callCtx, res)
}

// checkPong checks the reply to PING. A user that has no PING permission (the documented read-only line has none) is
// not refused for it: the probes that follow tell that the store answers.
func (p *Provider) checkPong(ctx, callCtx context.Context, res *result, ping valkey.ValkeyResult) error {
	pong, err := ping.ToString()

	switch {
	case isDenied(err):
		return nil
	case err != nil:
		return p.initFailed(ctx, res, res.classify(ctx, callCtx, err), "PING", err)
	case pong != "PONG":
		return p.initFailed(ctx, nil, ClassProtocol, "", nil)
	}

	return nil
}

// finishInit probes the read of the metadata, and records that the store works when Init found nothing wrong.
func (p *Provider) finishInit(ctx, callCtx context.Context, res *result) error {
	err := p.probeMeta(ctx, callCtx, res)
	if err != nil {
		return err
	}

	p.record(ClassNone)

	return nil
}

// probeReply checks that the reply of a probe has the shape that Contains reads: a list of one 0 or 1 for
// SMISMEMBER, a 0 or 1 for EXISTS.
func probeReply(res valkey.ValkeyResult, name string) error {
	if name == redisproto.CommandSScan || name == redisproto.CommandGet {
		err := res.Error()
		if err != nil && !valkeyerr.IsNil(err) {
			return fmt.Errorf("probe reply: %w", err)
		}

		return nil
	}

	if name == "SMISMEMBER" {
		_, err := parseMembers(res, 1)

		return err
	}

	_, err := flag(res)

	return err
}

// probeTransaction sends the commands of the lookups of the probes (not the snapshot reads) in the transaction of a
// call, when the calls run in one. A server error there, after the same commands passed alone, means that the user
// has no MULTI or EXEC. With Atomic set in the options Init fails; otherwise the provider turns the transaction off
// and logs one warning, so that no call fails for it later.
func (p *Provider) probeTransaction(ctx, callCtx context.Context, res *result) error {
	if !p.tx.Load() {
		return nil
	}

	var (
		cmds []valkey.Completed
		lone []bool
	)

	// a built command is sent once: the transaction gets commands of its own
	builder := p.client.B()
	probes := p.probeCommands(&builder)

	for i := range probes {
		if !probes[i].snapshot {
			cmds = append(cmds, probes[i].cmd)
			lone = append(lone, probes[i].lone)
		}
	}

	if len(cmds) == 0 {
		return nil
	}

	replies, _, txDenied := p.doWithProgress(callCtx, cmds, lone, p.tx.Load(), nil, nil, false)

	for i := range replies {
		if replies[i].err != nil && !isDenied(replies[i].err) {
			// LOADING, TRYAGAIN, a timeout: nothing says the user lacks a permission, so the mode stays
			return p.initFailed(ctx, res, res.classify(ctx, callCtx, replies[i].err), "", nil)
		}
	}

	if !txDenied {
		return nil
	}

	if p.txExplicit {
		p.record(ClassServer)

		return fmt.Errorf("%w: the transaction commands MULTI and EXEC are not available "+
			"(grant +multi +exec to the user, or set atomic to false): %w", ErrInit, ErrServer)
	}

	p.disableTx(ctx)

	return nil
}

// probeCommands returns the commands that Init probes.
func (p *Provider) probeCommands(builder *valkey.Builder) []probe {
	var probes []probe

	sets, keys, snaps := p.probePlan()

	for _, key := range sets {
		checked := p.checksKey(key)

		probes = append(probes, probe{
			name: "SMISMEMBER", cmd: builder.Smismember().Key(key).Member(redisproto.ProbeID).Build(),
			lone: !checked,
		})

		if checked {
			probes = append(probes, probe{name: "EXISTS", cmd: builder.Exists().Key(key).Build()})
		}
	}

	for _, key := range keys {
		probes = append(probes, probe{name: "EXISTS", cmd: builder.Exists().Key(key).Build(), lone: true})
	}

	for _, snap := range snaps {
		cmd := builder.Get().Key(snap.Key).Build()
		if snap.Name == redisproto.CommandSScan {
			cmd = builder.Sscan().Key(snap.Key).Cursor(0).Count(1).Build()
		}

		probes = append(probes, probe{name: snap.Name, cmd: cmd, snapshot: true})
	}

	return probes
}

// initFailed records the class and returns the error of Init for it. A server error names the command.
func (p *Provider) initFailed(ctx context.Context, res *result, class Class, command string, cause error) error {
	p.record(class)

	if class == ClassServer && command != "" {
		if cause != nil && isWrongType(cause) {
			// the key of a segment holds a value of another type: not a command that is missing
			return fmt.Errorf("%w: the key holds a value of another type: %w", ErrInit, replyCodeOf(cause))
		}

		if cause != nil {
			return fmt.Errorf("%w: the command %s is not available: %w", ErrInit, command,
				replyCodeOf(cause))
		}

		return fmt.Errorf("%w: the command %s is not available: %w", ErrInit, command, ErrServer)
	}

	if class == ClassCanceled {
		if res != nil && res.callerDeadline(ctx, class) {
			return fmt.Errorf("%w: %w", ErrInit, ErrCallerDeadline)
		}

		return fmt.Errorf("%w: %w", ErrInit, contextSentinel(ctx.Err()))
	}

	return fmt.Errorf("%w: %w", ErrInit, (&LookupError{Class: class}).Unwrap())
}

// Exists tells whether the segments are loaded: Member when the key of a set exists, NotMember when it does not,
// Unknown for a segment of the keys layout (it has no single key) or one that is not configured, or when the
// store could not answer. A failure returns a *LookupError and leaves the states of the answered names.
func (p *Provider) Exists(ctx context.Context, names []string) ([]segment.State, error) {
	out := make([]segment.State, len(names))

	if !p.admit() {
		return out, ErrClosed
	}

	defer p.inflight.Done()

	return out, p.askExists(ctx, names, out)
}

// preCallErr classifies a context that is already done before issuing EXISTS commands.
func (p *Provider) preCallErr(ctx context.Context, asked, total int) error {
	callerErr := segmentcall.CallerErr(ctx)
	if callerErr != nil {
		return &LookupError{
			Class:          ClassCanceled,
			CallerDeadline: segmentcall.CallerDeadline(callerErr),
			Failed:         asked,
			Total:          total,
		}
	}

	p.record(ClassTimeout)

	return &LookupError{Class: ClassTimeout, Failed: asked, Total: total}
}

// askExists sends the EXISTS of the set segments of names in one DoMulti and fills out. A panic of the client is
// recovered: out is left all Unknown.
func (p *Provider) askExists(ctx context.Context, names []string, out []segment.State) (err error) {
	asked := 0

	for _, name := range names {
		if cfg := p.segs[name]; cfg != nil && cfg.layout == LayoutSet {
			asked++
		}
	}

	if asked == 0 {
		return nil
	}

	if ctx.Err() != nil {
		return p.preCallErr(ctx, asked, len(names))
	}

	defer func() {
		if recover() != nil {
			p.record(ClassUnavailable)

			clear(out)

			err = &LookupError{Class: ClassUnavailable, Failed: asked, Total: len(names)}
		}
	}()

	cmds := make([]valkey.Completed, 0, asked)
	slots := make([]int, 0, asked)
	builder := p.client.B()

	for i, name := range names {
		if cfg := p.segs[name]; cfg != nil && cfg.layout == LayoutSet {
			cmds = append(cmds, builder.Exists().Key(cfg.key).Build())
			slots = append(slots, i)
		}
	}

	callCtx, cancel, heldErr := p.heldContext(ctx, cmds...)
	if heldErr != nil {
		p.record(ClassTimeout)

		return &LookupError{Class: ClassTimeout, Failed: asked, Total: len(names)}
	}

	defer cancel()

	results := p.client.DoMulti(callCtx, cmds...)
	res := newResult(ctx, callCtx, p.closed.Load())

	if len(results) != len(cmds) {
		res.fail(len(cmds), ClassProtocol)
	} else {
		res.readExists(ctx, callCtx, out, slots, results)
	}

	if res.failed > 0 {
		p.record(res.class)

		return &LookupError{
			Class:          res.class,
			CallerDeadline: res.callerDeadline(ctx, res.class),
			Failed:         res.failed,
			Total:          len(names),
		}
	}

	p.record(ClassNone)

	return nil
}

// readExists fills out from the EXISTS results. A malformed reply anywhere discards every answer of the call.
func (r *result) readExists(
	ctx, callCtx context.Context,
	out []segment.State,
	slots []int,
	results []valkey.ValkeyResult,
) {
	for i := range results {
		if isMalformed(results[i].Error()) {
			r.fail(len(results), ClassProtocol)

			return
		}
	}

	for i := range results {
		if results[i].Error() == nil {
			_, err := flag(results[i])
			if err != nil { // a reply of the wrong shape: nothing of the call is trusted
				r.fail(len(results), ClassProtocol)

				return
			}
		}
	}

	for i := range results {
		found, err := flag(results[i])
		if err != nil {
			r.fail(1, r.classify(ctx, callCtx, err))

			continue
		}

		out[slots[i]] = segment.NotMember
		if found {
			out[slots[i]] = segment.Member
		}
	}
}

// checksKey reports whether a set segment that lives at key says missingKey unknown: its lookups send the EXISTS.
func (p *Provider) checksKey(key string) bool {
	for _, cfg := range p.segs {
		if cfg.layout == LayoutSet && cfg.key == key && cfg.missing == MissingUnknown {
			return true
		}
	}

	return false
}

// probePlan splits the cap of MaxInitProbes between the probes of Init, see [redisproto.PlanProbes].
func (p *Provider) probePlan() ([]string, []string, []redisproto.SnapshotProbe) {
	return redisproto.PlanProbes(p.probeSets, p.probeKeys, placements(p.segs))
}

// replyCodeOf is the [ReplyError] of an error reply of the store, found through any wrap of the step that failed: the
// code word is the first word of the reply itself, not of the text of the wrapping error.
func replyCodeOf(err error) ReplyError {
	reply, ok := valkeyerr.Reply(err)
	if !ok {
		return ReplyError(replycode.Fallback)
	}

	return ReplyError(replycode.Of(reply.Error()))
}
