package redissegment

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/replycode"
)

// scriptShape is the reply of the script for one id: the key check, then the answer of the id.
const scriptShape = 2

// ErrInit is wrapped, with the sentinel of the class, by the error of Init.
var ErrInit = errors.New("redis segment: init failed")

// initCheck is one probe of Init: the command, the name that an error of Init gives, and the shape of its reply.
type initCheck struct {
	cmd   *redis.Cmd
	name  string
	shape int
}

// Init checks that the store answers (a PING under the timeout of the provider) and that it has the commands that
// the layouts need: SMISMEMBER for a set segment, EXISTS for a keys segment, EVAL for Atomic. It also learns
// whether the read-only script commands exist, and uses them from then on. It fails with ErrInit, naming the
// command that is missing, so an old or restricted server is found at the start and not at the first request. A
// provider needs no Init to work.
func (p *Provider) Init(ctx context.Context) (err error) {
	if !p.admit() {
		return ErrClosed
	}

	defer p.inflight.Done()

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

	return p.probe(ctx)
}

// probe sends the probes of Init: exactly the commands that the provider will use, on the keys of each configured
// namespace (at most MaxInitProbes of them). A set segment is probed with SMISMEMBER and EXISTS, or with the script
// when Atomic applies (see queue); a keys segment with EXISTS. The keys are the ones the operator configured, so a
// user limited to those namespaces can pass. EXISTS of Provider.Exists is probed only when the lookups need it.
func (p *Provider) probe(ctx context.Context) error {
	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	pipe := p.client.Pipeline()
	ping := pipe.Do(callCtx, "ping")
	sets, keys, snaps := p.probePlan()
	checks := make([]initCheck, 1, 1+2*len(sets)+len(keys))
	checks[0] = initCheck{ping, "PING", shapeNone}

	checks, scripts := p.probeSetCommands(callCtx, pipe, sets, checks)

	for _, key := range keys {
		checks = append(checks, initCheck{pipe.Do(callCtx, "exists", key), "EXISTS", shapeInt})
	}

	_, execErr := pipe.Exec(callCtx)
	res := newResult(p.closed.Load(), execErr)

	checks, pinged := withoutDeniedPing(ping, checks)

	err := p.initFailure(ctx, callCtx, &res, checks)
	if err != nil {
		return err
	}

	//nolint:errcheck // non-string ping reply fails equality check below
	pong, _ := ping.Val().(string)
	if pinged && pong != "PONG" {
		return p.initProtocol()
	}

	if len(scripts) > 0 {
		err = p.probeScripts(ctx, callCtx, &res, scripts, sets)
		if err != nil {
			return err
		}
	}

	err = p.probeTx(ctx, callCtx, sets)
	if err != nil {
		return err
	}

	err = p.probeSnapshot(ctx, snaps)
	if err != nil {
		return err
	}

	p.record(ClassNone)

	return nil
}

// probeSetCommands adds the probes of the set segments: the script for a set that says unknown when the check is a
// script, else SMISMEMBER and, for a set that says unknown, EXISTS. It returns the plain checks and the script ones.
func (p *Provider) probeSetCommands(
	callCtx context.Context, pipe redis.Pipeliner, sets []string, checks []initCheck,
) ([]initCheck, []initCheck) {
	var scripts []initCheck

	for _, key := range sets {
		if p.script && p.checksKey(key) {
			if p.readsPlain(key) { // a segment of the same key that checks nothing sends the plain command
				checks = append(
					checks,
					initCheck{pipe.Do(callCtx, "smismember", key, redisproto.ProbeID), "SMISMEMBER", 1},
				)
			}

			scripts = append(
				scripts,
				initCheck{pipe.Do(callCtx, "eval_ro", Script, 1, key, redisproto.ProbeID), "EVAL_RO", scriptShape},
				initCheck{
					pipe.Do(callCtx, "evalsha_ro", ScriptSHA, 1, key, redisproto.ProbeID),
					"EVALSHA_RO",
					scriptShape,
				},
			)

			continue
		}

		checks = append(checks, initCheck{pipe.Do(callCtx, "smismember", key, redisproto.ProbeID), "SMISMEMBER", 1})

		if p.checksKey(key) {
			checks = append(checks, initCheck{pipe.Do(callCtx, "exists", key), "EXISTS", shapeInt})
		}
	}

	return checks, scripts
}

// readsPlain reports whether a set segment that lives at key does not check it: its lookups send SMISMEMBER alone.
func (p *Provider) readsPlain(key string) bool {
	for _, cfg := range p.segs {
		if cfg.layout == LayoutSet && cfg.key == key && !cfg.checked() {
			return true
		}
	}

	return false
}

// probePlan splits the cap of MaxInitProbes between the probes of Init, see [redisproto.PlanProbes].
func (p *Provider) probePlan() ([]string, []string, []redisproto.SnapshotProbe) {
	return redisproto.PlanProbes(p.probeSets, p.probeKeys, placements(p.segs))
}

// probeSnapshot probes the commands of the snapshot mode on the segments that are configured for it, on the node that
// the snapshot reads use (the primary of the slot of the key). The probes count inside MaxInitProbes with the lookup
// probes, and each key is probed once. A missing version key is the answer nil, not a failure. A refused command is
// an error of Init that names it.
func (p *Provider) probeSnapshot(ctx context.Context, probes []redisproto.SnapshotProbe) error {
	for _, probe := range probes {
		node, err := p.primaryOf(ctx, probe.Key)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrInit, err)
		}

		callCtx, cancel := p.callContext(ctx)
		pipe := node.Pipeline()

		var cmd *redis.Cmd
		if probe.Name == redisproto.CommandSScan {
			cmd = pipe.Do(callCtx, "sscan", probe.Key, "0", "COUNT", 1)
		} else {
			cmd = pipe.Do(callCtx, "get", probe.Key)
		}

		_, execErr := pipe.Exec(callCtx)
		res := newResult(p.closed.Load(), execErr)
		err = cmd.Err()

		if err == nil || errors.Is(err, redis.Nil) {
			cancel()

			continue
		}

		class := res.classify(ctx, callCtx, err)

		cancel()
		p.record(class)

		if class == ClassServer && isWrongType(err) {
			return fmt.Errorf("%w: the key holds a value of another type: %w", ErrInit, replyCodeOf(err))
		}

		if class == ClassServer {
			return fmt.Errorf(
				"%w: the command %s is not available: %w", ErrInit, probe.Name, replyCodeOf(err),
			)
		}

		return fmt.Errorf("%w: %w", ErrInit, res.sentinel(ctx, class))
	}

	return nil
}

// probeTx probes the transaction of the atomic check, one for each set key: a user that may not run MULTI and EXEC
// is found at the start. A cluster transaction is one key, so the keys are not put in one.
func (p *Provider) probeTx(ctx, callCtx context.Context, sets []string) error {
	if p.tx == nil {
		return nil
	}

	for _, key := range sets {
		if !p.checksKey(key) {
			continue
		}

		members := redis.NewCmd(callCtx, "smismember", key, redisproto.ProbeID)
		exists := redis.NewCmd(callCtx, "exists", key)

		_, execErr := p.tx.TxPipelined(callCtx, func(pipe redis.Pipeliner) error {
			return errors.Join(pipe.Process(callCtx, members), pipe.Process(callCtx, exists))
		})
		res := newResult(p.closed.Load(), execErr)

		err := p.initFailure(
			ctx,
			callCtx,
			&res,
			[]initCheck{{members, "MULTI/EXEC", 1}, {exists, "MULTI/EXEC", shapeInt}},
		)
		if err != nil {
			return err
		}
	}

	return nil
}

// withoutDeniedPing drops the PING check when the ACL refused it: the documented read-only user has no PING, and the
// other probes tell that the store answers. The second value is true when the PING was not refused.
func withoutDeniedPing(ping *redis.Cmd, checks []initCheck) ([]initCheck, bool) {
	if isNoPerm(ping.Err()) {
		return checks[1:], false
	}

	return checks, true
}

// isNoPerm reports whether the server refused a command for the ACL of the user. go-redis types the reply error
// ([redis.Error]); its helper reads the code word of that reply, found through any wrap.
func isNoPerm(err error) bool { return redis.HasErrorPrefix(err, "NOPERM") }

// replyCodeOf is the [ReplyError] of an error reply of the store, found through any wrap of the step that failed: the
// code word is the first word of the reply itself, not of the text of the wrapping error.
func replyCodeOf(err error) ReplyError {
	reply, replied := errors.AsType[redis.Error](err)
	if !replied {
		return ReplyError(replycode.Fallback)
	}

	return ReplyError(replycode.Of(reply.Error()))
}

// initProtocol is the error of Init for a reply that is not the one of the command.
func (p *Provider) initProtocol() error {
	p.record(ClassProtocol)

	return fmt.Errorf("%w: %w", ErrInit, ErrProtocol)
}

// initFailure returns the error of Init for the first probe that failed or answered something else than its
// command returns, or nil.
func (p *Provider) initFailure(ctx, callCtx context.Context, res *result, checks []initCheck) error {
	for _, each := range checks {
		err := res.cmdErr(each.cmd, shapeNone)
		if err == nil {
			if each.shape == shapeNone || validShape(each.cmd.Val(), each.shape) {
				continue
			}

			return p.initProtocol()
		}

		class := res.classify(ctx, callCtx, err)
		p.record(class)

		if class == ClassServer && isWrongType(err) {
			return fmt.Errorf("%w: the key holds a value of another type: %w", ErrInit, replyCodeOf(err))
		}

		if class == ClassServer {
			return fmt.Errorf(
				"%w: the command %s is not available: %w", ErrInit, each.name, replyCodeOf(err),
			)
		}

		return fmt.Errorf("%w: %w", ErrInit, res.sentinel(ctx, class))
	}

	return nil
}

// probeScripts reads the probes of the read-only script commands. When the store refuses them, it probes the plain
// commands in a second pipeline, and the provider uses those from then on.
func (p *Provider) probeScripts(ctx, callCtx context.Context, res *result, readOnly []initCheck, sets []string) error {
	err := p.initFailure(ctx, callCtx, res, readOnly)
	if err == nil {
		p.roScript.Store(true)

		return nil
	}

	if !errors.Is(err, ErrServer) {
		return err
	}

	pipe := p.client.Pipeline()

	var plain []initCheck

	for _, key := range sets {
		if !p.checksKey(key) {
			continue
		}

		plain = append(plain,
			initCheck{pipe.Do(callCtx, "eval", Script, 1, key, redisproto.ProbeID), "EVAL", scriptShape},
			initCheck{pipe.Do(callCtx, "evalsha", ScriptSHA, 1, key, redisproto.ProbeID), "EVALSHA", scriptShape},
		)
	}

	_, execErr := pipe.Exec(callCtx)
	again := newResult(p.closed.Load(), execErr)

	err = p.initFailure(ctx, callCtx, &again, plain)
	if err != nil {
		return err
	}

	p.roScript.Store(false)

	return nil
}
