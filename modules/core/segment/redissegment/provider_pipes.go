package redissegment

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// maxClusterTx is the most transactions of one call that run at the same time on a cluster.
const maxClusterTx = 8

// pipes are the commands of one call. All of them go in one pipeline, except on a cluster with the MULTI/EXEC
// check: a transaction is one key (go-redis refuses one that spans slots), so each set has a transaction of its own.
// The commands are built first and added to a pipeline, or to a transaction, when the call runs.
type pipes struct {
	client Client
	tx     Client
	err    error          // the error of exec, as the client gave it
	main   []*redis.Cmd   // the commands of the one pipeline, or the ones that are not a set segment
	sets   [][]*redis.Cmd // the commands of each set segment that is a transaction of its own
	mainTx bool           // the main commands are one transaction
	split  bool           // each set segment is a transaction of its own
}

// outcome is the result of one pipeline or transaction: the client error, as the client gave it.
type outcome struct{ err error }

// newPipes returns the commands of a call. Without a cluster, the one pipeline is a transaction when the
// provider checks in MULTI/EXEC.
func (p *Provider) newPipes() pipes {
	return pipes{client: p.client, tx: p.tx, mainTx: p.tx != nil && !p.cluster, split: p.tx != nil && p.cluster}
}

// beginSet starts the commands of one set segment: they go with the main ones, or in a transaction of their own.
func (ps *pipes) beginSet() {
	if ps.split {
		ps.sets = append(ps.sets, nil)
	}
}

// doSet builds a command of the set segment that beginSet started.
func (ps *pipes) doSet(ctx context.Context, args []any) *redis.Cmd {
	cmd := redis.NewCmd(ctx, args...)

	if ps.split {
		last := len(ps.sets) - 1
		ps.sets[last] = append(ps.sets[last], cmd)
	} else {
		ps.main = append(ps.main, cmd)
	}

	return cmd
}

// doMain builds a command that is not part of a set segment.
func (ps *pipes) doMain(ctx context.Context, args []any) *redis.Cmd {
	cmd := redis.NewCmd(ctx, args...)
	ps.main = append(ps.main, cmd)

	return cmd
}

// run sends cmds in one pipeline, or in one MULTI/EXEC.
func (ps *pipes) run(ctx context.Context, cmds []*redis.Cmd, inTx bool) outcome {
	fill := func(pipe redis.Pipeliner) error {
		var queued error

		for _, cmd := range cmds {
			queued = errors.Join(queued, pipe.Process(ctx, cmd))
		}

		return queued
	}

	var out outcome

	if inTx {
		_, out.err = ps.tx.TxPipelined(ctx, fill)

		return out
	}

	pipe := ps.client.Pipeline()

	out.err = fill(pipe)
	if out.err != nil {
		return out
	}

	_, out.err = pipe.Exec(ctx)

	return out
}

// exec runs the pipelines and keeps their errors joined in ps.err, the main pipeline first. A pipeline with no
// command is not sent. A single pipeline keeps the client error as it is: the classification of a reply compares it.
func (ps *pipes) exec(ctx context.Context) {
	if !ps.split {
		ps.err = ps.run(ctx, ps.main, ps.mainTx).err

		return
	}

	if only, pos := ps.onlyBatch(); only != nil {
		// one batch: on the caller's goroutine, with no worker, channel or WaitGroup. A panic goes up to lookup, which
		// answers every lookup Unknown, as it does from the worker; the error is joined as it is for many batches.
		ps.err = errors.Join(ps.run(ctx, only, pos > 0).err)

		return
	}

	all := append([][]*redis.Cmd{ps.main}, ps.sets...)
	errs := make([]error, len(all))
	panics := make([]any, len(all))
	slots := make(chan struct{}, maxClusterTx)

	var wg sync.WaitGroup

	for i, cmds := range all {
		if len(cmds) == 0 {
			continue
		}

		slots <- struct{}{}

		wg.Go(func() {
			defer func() { <-slots }()
			defer func() { panics[i] = recover() }()

			errs[i] = ps.run(ctx, cmds, i > 0).err
		})
	}

	wg.Wait()

	for _, caught := range panics {
		if caught != nil {
			panic(caught) // lookup answers every lookup Unknown
		}
	}

	ps.err = errors.Join(errs...)
}

// onlyBatch is the one batch with commands, and its position (0 is the main one), or nil when there are none or
// several.
func (ps *pipes) onlyBatch() ([]*redis.Cmd, int) {
	var (
		only    []*redis.Cmd
		pos     int
		batches int
	)

	if len(ps.main) > 0 {
		only, pos, batches = ps.main, 0, 1
	}

	for i, cmds := range ps.sets {
		if len(cmds) == 0 {
			continue
		}

		only, pos = cmds, i+1
		batches++
	}

	if batches != 1 {
		return nil, 0
	}

	return only, pos
}

// queue adds the commands of the plan to the pipelines.
func (p *Provider) queue(ctx context.Context, pipelines *pipes, lookups []segment.Lookup, scr *plan) {
	for i := range scr.groups {
		grp := &scr.groups[i]

		pipelines.beginSet()

		start := len(scr.args)

		if p.script && grp.cfg.checked() {
			// one command that checks the key and the ids together, atomically, and that a cluster routes by its key
			scr.args = append(scr.args, p.scriptCommand(true), ScriptSHA, 1, grp.cfg.keyAny)
			grp.scripted = true
		} else {
			scr.args = append(scr.args, "smismember", grp.cfg.keyAny)
		}

		for _, idx := range grp.idx {
			scr.args = append(scr.args, lookups[idx].ID)
		}

		grp.members = pipelines.doSet(ctx, scr.take(start))

		if grp.cfg.checked() && !grp.scripted {
			start = len(scr.args)
			scr.args = append(scr.args, "exists", grp.cfg.keyAny)
			grp.exists = pipelines.doSet(ctx, scr.take(start))
		}
	}

	for i := range scr.keys {
		step := &scr.keys[i]
		look := &lookups[step.idx]

		start := len(scr.args)
		scr.args = append(scr.args, "exists", p.segs[look.Segment].key+look.ID)
		step.cmd = pipelines.doMain(ctx, scr.take(start))
	}
}

// scriptCommand is the name of the command that runs the script: by its SHA or with its text, read-only when Init
// found that the store has the read-only commands.
func (p *Provider) scriptCommand(bySHA bool) string {
	switch {
	case bySHA && p.roScript.Load():
		return "evalsha_ro"
	case bySHA:
		return "evalsha"
	case p.roScript.Load():
		return "eval_ro"
	}

	return "eval"
}

// loadScripts sends again, with the text of the script, the commands that the store refused with NOSCRIPT, in one
// more pipeline. The store caches the script when it runs it, so this happens once for a store that was restarted
// or flushed. It returns true when it sent the pipeline, and the error of that pipeline.
func (p *Provider) loadScripts(ctx context.Context, lookups []segment.Lookup, scr *plan) (bool, error) {
	var pipe redis.Pipeliner

	for i := range scr.groups {
		grp := &scr.groups[i]
		if !grp.scripted || !redis.HasErrorPrefix(grp.members.Err(), "NOSCRIPT") {
			continue
		}

		if pipe == nil {
			pipe = p.client.Pipeline()
		}

		start := len(scr.args)
		scr.args = append(scr.args, p.scriptCommand(false), Script, 1, grp.cfg.keyAny)

		for _, idx := range grp.idx {
			scr.args = append(scr.args, lookups[idx].ID)
		}

		grp.members = pipe.Do(ctx, scr.take(start)...)
	}

	if pipe == nil {
		return false, nil
	}

	_, err := pipe.Exec(ctx) // the error of each command is on the command too
	if err != nil {
		return true, fmt.Errorf("redis segment: script pipeline: %w", err)
	}

	return true, nil
}
