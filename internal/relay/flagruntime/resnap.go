package flagruntime

import (
	"context"
)

// SnapshotChanged tells the engine that a snapshot segment holds another member set than before (a pull brought one in,
// or the segment went missing): the flag sets that use it are built again from the flags they have and the members held
// now, so what an in-process client is served follows the members. It never blocks and may be called from any
// goroutine; a burst is one wake-up, and the build of the round reads the members when it runs, so a change that comes
// while a round runs is seen by the next one.
func (e *Engine) SnapshotChanged() {
	if !e.inProcess {
		return
	}

	select {
	case e.resnap <- struct{}{}:
	default:
	}
}

// snapshotRound builds again, from the content that is running, the flag sets whose snapshot segments hold other member
// sets than the ones they were built with. It runs in the loop of the engine, in turn with the rounds of the content
// and of the bootstrap file: a reload and a refresh are never built at the same time, and the one that comes last
// reads the other's result, so the flag set that is served always matches the latest flags and the latest members. A
// round that finds no flag set to build changes nothing and stores nothing.
func (e *Engine) snapshotRound(ctx context.Context) {
	if !e.inProcess || e.running == nil || e.lastContent == nil {
		return
	}

	built, err := e.builder.buildUnindexed(ctx, e.lastContent)
	if err != nil || len(built.Rebuilt) == 0 {
		return
	}

	e.roundStats, e.roundRevision, e.roundContent, e.roundRejected = reloadStats{}, 0, false, nil

	// a veto of the BeforeSwap hook stores nothing and is logged; the next change of the members asks again
	res, _ := e.swap(ctx, &contentPlan{built: built, running: e.running}, &bootPlan{})
	if res == nil {
		return
	}

	if res.Outcome == OutcomeRejected {
		e.logRejected(ctx, res)

		return
	}

	// a flag that the new members refuse is told as a reload tells it
	e.logInProcessRefused(ctx, e.roundStats)
}
