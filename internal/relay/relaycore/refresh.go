package relaycore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// PollResult is what the pass of a refresh found.
type PollResult struct {
	// Result is one of the Poll results of package service.
	Result string
	// Reason is empty for a pass that did not fail. For a failed one it is "error", or, for a place that waits as its
	// store asked, a sentence with the time the wait ends (RFC 3339).
	Reason string
	// Generation is the generation of the flag data after the pass.
	Generation uint64
	// Changed says that the pass left another generation than the one the call found.
	Changed bool
}

// RefreshResult is what a refresh found: the pass of the change source, and what the engine decided of the generation
// the
// pass left the flag data with.
type RefreshResult struct {
	Engine flagruntime.Reload
	Poll   PollResult
	// Running is the generation the relay serves when the call returns: the one of the decision when it was applied,
	// the last known good when it was rejected.
	Running uint64
}

// Refresh looks at the sources now, through the loop that looks on schedule, then waits until the engine has decided
// the
// generation the pass left: what the relay serves is known when it returns. Calls that arrive together share one pass,
// and ctx bounds both waits.
func (c *Core) Refresh(ctx context.Context) (RefreshResult, error) {
	return c.refreshPlaces(ctx, nil, false)
}

// RefreshFlagSet is [Core.Refresh] for one flag set ([flagruntime.PublicName] for the one that serves without a key):
// it looks at the places that hold the flag set files of the flag set, and at no other. A flag set whose files no
// running place lists is looked for in every place.
func (c *Core) RefreshFlagSet(ctx context.Context, flagSet string) (RefreshResult, error) {
	docs := c.holder.Load().Status.DocsOf(flagSet)
	listed := c.data.Status().SetFiles
	files := make([]flagsource.Ref, 0, len(docs))

	for _, doc := range docs {
		if ref, ok := listed[doc]; ok {
			files = append(files, ref)
		}
	}

	return c.refreshPlaces(ctx, files, true)
}

// refreshPlaces looks at the places that hold the files, or at every place; a scoped look keeps the interval of each
// place (see [polling.Source.RefreshFiles]), the look of [Core.Refresh] does not.
func (c *Core) refreshPlaces(ctx context.Context, files []flagsource.Ref, scoped bool) (RefreshResult, error) {
	c.mu.Lock()
	running := c.phase == phaseRunning
	c.mu.Unlock()

	if !running {
		return RefreshResult{}, service.ErrNotPolling
	}

	c.refreshing.Add(1)
	defer c.refreshing.Add(-1)

	before := c.data.Status().Generation

	var passErr error
	if scoped {
		passErr = c.poll.RefreshFiles(ctx, files)
	} else {
		passErr = c.poll.Refresh(ctx)
	}

	if passErr != nil && ctx.Err() != nil {
		return RefreshResult{}, fmt.Errorf("refresh: %w", passErr)
	}

	poll := PollResult{Result: service.PollNotModified}

	if passErr != nil {
		poll = PollResult{Result: service.PollError, Reason: "error"}
	}

	if waiting, ok := errors.AsType[*polling.WaitingError](passErr); ok {
		poll.Reason = "waiting, as the store asked, until " + waiting.Until.UTC().Format(time.RFC3339)
	}

	// the end of the pass is handled by the flag data on its own goroutine: wait for it, also when a place of the pass
	// failed (the pass was delivered, and what it left incomplete is what the status says); a stopped source delivers
	// nothing more
	if errors.Is(passErr, polling.ErrStopped) {
		return RefreshResult{}, service.ErrNotPolling
	}

	err := c.data.Await(ctx, c.src.Stats().Reports)
	if err != nil {
		return RefreshResult{}, fmt.Errorf("refresh: %w", err)
	}

	status := c.data.Status()
	poll.Generation, poll.Changed = status.Generation, status.Generation != before

	if poll.Changed && poll.Result == service.PollNotModified {
		poll.Result = service.PollUpdated
	}

	// the decision and the generation served come as one: a swap after the decision does not mix them
	decided, err := c.engine.AwaitDecision(ctx, status.Revision)
	if err != nil {
		return RefreshResult{}, fmt.Errorf("refresh: %w", err)
	}

	return RefreshResult{Poll: poll, Engine: decided.Reload, Running: decided.Running}, nil
}

// refreshWaiting is the number of refresh calls that wait.
func (c *Core) refreshWaiting() int { return int(c.refreshing.Load()) }
