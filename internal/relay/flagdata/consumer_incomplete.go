package flagdata

import (
	"context"
	"log/slog"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// startCutDetail is the cause of a place whose first read the start deadline cut.
const startCutDetail = "the read took longer than the start deadline allowed"

// expire ends the wait of the first pull when its bound is over. A place that was never read keeps the relay not ready,
// and the owner is told (the relay stops with the error). The consumer goes on reading: a later pass that reads the
// place makes the relay ready, when nobody stopped it. When every place was read or restored from the cache directory
// the relay is ready at the bound, without the live listing of the places that have not answered.
func (c *Consumer) expire(ctx context.Context) {
	if c.pulled || c.timedOut {
		return
	}

	c.timedOut = true

	// told here and not with a generation: the one of what is there now can be refused
	c.mu.Lock()
	c.stats.StartTimedOut = true
	c.mu.Unlock()

	if c.lastPass == nil {
		// no look ended at all: nothing was listed, and every place is waited for
		last := &flagsource.Event{
			Kind:       flagsource.KindPass,
			Waiting:    slices.Clone(c.cfg.Expected),
			Incomplete: scopesAsIncomplete(c.cfg.Expected),
		}

		c.decide(ctx, last, false)
	}

	if len(c.neverRead) == 0 {
		c.readyAtBound(ctx)

		return
	}

	c.noteTimeout(ctx)

	if c.cfg.OnStartFailed != nil {
		c.cfg.OnStartFailed(
			ctx,
			&StartError{
				Sources: waitingOf(incompleteOf(scopesAsIncomplete(c.neverRead))),
				Details: firstOf(c.startCauses(), maxWaiting),
			},
		)
	}
}

// startCauses is the cause of each place that was never read when the start bound is over, in one form whichever came
// first, the pass of the read that the bound cut or the timer of the bound: the causes that the passes told, except a
// timeout (the bound is that timeout), then one cut cause for each place that has none. The start error and the line of
// the start timeout both take it.
func (c *Consumer) startCauses() []IncompleteSource {
	timeout := string(flagsource.ReasonTimeout)
	out := make([]IncompleteSource, 0, len(c.unread)+len(c.neverRead))

	for _, cause := range c.unread {
		if cause.Reason != timeout {
			out = append(out, cause)
		}
	}

	for _, place := range c.neverRead {
		if !slices.ContainsFunc(out, func(cause IncompleteSource) bool { return cause.Source == place.String() }) {
			out = append(out, IncompleteSource{Source: place.String(), Reason: timeout, Detail: startCutDetail})
		}
	}

	return out
}

// unreadOf lists the never-read places that have reported a failure: the places of the pass that it could not list and
// that overlap a never-read place (a place that only waits for its first look is not one), and the never-read places
// whose flag set files none could be read.
func (c *Consumer) unreadOf(event *flagsource.Event) []IncompleteSource {
	var out []IncompleteSource

	for _, inc := range event.Incomplete {
		if slices.Contains(event.Waiting, inc.Scope) {
			continue
		}

		if slices.ContainsFunc(c.neverRead, func(place flagsource.Scope) bool { return sameSource(place, inc.Scope) }) {
			out = append(out, incompleteOf([]flagsource.Incomplete{inc})...)
		}
	}

	for _, place := range c.neverRead {
		if unt := c.firstRefused(place); unt != nil {
			out = append(out, IncompleteSource{
				Source: place.String(), Reason: string(unt.reason),
				Detail: "no flag set file of the place could be read: " + unt.err.Error(),
			})
		}
	}

	return out
}

// firstRefused is the first flag set file (by name) of a place whose definitions the store could not give, nil when the
// place is not in that state: see [Consumer.refused].
func (c *Consumer) firstRefused(place flagsource.Scope) *unit {
	if !c.refused(place) {
		return nil
	}

	var first *unit

	for ref, unt := range c.units {
		if place.Contains(ref) && (first == nil || unt.origin < first.origin) {
			first = unt
		}
	}

	return first
}

// refused tells whether the place holds flag set files and the store could give none of their definitions. A definition
// that was read counts as a read of the place, whatever happened to the flag files it names.
func (c *Consumer) refused(place flagsource.Scope) bool {
	var found bool

	for ref, unt := range c.units {
		if !place.Contains(ref) {
			continue
		}

		if unt.kind != ProblemUnreadable || unt.defRead {
			return false
		}

		found = true
	}

	return found
}

// noteIncomplete logs the places that could not be listed, once until the set changes. A failure of a place that was
// never read is an error (the relay is not ready until it is read once); any other is a warning.
func (c *Consumer) noteIncomplete(ctx context.Context) {
	var sig strings.Builder

	// a place that has not ended its first look is not a failure: it is told by the status, and by the start bound
	reported := slices.DeleteFunc(slices.Clone(c.incomplete), func(inc IncompleteSource) bool {
		return slices.ContainsFunc(
			c.waiting,
			func(scope flagsource.Scope) bool { return scope.String() == inc.Source },
		) ||
			slices.ContainsFunc(c.unread, func(un IncompleteSource) bool { return un.Source == inc.Source })
	})

	for _, inc := range reported {
		_, _ = sig.WriteString(inc.Source + ":" + inc.Reason + ";")
	}

	_, _ = sig.WriteString("|")

	for _, inc := range c.unread {
		_, _ = sig.WriteString(inc.Source + ":" + inc.Reason + ";")
	}

	if sig.String() == c.lastIncomplete {
		return
	}

	c.lastIncomplete = sig.String()

	for _, inc := range c.unread {
		if c.boundIsOver() {
			// the line of the bound follows and names this source with this cause: one error for one cause
			break
		}

		if c.timeoutLogged && inc.Reason == string(flagsource.ReasonTimeout) {
			// the line of the bound named this source with this cause already: one error for one cause
			continue
		}

		c.log.LogAttrs(
			ctx,
			slog.LevelError,
			"flag data: a flag source cannot be read and has never been read: the relay is not ready until it is read once "+
				"(check the access of its connection)",
			slog.String("source", inc.Source),
			slog.String("reason", inc.Reason),
			slog.String("detail", inc.Detail),
		)
	}

	for _, inc := range reported {
		c.log.LogAttrs(ctx, slog.LevelWarn, "flag data: a source could not be listed, its flag sets stay as they are",
			slog.String("source", inc.Source), slog.String("reason", inc.Reason), slog.String("detail", inc.Detail))
	}
}
