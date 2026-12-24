package resolver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// SetVersion tells the resolver the current version of a segment. A token that differs from the current one starts a
// new generation: cached answers fetched under an earlier generation become misses (they are not flushed: they age
// out of the LRU), also when the token is one that the segment had before, and the calls in flight for the segment
// are detached, so their answers are not cached and a caller that comes after asks the store again. The same token
// changes nothing. It reports whether the version changed; a segment that is unknown to the resolver or has no cache
// is ignored.
//
// It is the seam of change detection: [Resolver.RefreshVersions] calls it with what a versioner reports, and a
// [segment.ChangeNotifier] consumer calls it with a pushed change.
func (r *Resolver) SetVersion(name, token string) bool {
	return r.install(name, token, nil)
}

// install sets the version; when gen is not nil it does so only if the generation is still *gen.
func (r *Resolver) install(name, token string, gen *uint64) bool {
	return installOn((*r.states.Load())[name], token, gen)
}

// installOn sets the version of one segment object. A token that was read for an object that a reload has replaced is
// installed on that object only, so the new object never carries a version that was read for the old definition.
func installOn(sst *segState, token string, gen *uint64) bool {
	if sst == nil || sst.cache == nil {
		return false
	}

	sst.mu.Lock()
	defer sst.mu.Unlock()

	if gen != nil && sst.cache.Generation() != *gen {
		return false // a newer change arrived while the version was being read: it wins
	}

	sst.followed = true

	return sst.setVersionLocked(token)
}

// forgetOn handles a segment whose version was followed and is now gone (the writer's metadata item was deleted or
// reset): that is a change, so the cache and the held set are dropped once, and the segment goes on as one that nothing
// tells the changes of (the time-to-live bounds it). A segment that was never followed, or that is already forgotten,
// drops nothing. It reports whether it dropped.
func forgetOn(sst *segState, gen uint64) bool {
	if sst == nil || sst.cache == nil {
		return false
	}

	sst.mu.Lock()
	defer sst.mu.Unlock()

	if !sst.followed || sst.cache.Generation() != gen {
		return false
	}

	sst.followed = false

	return sst.setVersionLocked(segment.AbsentVersion)
}

// setVersionLocked sets the version of the cache and, when it changed, starts the new generation. The caller holds mu.
func (s *segState) setVersionLocked(token string) bool {
	if !s.cache.SetVersion(token) {
		return false
	}

	s.epoch.Add(1)
	s.flights = make(map[string]*flight)
	s.notLoadedUntil = time.Time{}
	s.dropHeld() // a changed version means a changed set: it is read again at the next step

	return true
}

// rotateAfterCursor starts the pass after the name that the previous pass attempted last, so that when reads hang or
// the budget of a pass runs out, the names at the end of the order get their turn in a later pass instead of always
// starving behind the same first names. The order stays sorted, only the start moves.
func (r *Resolver) rotateAfterCursor(sorted []string) []string {
	last := r.versionCursor.Load()
	if last == nil {
		return sorted
	}

	start, _ := slices.BinarySearch(sorted, *last)
	if start < len(sorted) && sorted[start] == *last {
		start++
	}

	return append(slices.Clone(sorted[start:]), sorted[:start]...)
}

// RefreshVersions is one step of the version watcher, driven by the caller off the request path (the resolver has no
// timer): it asks versioner for the version of each segment that has [SegmentOptions.Versioned] set, in name order
// rotated to start after the segment that the previous pass attempted last, and applies it. A pass cut short therefore
// does not starve the same names; a pass that completes reads every name once, from that start (so the order of the
// joined errors can differ from one pass to the next).
//
// Passes are meant to be serial (one caller drives them). Overlapping passes are safe: the cursor is last-writer-wins,
// so two passes may start at the same name and a name may be read twice, but every pass stores the name it is about to
// read, so no name is skipped for ever.
//
// It is admitted like a lookup: after Shutdown it returns [ErrClosed], and Shutdown waits for a step in flight. A
// version that was read while a newer one was set (a push, another refresh) is dropped, the newer one wins. A segment
// whose version cannot be read keeps its current version (the time-to-live is the fallback); the errors of all such
// segments are joined, and the step goes on after one.
func (r *Resolver) RefreshVersions(ctx context.Context, versioner segment.Versioner) error {
	leave, err := r.enter()
	if err != nil {
		return err
	}
	defer leave()

	states := *r.states.Load()
	names := make([]string, 0, len(states))

	for name, sst := range states {
		if sst.opts.Versioned {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	names = r.rotateAfterCursor(names)

	var errs []error

	for i, name := range names {
		ctxErr := ctx.Err()
		if ctxErr != nil {
			for _, skipped := range names[i:] {
				errs = append(errs, fmt.Errorf("segment %q: %w", skipped, ctxErr))
			}

			break
		}

		// Skip any segment that was removed or replaced earlier in this pass: a replacement belongs to the new binding
		// (which carries its own matching versioner), so reading it with this pass's versioner could read the old key
		// and stamp the new cache.
		sst := states[name]
		if cur := (*r.states.Load())[name]; cur != sst || !cur.opts.Versioned {
			continue
		}

		r.versionCursor.Store(&name)

		err = r.refreshSegmentVersion(ctx, versioner, sst, name)
		if err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (r *Resolver) refreshSegmentVersion(
	ctx context.Context, versioner segment.Versioner, sst *segState, name string,
) error {
	var gen uint64
	if sst.cache != nil {
		gen = sst.cache.Generation()
	}

	// each read is bound by the call timeout of the resolver, as a lookup of the same store is: the pass above bounds
	// the whole step, and one slow read does not use up the budget of the next
	readCtx, cancel := segment.WithBudget(ctx, r.timeout)
	token, readErr := versioner.Version(readCtx, name)

	cancel()

	if errors.Is(readErr, segment.ErrNoVersion) {
		// nothing tells a change for this segment (a hand-managed one): the time-to-live bounds it. A version that
		// was followed and is now gone is a change: forgetOn drops the answers once.
		forgetOn(sst, gen)

		return nil
	}

	if errors.Is(readErr, segment.ErrUnsupportedFormat) {
		return nil
	}

	if readErr != nil {
		return fmt.Errorf("segment %q version: %w", name, readErr)
	}

	installOn(sst, token, &gen)

	return nil
}
