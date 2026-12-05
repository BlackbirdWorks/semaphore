package flagdef

import (
	"time"

	"github.com/google/go-cmp/cmp"
)

// DependsOnDate reports whether the way the flag evaluates changes with the date: it has scheduled steps or an
// experimentation window. A progressive rollout also moves with the date, but continuously, with no step to announce.
func (f *InternalFlag) DependsOnDate() bool {
	return f.Scheduled != nil || f.Experimentation != nil
}

// CrossesBoundary reports whether a date of the flag lies in [from, to]: the date of a scheduled step, or the start or
// the end of an experimentation window (the flag's own or the one of a step). Both ends count: a step is due at its
// date, so it is in effect at "from" when its date is "from", and an experimentation window that ends at "from" is
// still open at "from" and closed just after; whether the flag is served differently is for
// [InternalFlag.ChangedBetween]. It reads dates only, so it is cheap.
func (f *InternalFlag) CrossesBoundary(from, until time.Time) bool {
	if until.Before(from) {
		return false
	}

	found := false

	f.Boundaries(func(date time.Time) {
		if !date.Before(from) && !date.After(until) {
			found = true
		}
	})

	return found
}

// Boundaries calls add with each date at which the flag may be served differently: the date of each scheduled step, and
// the start and the end of the experimentation window of the flag and of its steps.
func (f *InternalFlag) Boundaries(add func(time.Time)) {
	each := func(window *ExperimentationRollout) {
		if window == nil {
			return
		}

		if window.Start != nil {
			add(*window.Start)
		}

		if window.End != nil {
			add(*window.End)
		}
	}

	each(f.Experimentation)

	if f.Scheduled == nil {
		return
	}

	for i := range *f.Scheduled {
		step := &(*f.Scheduled)[i]
		if step.Date != nil {
			add(*step.Date)
		}

		each(step.Experimentation)
	}
}

// EffectiveAt is the flag as it is served at the date: with the scheduled steps that are due applied (the flag itself
// when it has none). The result is shared and read only.
func (f *InternalFlag) EffectiveAt(svc *Service, at time.Time) (*InternalFlag, error) {
	return f.applyScheduledRolloutSteps(svc, at)
}

// ChangedBetween reports whether the flag is served differently at the two dates: a scheduled step that is due at the
// later date and not at the earlier one changes what the flag does, or the experimentation window opens or closes in
// between. A step that is due but sets nothing that differs is no change. It returns the flag as it is served at each
// date (shared, read only). An error of the build of a step is no change: the evaluations of the flag fail the same
// way before and after.
func (f *InternalFlag) ChangedBetween(svc *Service, earlier, later time.Time) (*InternalFlag, *InternalFlag, bool) {
	before, errBefore := f.EffectiveAt(svc, earlier)
	after, errAfter := f.EffectiveAt(svc, later)

	if errBefore != nil || errAfter != nil {
		return nil, nil, false
	}

	if before.isExperimentationOver(earlier) != after.isExperimentationOver(later) {
		return before, after, true
	}

	return before, after, before != after && !sameServed(before, after)
}

// sameServed reports whether two flags built from the steps that are due are served the same: the merge of a step
// leaves an empty list of rules where the flag had none, which is no difference.
func sameServed(left, right *InternalFlag) bool {
	one, other := *left, *right

	if one.Rules != nil && len(*one.Rules) == 0 {
		one.Rules = nil
	}

	if other.Rules != nil && len(*other.Rules) == 0 {
		other.Rules = nil
	}

	return cmp.Equal(&one, &other)
}
