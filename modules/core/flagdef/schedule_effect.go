package flagdef

import (
	"reflect"
	"time"
)

// DependsOnDate reports whether the way the flag evaluates changes with the date: it has scheduled steps or an
// experimentation window. A progressive rollout also moves with the date, but continuously, with no step to announce.
func (f *InternalFlag) DependsOnDate() bool {
	return f.Scheduled != nil || f.Experimentation != nil
}

// CrossesBoundary reports whether a date of the flag lies in (from, to]: the date of a scheduled step, or the start or
// the end of an experimentation window (the flag's own or the one of a step). It reads dates only, so it is cheap
// enough to ask for every flag at every tick.
func (f *InternalFlag) CrossesBoundary(from, to time.Time) bool {
	if !to.After(from) {
		return false
	}

	inside := func(date *time.Time) bool { return date != nil && date.After(from) && !date.After(to) }

	if f.Experimentation != nil && (inside(f.Experimentation.Start) || inside(f.Experimentation.End)) {
		return true
	}

	if f.Scheduled == nil {
		return false
	}

	for i := range *f.Scheduled {
		step := &(*f.Scheduled)[i]
		if inside(step.Date) {
			return true
		}

		if step.Experimentation != nil && (inside(step.Experimentation.Start) || inside(step.Experimentation.End)) {
			return true
		}
	}

	return false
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

	return reflect.DeepEqual(&one, &other)
}
