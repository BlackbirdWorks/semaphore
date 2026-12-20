package flagdef

import (
	"slices"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// ExperimentationRollout is the time window (Start and End) during which the experimentation of the flag runs.
// Outside this window the flag serves its default value.
type ExperimentationRollout struct {
	// Start is the starting time of the experimentation
	Start *flagspec.UTCTime `json:"start,omitempty" toml:"start,omitempty" yaml:"start,omitempty"`

	// End is the ending time of the experimentation
	End *flagspec.UTCTime `json:"end,omitempty" toml:"end,omitempty" yaml:"end,omitempty"`
}

// endsBeforeItStarts reports a window that no instant is inside of: the end is before the start. GO Feature Flag
// accepts such a window (it has no check of it) and never has the flag active inside it, so it is a warning, never a
// refusal.
func (e *ExperimentationRollout) endsBeforeItStarts() bool {
	return e != nil && e.Start != nil && e.End != nil && e.End.Before(e.Start.Time)
}

// Warnings lists what is wrong with the time settings of the flag, although it is accepted as GO Feature Flag accepts
// it: an experimentation window whose end is before its start (no instant is inside of it, so the flag serves its
// default value all the time), a scheduled step without a date (it never applies) and a progressive rollout whose end
// date is not after its initial date (the rule has no rollout to follow, and GO Feature Flag fails each evaluation of
// it the same way). The window is the one the flag has after the steps of each instant: the steps are merged in date
// order, the way the engine applies them (steps with the same date apply together), so a step that sets only a start
// or only an end is checked against the ends it inherits. The texts hold no flag content: only the settings of the
// time window. The list is empty for a flag with no such problem; it is read when the status of a loaded flag file is
// built, so it is reported once for each change of the file and never logged again at each reload.
func (f *InternalFlag) Warnings() []string {
	var out []string

	effective := ExperimentationRollout{}

	if f.Experimentation != nil {
		effective = *f.Experimentation
	}

	out = appendReversedWindow(out, "experimentation", f.Experimentation)
	out = append(out, f.rulesWarnings("")...)

	if f.Scheduled == nil {
		return out
	}

	steps := *f.Scheduled
	order := make([]int, 0, len(steps))

	for i := range steps {
		if steps[i].Date == nil {
			out = append(out, steps[i].rulesWarnings("scheduledRollout["+strconv.Itoa(i)+"].")...)
			out = append(out, "scheduledRollout["+strconv.Itoa(i)+"]: the step has no date: it never applies")

			continue
		}

		order = append(order, i)
	}

	slices.SortStableFunc(order, func(a, b int) int { return steps[a].Date.Compare(steps[b].Date.Time) })

	merged := f.DeepCopy()

	for start := 0; start < len(order); {
		end := start + 1
		for end < len(order) && steps[order[end]].Date.Equal(steps[order[start]].Date.Time) {
			end++
		}

		before := merged.reversedRollouts()
		touched := touchedRules{names: map[string]struct{}{}}

		for _, index := range order[start:end] {
			merged.applyScheduledStep(&steps[index])
			touched.add(&steps[index])
		}

		out = append(
			out,
			merged.touchedRolloutWarnings("scheduledRollout["+strconv.Itoa(order[end-1])+"].", &touched, before)...)

		if touched := mergeWindows(&effective, steps, order[start:end]); touched >= 0 {
			out = appendReversedWindow(out, "scheduledRollout["+strconv.Itoa(touched)+"].experimentation", &effective)
		}

		start = end
	}

	return out
}

// mergeWindows merges the experimentation of the steps (indexes into steps, in apply order) into the window, and
// returns the index of the last step that set one, or -1.
func mergeWindows(window *ExperimentationRollout, steps []ScheduledStep, group []int) int {
	touched := -1

	for _, i := range group {
		step := steps[i].Experimentation
		if step == nil {
			continue
		}

		if step.Start != nil {
			window.Start = step.Start
		}

		if step.End != nil {
			window.End = step.End
		}

		touched = i
	}

	return touched
}

// appendReversedWindow adds the text of a window whose end is before its start.
func appendReversedWindow(out []string, where string, window *ExperimentationRollout) []string {
	if !window.endsBeforeItStarts() {
		return out
	}

	return append(out, where+": the experimentation ends ("+window.End.UTC().Format(time.RFC3339)+
		") before it starts ("+window.Start.UTC().Format(time.RFC3339)+"): no instant is inside the window")
}
