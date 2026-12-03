package flagdef

import (
	"log/slog"
	"slices"
	"strconv"
	"time"
)

// ExperimentationRollout is the time window (Start and End) during which the experimentation of the flag runs.
// Outside this window the flag serves its default value.
type ExperimentationRollout struct {
	// Start is the starting time of the experimentation
	Start *time.Time `json:"start,omitempty" toml:"start,omitempty" yaml:"start,omitempty"`

	// End is the ending time of the experimentation
	End *time.Time `json:"end,omitempty" toml:"end,omitempty" yaml:"end,omitempty"`
}

// endsBeforeItStarts reports a window that no instant is inside of: the end is before the start. GO Feature Flag
// accepts such a window and never has the flag active inside it, so it is a warning, never a refusal.
func (e *ExperimentationRollout) endsBeforeItStarts() bool {
	return e != nil && e.Start != nil && e.End != nil && e.End.Before(*e.Start)
}

// warnExperimentationWindows logs a warning for each time setting of the flag that has no effect the way it was meant:
// an experimentation window whose end is before its start, which no instant is inside of, and a scheduled step without
// a date, which never applies. The window is the one the flag has after each step that sets one: the steps are merged
// in date order, the way the engine applies them, so a step that sets only a start or only an end is checked against
// the ends it inherits. The flag is still accepted, as GO Feature Flag accepts it.
func (s *Service) warnExperimentationWindows(flag *InternalFlag) {
	warn := func(where string, window *ExperimentationRollout) {
		if !window.endsBeforeItStarts() {
			return
		}

		s.logger.Warn("the experimentation ends before it starts: no instant is inside the window",
			slog.String("where", where),
			slog.Time("start", *window.Start),
			slog.Time("end", *window.End),
		)
	}

	effective := ExperimentationRollout{}

	if flag.Experimentation != nil {
		effective = *flag.Experimentation
	}

	warn("experimentation", flag.Experimentation)

	if flag.Scheduled == nil {
		return
	}

	steps := *flag.Scheduled
	order := make([]int, 0, len(steps))

	for i := range steps {
		if steps[i].Date == nil {
			s.logger.Warn("the scheduled step has no date: it never applies",
				slog.String("where", "scheduledRollout["+strconv.Itoa(i)+"]"))

			continue
		}

		order = append(order, i)
	}

	slices.SortStableFunc(order, func(a, b int) int { return steps[a].Date.Compare(*steps[b].Date) })

	// Steps with the same date apply together (a step is due or it is not), so the window is checked after the last
	// step of an instant, never between two of them.
	for pos := 0; pos < len(order); pos++ {
		touched := -1

		for {
			i := order[pos]

			if step := steps[i].Experimentation; step != nil {
				if step.Start != nil {
					effective.Start = step.Start
				}

				if step.End != nil {
					effective.End = step.End
				}

				touched = i
			}

			if pos+1 == len(order) || !steps[order[pos+1]].Date.Equal(*steps[i].Date) {
				break
			}

			pos++
		}

		if touched >= 0 {
			warn("scheduledRollout["+strconv.Itoa(touched)+"].experimentation", &effective)
		}
	}
}
