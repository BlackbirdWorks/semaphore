package flagdef

import (
	"log/slog"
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
// accepts such a window and evaluates the flag as disabled at every date, so it is a warning, never a refusal.
func (e *ExperimentationRollout) endsBeforeItStarts() bool {
	return e != nil && e.Start != nil && e.End != nil && e.End.Before(*e.Start)
}

// warnExperimentationWindows logs a warning for each time setting of the flag that has no effect the way it was meant:
// an experimentation window (the flag's own and the ones its scheduled steps set) whose end is before its start, which
// disables the flag at every date, and a scheduled step without a date, which never applies. The flag is still
// accepted, as GO Feature Flag accepts it.
func (s *Service) warnExperimentationWindows(flag *InternalFlag) {
	warn := func(where string, window *ExperimentationRollout) {
		if !window.endsBeforeItStarts() {
			return
		}

		s.logger.Warn("the experimentation ends before it starts: the flag is disabled at every date",
			slog.String("where", where),
			slog.Time("start", *window.Start),
			slog.Time("end", *window.End),
		)
	}

	warn("experimentation", flag.Experimentation)

	if flag.Scheduled == nil {
		return
	}

	for i := range *flag.Scheduled {
		if (*flag.Scheduled)[i].Date == nil {
			s.logger.Warn("the scheduled step has no date: it never applies",
				slog.String("where", "scheduledRollout["+strconv.Itoa(i)+"]"))
		}

		warn("scheduledRollout["+strconv.Itoa(i)+"].experimentation", (*flag.Scheduled)[i].Experimentation)
	}
}
