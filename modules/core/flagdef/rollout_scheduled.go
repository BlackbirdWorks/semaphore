package flagdef

import (
	"github.com/blackbirdworks/semaphore/pkgs/utctime"
)

// ScheduledStep is one change of the flag.
type ScheduledStep struct {
	InternalFlag `yaml:",inline"`

	Date *utctime.Time `json:"date,omitempty" toml:"date,omitempty" yaml:"date,omitempty"`
}
