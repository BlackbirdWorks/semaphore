package flagdef

import (
	"github.com/blackbirdworks/semaphore/flagspec"
)

// ScheduledStep is one change of the flag.
type ScheduledStep struct {
	InternalFlag `yaml:",inline"`

	Date *flagspec.UTCTime `json:"date,omitempty" toml:"date,omitempty" yaml:"date,omitempty"`
}
