package flagdef

import (
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// Flag is a feature flag that can be evaluated.
type Flag interface {
	// Value is returning the Value associate to the flag
	Value(
		flagName string,
		evaluationContext ffcontext.Context,
		flagContext Context,
	) (any, ResolutionDetails)

	// GetVersion is the getter for the field Version
	// Default: 0.0
	GetVersion() string

	// IsTrackEvents is the getter of the field TrackEvents
	// Default: true
	IsTrackEvents() bool

	// IsDisable is the getter for the field Disable
	// Default: false
	IsDisable() bool

	// GetVariationValue return the value of variation from his name
	GetVariationValue(name string) any

	// GetMetadata return the metadata associated to the flag
	GetMetadata() map[string]any

	// Internal returns the internal flag that this flag is or wraps (a wrapper carries, for example, the signature of
	// the segments the flag uses): the notifiers read the flag inside. It is nil for a flag that has none.
	Internal() *InternalFlag

	// InProcessForm is the flag as a change notice carries it to an in-process provider: a flag whose rules use
	// segments is shown in its refused form (see [InternalFlag.ServedRefused]), as the configuration route serves
	// it. It tells false for a flag that is shown as it is.
	InProcessForm() (*InternalFlag, bool)
}
