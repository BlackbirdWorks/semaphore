package flagspec

import "github.com/blackbirdworks/semaphore/pkgs/utctime"

// Rule is a targeting rule or the default rule.
type Rule struct {
	Name               *string             `json:"name,omitzero"               yaml:"name,omitempty"`
	Query              *string             `json:"query,omitzero"              yaml:"query,omitempty"`
	Variation          *string             `json:"variation,omitzero"          yaml:"variation,omitempty"`
	Percentage         map[string]float64  `json:"percentage,omitempty"        yaml:"percentage,omitempty"`
	ProgressiveRollout *ProgressiveRollout `json:"progressiveRollout,omitzero" yaml:"progressiveRollout,omitempty"`
	Disable            *bool               `json:"disable,omitempty"           yaml:"disable,omitempty"`
	OnError            *string             `json:"onError,omitzero"            yaml:"onError,omitempty"`
}

// ProgressiveRollout ramps a rule from an initial to an end step.
type ProgressiveRollout struct {
	Initial *ProgressiveRolloutStep `json:"initial,omitzero" yaml:"initial,omitempty"`
	End     *ProgressiveRolloutStep `json:"end,omitzero"     yaml:"end,omitempty"`
}

// ProgressiveRolloutStep is one end of a progressive rollout.
type ProgressiveRolloutStep struct {
	Variation  *string       `json:"variation,omitzero"   yaml:"variation,omitempty"`
	Percentage *float64      `json:"percentage,omitempty" yaml:"percentage,omitempty"`
	Date       *utctime.Time `json:"date,omitempty"       yaml:"date,omitempty"`
}
