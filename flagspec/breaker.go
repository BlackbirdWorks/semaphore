package flagspec

// The keys of [BreakerSettings] that a [BreakerProblem] names.
const (
	BreakerKeyFailures = "failures"
	BreakerKeyCooldown = "cooldown"
)

// BreakerSettings are the settings of the circuit breaker of lookup segments: the bootstrap file gives them for every
// segment (segments.resolver.default.breaker) and a segment overrides the keys it writes. A key that is left out is
// inherited: from the bootstrap file, then from the built-in default (on, 5, 10s).
type BreakerSettings struct {
	// Enabled turns the breaker on or off. Default true.
	Enabled *bool `json:"enabled,omitempty" yaml:"enabled,omitempty"`
	// Failures is the number of consecutive failed calls that open the breaker, 1 or more.
	Failures *int `json:"failures,omitempty" jsonschema:"minimum=1" yaml:"failures,omitempty"`
	// Cooldown is how long the breaker stays open before one probe, a duration such as "10s".
	Cooldown *Duration `json:"cooldown,omitempty" yaml:"cooldown,omitempty"`
}

// BreakerProblem is one setting of a [BreakerSettings] that is not allowed.
type BreakerProblem struct {
	// Key is the key of the setting, one of the BreakerKey constants.
	Key string
	// Reason says what is wrong.
	Reason string
}

// Problems checks the settings that decoding cannot refuse (a value built in Go): failures is 1 or more and cooldown
// is above zero. A key that is not written is not checked.
func (b *BreakerSettings) Problems() []BreakerProblem {
	var problems []BreakerProblem

	if b.Failures != nil && *b.Failures < 1 {
		problems = append(problems, BreakerProblem{Key: BreakerKeyFailures, Reason: "must be at least 1"})
	}

	if b.Cooldown != nil && *b.Cooldown <= 0 {
		problems = append(problems, BreakerProblem{Key: BreakerKeyCooldown, Reason: "must be above 0"})
	}

	return problems
}
