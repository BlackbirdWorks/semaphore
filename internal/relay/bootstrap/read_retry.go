package bootstrap

// ReadRetry is how a flag source of a redis or valkey connection reads a batch of keys again when a value grew while
// it was read (between the question of its length and its read). Segments do not read this way and ignore it.
type ReadRetry struct {
	// Retry is how many times the batch is read again after the first attempt, from 0 (no second attempt) to 10.
	// Unset means 3.
	Retry *int `json:"retry,omitempty" validate:"omitempty,min=0,max=10" yaml:"retry,omitempty"`
	// Backoff is the pause between two attempts, at most 10s. Unset means none. The pause ends at once when the pass
	// is cancelled or runs out of time, so the attempts never outlast it.
	Backoff *Duration `json:"backoff,omitempty" validate:"omitempty,max=10s" yaml:"backoff,omitempty"`
}
