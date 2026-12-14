package bootstrap

// StoreRetry is the `retry` block of a redis or valkey connection. On a valkey connection a block that is present
// turns the network retry of valkey-go on (a read is sent again after a network error). On both kinds it sets how the
// flag source reads a batch of keys again when a value grew while it was read (between the question of its length and
// its read). Attempts and Backoff govern that re-read only: valkey-go takes neither a count nor a fixed pause for its
// network retry, and go-redis has its own `maxRetries`. Segments and exporters on the connection share the client, so
// they get the network retry and ignore the two settings. It is not the `retry` of the AWS connections, whose
// maxAttempts counts the first try.
type StoreRetry struct {
	// Attempts is how many times the batch is read again after the first try, from 0 to 10. Unset means 3. With 0
	// the batch is not read again, and the network retry of a valkey connection is off as well.
	Attempts *int `json:"attempts,omitempty" validate:"omitempty,min=0,max=10" yaml:"attempts,omitempty"`
	// Backoff is the pause between two tries, at most 10s. Unset means none. The pause ends at once when the pass is
	// cancelled or runs out of time, so the tries never outlast it.
	Backoff *Duration `json:"backoff,omitempty" validate:"omitempty,max=10s" yaml:"backoff,omitempty"`
}

// NetworkRetry tells whether the client of the connection retries after a network error: the block is present and
// does not say attempts 0. A nil block is off.
func (r *StoreRetry) NetworkRetry() bool {
	return r != nil && (r.Attempts == nil || *r.Attempts > 0)
}
