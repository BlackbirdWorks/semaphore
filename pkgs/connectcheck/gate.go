package connectcheck

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrStartCheck is wrapped by the error of the start when the check of a gated connection did not pass.
var ErrStartCheck = errors.New("the start-up check did not pass")

// Gate holds the readiness of the relay until the checks of the gated connections ended. It never starts a check:
// [Run] does, and the results come in through [Gate.Record].
type Gate struct {
	gated map[string]bool
	left  map[string]int
	mu    sync.Mutex
}

// NewGate gates the connections named in names (startup: wait) that have a check among the targets. It returns the
// gate and the targets, in which each gated check is bounded by bound (the start timeout of the relay) instead of the
// connect timeout of its connection. A connection without a check is not gated. The targets are not changed.
func NewGate(targets []Target, names map[string]bool, bound time.Duration) (*Gate, []Target) {
	gate := &Gate{gated: map[string]bool{}, left: map[string]int{}}
	out := make([]Target, len(targets))

	for i := range targets {
		out[i] = targets[i]

		if !names[targets[i].Name] || targets[i].Check == nil {
			continue
		}

		gate.gated[targets[i].Name] = true
		gate.left[targets[i].Name]++
		out[i].Bound = bound
		out[i].Gated = true
	}

	return gate, out
}

// Record notes the result of a check. It returns the error of the start when the check failed on a gated
// connection, nil otherwise.
func (g *Gate) Record(res *Result) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if !g.gated[res.Name] {
		return nil
	}

	if res.Result == ResultFailed {
		// the gate stays closed: the start fails, and the probes must not answer 200 meanwhile
		return fmt.Errorf(
			"connection %q (%s at %s) did not connect, error=%s: %w: %s",
			res.Name, res.Kind, res.Endpoint, res.Class, ErrStartCheck, Cause(res.Class),
		)
	}

	if g.left[res.Name] > 0 {
		g.left[res.Name]--
	}

	if g.left[res.Name] == 0 {
		delete(g.left, res.Name)
	}

	return nil
}

// Waiting is true while a gated check has not ended.
func (g *Gate) Waiting() bool {
	if g == nil {
		return false
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	return len(g.left) > 0
}
