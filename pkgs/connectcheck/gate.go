package connectcheck

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrStartCheck is wrapped by the error of the start when a check of a [ModeFail] connection did not pass.
var ErrStartCheck = errors.New("the start-up check did not pass")

// Mode is what the start does with a connection whose check did not pass.
type Mode int

// The modes of a gated connection.
const (
	// ModeWait holds the gate until every check of the connection ended; a check that failed is only logged.
	ModeWait Mode = iota + 1
	// ModeFail is like [ModeWait], and a check that failed is an error of the start.
	ModeFail
)

// Gate holds the readiness of the relay until the checks of the gated connections ended. It never starts a check:
// [Run] does, and the results come in through [Gate.Record].
type Gate struct {
	modes map[string]Mode
	left  map[string]int
	mu    sync.Mutex
}

// NewGate gates the connections of modes that have a check among the targets. It returns the gate and the targets, in
// which each gated check is bounded by bound (the start timeout of the relay) instead of the connect timeout of its
// connection. A connection without a check is not gated. The targets are not changed.
func NewGate(targets []Target, modes map[string]Mode, bound time.Duration) (*Gate, []Target) {
	gate := &Gate{modes: map[string]Mode{}, left: map[string]int{}}
	out := make([]Target, len(targets))

	for i := range targets {
		out[i] = targets[i]

		mode, gated := modes[targets[i].Name]
		if !gated || targets[i].Check == nil {
			continue
		}

		gate.modes[targets[i].Name] = mode
		gate.left[targets[i].Name]++
		out[i].Bound = bound
	}

	return gate, out
}

// Record notes the result of a check. It returns the error of the start when the check failed on a connection of
// [ModeFail], nil otherwise.
func (g *Gate) Record(res *Result) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	mode, gated := g.modes[res.Name]
	if !gated {
		return nil
	}

	if g.left[res.Name] > 0 {
		g.left[res.Name]--
	}

	if g.left[res.Name] == 0 {
		delete(g.left, res.Name)
	}

	if res.Result == ResultFailed && mode == ModeFail {
		return fmt.Errorf(
			"connection %q (%s at %s) did not connect, error=%s: %w: %s",
			res.Name, res.Kind, res.Endpoint, res.Class, ErrStartCheck, Cause(res.Class),
		)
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
