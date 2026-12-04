package ctxwait

import (
	"context"
	"fmt"
	"sync"
)

// Group counts goroutines and waits for them within a context: a [sync.WaitGroup] whose Wait ends at a deadline.
// The zero value is ready to use. A Group must not be copied after first use.
//
// Wait does not start a goroutine of its own, so a wait that gives up leaves nothing behind except the goroutines of
// the group themselves, which the owner of the group can still wait for later (with a new context).
type Group struct {
	// idle is closed when the count falls to zero; it is replaced when the count leaves zero.
	idle    chan struct{}
	mu      sync.Mutex
	running int
}

// Go runs f in a new goroutine that the group counts until f returns.
func (g *Group) Go(run func()) {
	g.inc()

	go func() {
		defer g.dec()

		run()
	}()
}

// Add counts one goroutine that the caller starts itself; it must end with [Group.Done].
func (g *Group) Add() { g.inc() }

// Done ends the count of one goroutine started with [Group.Add].
func (g *Group) Done() { g.dec() }

// Running is the number of goroutines that have not returned.
func (g *Group) Running() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.running
}

// Wait blocks until every goroutine of the group returned, or until ctx is done. A group that is already idle returns
// nil whatever ctx says. When ctx ends first the error wraps the cause of ctx and says how many goroutines were
// running at that moment.
func (g *Group) Wait(ctx context.Context) error {
	for {
		g.mu.Lock()
		running, idle := g.running, g.idle
		g.mu.Unlock()

		if running == 0 {
			return nil
		}

		select {
		case <-idle:
		case <-ctx.Done():
			return fmt.Errorf("%d goroutine(s) still running: %w", g.Running(), context.Cause(ctx))
		}
	}
}

func (g *Group) inc() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.running == 0 {
		g.idle = make(chan struct{})
	}

	g.running++
}

func (g *Group) dec() {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.running--

	if g.running < 0 {
		g.running = 0

		panic("ctxwait: Done of a Group that has no goroutine, like sync.WaitGroup")
	}

	if g.running == 0 {
		close(g.idle)
	}
}
