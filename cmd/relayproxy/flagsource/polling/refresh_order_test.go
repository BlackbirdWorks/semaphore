package polling_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// gateLister holds the first listing after it returned its page, until the test opens the gate: the pass that made it
// is then past its listing and cannot see what is written afterwards.
type gateLister struct {
	*memStore

	listed chan struct{}
	open   chan struct{}
	once   sync.Once
}

func (g *gateLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	page, err := g.memStore.List(ctx, req)

	g.once.Do(func() {
		close(g.listed)

		select {
		case <-g.open:
		case <-ctx.Done():
		}
	})

	return page, err
}

// A Refresh made while a pass is past its listing is not answered by that pass: a pass that starts after the call
// answers it, and what it reports includes a write made before the call.
func TestSource_Refresh_IsNotAnsweredByAPassPastItsListing(t *testing.T) {
	t.Parallel()

	sched := newWaitScheduler()
	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA, fileB: flagFile(2)})
	gate := &gateLister{memStore: store, listed: make(chan struct{}), open: make(chan struct{})}

	src := newSource(t, store, func(c *polling.Config) {
		c.Scheduler, c.DisableJitter = sched, true
		c.Backends = map[string]polling.Backend{connSrc: {Store: store, Lister: gate}}
	})

	run := start(t, src)

	// the first pass of Run has listed one flag set file and is held there
	<-gate.listed

	// a write before the refresh: only a listing that starts after it sees the second flag set file
	store.put(setsPrefix+"b.yaml", setB)

	refreshed := make(chan error, 1)

	go func() { refreshed <- src.Refresh(t.Context()) }()

	close(gate.open)

	require.NoError(t, <-refreshed)

	// the refresh ended with a second pass, not with the one that was held
	assert.Equal(t, uint64(2), src.Stats().Passes)

	var presents []int

	for len(run.out) > 0 {
		if ev := <-run.out; ev.Kind == flagsource.KindPass {
			presents = append(presents, len(ev.Present))
		}
	}

	assert.Equal(t, []int{1, 2}, presents, "the held pass saw one flag set file, the pass after the refresh saw both")

	run.stop(t)
}
