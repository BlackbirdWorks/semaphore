package valkeyexporter_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
)

// stalledSet is a client whose node of one flag set does not answer: the call of that set ends the deadline of the
// flush (the test cancels the context of the flush, as the timeout would) and fails.
type stalledSet struct {
	valkey.Client

	cancel *atomic.Pointer[context.CancelFunc]
	down   *atomic.Bool
	set    string
}

func (c stalledSet) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	if c.down.Load() {
		for _, cmd := range multi {
			for _, arg := range cmd.Commands() {
				if strings.Contains(arg, "{"+c.set+"}") {
					(*c.cancel.Load())()

					return c.Client.DoMulti(ctx, multi...)
				}
			}
		}
	}

	return c.Client.DoMulti(ctx, multi...)
}

// TestExporter_Export_AStalledNodeDoesNotKeepHealthySetsOut: the set of a node that does not answer is first in name
// order and uses up the deadline of every flush. After the first flush that meets it, the exporter sends it last, so
// the sets of the healthy nodes are written in every later flush, once; when the node answers again its set arrives
// once.
func TestExporter_Export_AStalledNodeDoesNotKeepHealthySetsOut(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)

	var (
		down   atomic.Bool
		cancel atomic.Pointer[context.CancelFunc]
	)

	down.Store(true)

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return stalledSet{Client: client, set: "a", down: &down, cancel: &cancel}, nil
	}})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{
		usage("a", "f", 1, used), usage("b", "f", 2, used), usage("c", "f", 3, used),
	}
	bucket := hourOf(used)

	flush := func() error {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()

		cancel.Store(&stop)

		return exp.Export(ctx, events)
	}

	require.Error(t, flush(), "flush 1 meets the stalled node")

	for i := 2; i <= 4; i++ {
		require.Error(t, flush(), "flush %d: the stalled set still fails it", i)

		b, _ := fake.Hash(hourKey("p", "b", bucket))
		c, _ := fake.Hash(hourKey("p", "c", bucket))
		a, _ := fake.Hash(hourKey("p", "a", bucket))

		assert.Equal(t, int64(2), b["f"], "flush %d: the healthy set b is written once", i)
		assert.Equal(t, int64(3), c["f"], "flush %d: the healthy set c is written once", i)
		assert.Empty(t, a, "flush %d: the stalled set is not written", i)
	}

	down.Store(false)

	require.NoError(t, flush())

	a, _ := fake.Hash(hourKey("p", "a", bucket))
	b, _ := fake.Hash(hourKey("p", "b", bucket))

	assert.Equal(t, int64(1), a["f"], "the set of the node that recovered arrives once")
	assert.Equal(t, int64(2), b["f"], "and nothing is counted twice")
	assert.Zero(t, exp.Dropped())
}
