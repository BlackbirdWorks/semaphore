package objectstore_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// A store counts each repeat on the counter that its reader put in the context, and nothing when there is none.
func TestCountReread(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		ctx   func(counter *atomic.Uint64) context.Context
		calls int
		want  uint64
	}{
		{
			name:  "a counter in the context",
			ctx:   func(c *atomic.Uint64) context.Context { return objectstore.WithRereadCounter(t.Context(), c) },
			calls: 3, want: 3,
		},
		{name: "no counter", ctx: func(*atomic.Uint64) context.Context { return t.Context() }, calls: 3},
		{
			name:  "a nil counter",
			ctx:   func(*atomic.Uint64) context.Context { return objectstore.WithRereadCounter(t.Context(), nil) },
			calls: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var counter atomic.Uint64

			ctx := tt.ctx(&counter)

			for range tt.calls {
				objectstore.CountReread(ctx)
			}

			assert.Equal(t, tt.want, counter.Load())
		})
	}
}
