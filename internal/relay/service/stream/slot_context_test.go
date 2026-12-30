package stream_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

func TestSlotFrom(t *testing.T) {
	t.Parallel()

	slot := &stream.Slot{}

	tests := []struct {
		want *stream.Slot
		name string
		with bool
	}{
		{name: "a context without a slot"},
		{name: "the slot that WithSlot put", with: true, want: slot},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			if tt.with {
				ctx = stream.WithSlot(ctx, slot)
			}

			assert.Same(t, tt.want, stream.SlotFrom(ctx))
		})
	}
}
