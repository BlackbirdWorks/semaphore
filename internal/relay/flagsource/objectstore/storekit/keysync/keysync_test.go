package keysync_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

func TestSetKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, prefix, want string
	}{
		{name: "a prefix", prefix: "goff:", want: "goff::updated"},
		{name: "no prefix", prefix: "", want: ":updated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, keysync.SetKey(tt.prefix))
		})
	}
}
