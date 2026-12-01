package cachestate_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
)

func TestSnapshot_NamesAreSorted(t *testing.T) {
	t.Parallel()

	snap := &cachestate.Snapshot{Objects: map[string]cachestate.ObjectState{"b": {}, "c": {}, "a": {}}}

	assert.Equal(t, []string{"a", "b", "c"}, snap.Names())
	assert.Empty(t, (&cachestate.Snapshot{}).Names())
}
