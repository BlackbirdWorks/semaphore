package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

func TestResolution_Step(t *testing.T) {
	t.Parallel()

	assert.Equal(t, time.Hour, store.Hourly.Step())
	assert.Equal(t, 24*time.Hour, store.Daily.Step())
}
