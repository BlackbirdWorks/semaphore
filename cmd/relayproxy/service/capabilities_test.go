package service_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
)

// The defaults that a flag set, a resolver and a monitoring service embed state no optional behaviour.
func TestNoCapabilities(t *testing.T) {
	t.Parallel()

	assert.Equal(t, service.FlagSetCapabilities{}, service.NoFlagSetCapabilities{}.Capabilities())
	assert.Equal(t, service.ResolverCapabilities{}, service.NoResolverCapabilities{}.Capabilities())
	assert.False(t, service.NoProbes{}.Probes().Served())
}
