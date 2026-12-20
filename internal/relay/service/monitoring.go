package service

import (
	"github.com/blackbirdworks/semaphore/internal/relay/model"
)

// Monitoring is the interface of the monitoring service.
type Monitoring interface {
	Health() model.HealthResponse
	Info() (model.InfoResponse, error)
	// Probes returns the probes of the service, the zero value for a service that serves no probe endpoint. A service
	// that has none embeds [NoProbes].
	Probes() Probes
}

// NoProbes is the default of the method Probes of [Monitoring]: a service that serves no probe endpoint embeds it.
type NoProbes struct{}

// Probes is the part of a monitoring service that serves the probe endpoints /readyz and /startupz. A service that
// has none does not serve the endpoints.
type Probes struct {
	// Ready answers /readyz: the status code and the body. Nil when the service serves no probe.
	Ready func() (int, model.ReadyResponse)
	// Started answers /startupz: the status code and the body. Nil when the service serves no probe.
	Started func() (int, model.ReadyResponse)
	// Live answers /livez: the status code and the body. Nil answers 200 always (a connection that says startup: wait
	// makes it answer 503 until the connection is reachable).
	Live func() (int, model.LiveResponse)
}

// Probes returns no probe.
func (NoProbes) Probes() Probes { return Probes{} }

// Served reports whether the service serves the probe endpoints.
func (p Probes) Served() bool { return p.Ready != nil && p.Started != nil }
