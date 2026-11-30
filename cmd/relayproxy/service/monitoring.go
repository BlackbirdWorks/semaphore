package service

import "github.com/blackbirdworks/semaphore/cmd/relayproxy/model"

// Monitoring is the interface of the monitoring service.
type Monitoring interface {
	Health() model.HealthResponse
	Info() (model.InfoResponse, error)
	// Probes returns the probes of the service, nil for a service that serves no probe endpoint. A service that has
	// none embeds [NoProbes].
	Probes() Probes
}

// NoProbes is the default of the method Probes of [Monitoring]: a service that serves no probe endpoint embeds it.
type NoProbes struct{}

// Probes returns nil.
func (NoProbes) Probes() Probes { return nil }

// Probes is the part of a monitoring service that serves the probe endpoints /readyz and /startupz. A service that
// has none does not serve the endpoints.
type Probes interface {
	// Ready answers /readyz: the status code and the body.
	Ready() (int, model.ReadyResponse)
	// Started answers /startupz: the status code and the body.
	Started() (int, model.ReadyResponse)
}
