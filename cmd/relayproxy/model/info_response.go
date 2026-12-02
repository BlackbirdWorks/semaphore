package model

import "time"

// InfoResponse is the object returned by the info API.
type InfoResponse struct {
	// LatestCacheRefresh is the last time when your flag file was read and stored in the internal cache.
	// This field is used for backward compatibility when using the default flagset.
	LatestCacheRefresh *time.Time `example:"2022-06-13T11:22:55.941628+02:00" json:"cacheRefresh,omitzero" nullable:"false"`

	// Flagsets contains the cache refresh dates for each flagset when using multiple flagsets.
	// The format is {"flagset name": "2022-06-13T11:22:55.941628+02:00"}
	Flagsets map[string]time.Time `example:"{\"default\":\"2022-06-13T11:22:55.941628+02:00\"}" json:"flagsets,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Config is the state of the config v2 runtime: generation, reloads, flag sets and objects.
	Config *ConfigInfo `json:"config,omitzero"`

	// OpenTelemetry says whether OpenTelemetry is on, and how: per signal the exporter, the protocol and the host of the
	// endpoint. It holds no path, query, header or credential.
	OpenTelemetry *OpenTelemetryInfo `json:"openTelemetry,omitzero"`

	// Listeners are the listeners that serve TLS, with the certificate each serves now; left out when none does.
	Listeners []ListenerInfo `json:"listeners,omitempty"`
}

// OpenTelemetryInfo is the state of OpenTelemetry of the relay.
type OpenTelemetryInfo struct {
	// Traces and Metrics describe a signal that is on; they are left out for a signal that is off.
	Traces  *OpenTelemetrySignal `json:"traces,omitzero"`
	Metrics *OpenTelemetrySignal `json:"metrics,omitzero"`
	// Reason is why OpenTelemetry is off; empty when it is on.
	Reason string `json:"reason,omitempty"`
	// ServiceName is the name of the service of the resource.
	ServiceName string `json:"serviceName,omitempty"`
	// ServiceNameSource says where the service name comes from: "bootstrap", "environment" or "default".
	ServiceNameSource string `json:"serviceNameSource,omitempty"`
	// Propagators are the headers that the propagator reads and writes.
	Propagators []string `json:"propagators,omitempty"`
	// Enabled is true when at least one signal is on.
	Enabled bool `json:"enabled"`
}

// OpenTelemetrySignal is one signal (traces or metrics) that is on.
type OpenTelemetrySignal struct {
	// Exporter is "otlp", "console" or another exporter that OTEL_*_EXPORTER names.
	Exporter string `json:"exporter"`
	// Protocol is the protocol of the OTLP exporter; empty for another exporter.
	Protocol string `json:"protocol,omitempty"`
	// Endpoint is the host and port of the collector, nothing else; empty for an exporter without an endpoint.
	Endpoint string `json:"endpoint,omitempty"`
	// Sampler is the sampler of the traces: the name that selects it, with its argument when there is one.
	Sampler string `json:"sampler,omitempty"`
	// SamplerSource says where the sampler comes from: "bootstrap", "environment" or "default".
	SamplerSource string `json:"samplerSource,omitempty"`
	// SamplerConfigured is the setting as it was written, when the SDK did not take it as it is (an unknown name, a bad
	// ratio); Sampler is what runs.
	SamplerConfigured string `json:"samplerConfigured,omitempty"`
	// Source says where the exporter and the endpoint come from: "environment", "bootstrap" or "default".
	Source string `json:"source"`
}

// ListenerInfo is the certificate a TLS listener serves. It never holds a private key.
type ListenerInfo struct {
	// NotBefore and NotAfter are the validity of the certificate.
	NotBefore time.Time `json:"notBefore"`
	NotAfter  time.Time `json:"notAfter"`
	// Name is the name of the listener role: "api" or "ops".
	Name string `json:"name"`
	// Source is where the certificate comes from: "files", "env" or "selfSigned".
	Source string `json:"source"`
	// Fingerprint is the SHA-256 of the DER certificate, in lower case hexadecimal.
	Fingerprint string `json:"fingerprintSha256"`
	// Certificate is the PEM certificate (public part), set for a generated certificate so that a client can pin it.
	Certificate string `json:"certificate,omitempty"`
	// Names are the DNS names and IP addresses of the certificate.
	Names []string `json:"names"`
}
