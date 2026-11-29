package model

import "time"

// InfoResponse is the object returned by the info API.
type InfoResponse struct {
	// LatestCacheRefresh is the last time when your flag file was read and stored in the internal cache.
	// This field is used for backward compatibility when using the default flagset.
	LatestCacheRefresh *time.Time `example:"2022-06-13T11:22:55.941628+02:00" json:"cacheRefresh,omitempty"`

	// Flagsets contains the cache refresh dates for each flagset when using multiple flagsets.
	// The format is {"flagset name": "2022-06-13T11:22:55.941628+02:00"}
	Flagsets map[string]time.Time `example:"{\"default\":\"2022-06-13T11:22:55.941628+02:00\"}" json:"flagsets,omitempty"` //nolint:lll // struct tags (json, yaml, toml, jsonschema, mapstructure) can not be wrapped

	// Config is the state of the config v2 runtime: generation, reloads, flag sets and objects.
	Config *ConfigInfo `json:"config,omitempty"`

	// Listeners are the listeners that serve TLS, with the certificate each serves now; left out when none does.
	Listeners []ListenerInfo `json:"listeners,omitempty"`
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
