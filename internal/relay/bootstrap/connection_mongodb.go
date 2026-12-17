package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// mongoKeySuffix ends the key of a flag set of a mongodb connection: the collection is the key without it.
const mongoKeySuffix = ".json"

// MongoDBTLS is the TLS setting of a mongodb connection: the setting of an http connection and the option that turns
// the check of the server certificate off.
type MongoDBTLS struct {
	HTTPTLS `yaml:",inline"`

	// InsecureSkipVerify turns the check of the server certificate off. Off by default; it needs a connection that
	// uses TLS (tls=true or mongodb+srv in the URI, or a caBundleFile). The URI parameters that do the same
	// (tlsInsecure, sslInsecure, tlsAllowInvalidCertificates, tlsAllowInvalidHostnames) are refused.
	InsecureSkipVerify bool `json:"insecureSkipVerify,omitempty" validate:"-" yaml:"insecureSkipVerify,omitempty"`
}

// MongoDBConnection is a connection of type mongodb: a flag file is one collection of one database, read with one find.
// A document of the collection is one flag (the field flag holds its name, the other fields are the definition), as GO
// Feature Flag stores them. A flag source names the collection with key: <collection>.json.
type MongoDBConnection struct {
	RequestLimit `yaml:",inline"`

	// TLS applies to a connection that uses TLS (tls=true in the URI, or a mongodb+srv URI). A caBundleFile turns TLS
	// on and replaces the system roots. insecureSkipVerify turns the check of the server certificate off.
	TLS      *MongoDBTLS    `json:"tls,omitempty"      yaml:"tls,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`
	// Client sets the plain options of the MongoDB client (maxPoolSize, minPoolSize, maxConnecting, maxConnIdleTime,
	// connectTimeout, heartbeatInterval, compressors). The decoding is strict and typed. See
	// docs/relay-proxy/connection-client-settings.md.
	Client map[string]any `json:"client,omitempty" validate:"-" yaml:"client,omitempty"`
	// Watch turns the change stream on the database on (the default) or off. With it a change of a collection is read
	// at once; the polling of the flag sources stays the safety net either way. It needs a replica set (or Atlas) and
	// the changeStream privilege; a standalone server is one warning and the polling alone.
	Watch *bool  `json:"watch,omitempty" jsonschema:"default=true" validate:"-" yaml:"watch,omitempty"`
	Type  string `json:"type"            jsonschema:"enum=mongodb" validate:"-" yaml:"type"`
	// LookupTimeout bounds how long a segment call waits for the first connection to the database. Unset means 100ms.
	LookupTimeout *Duration `json:"lookupTimeout,omitempty" validate:"-" yaml:"lookupTimeout,omitempty"`
	// Database is the database that holds the collections.
	Database string `json:"database,omitempty" validate:"-" yaml:"database,omitempty"`
	// URI is the connection string, as a secret reference: it holds the user and the password.
	URI Secret `json:"uri,omitzero" validate:"required" yaml:"uri,omitempty"`
}

// WatchEnabled tells whether the change stream runs: on unless watch is set to false.
func (m *MongoDBConnection) WatchEnabled() bool { return m.Watch == nil || *m.Watch }

func (m *MongoDBConnection) applyDefaults() {
	if m.TLS == nil {
		m.TLS = &MongoDBTLS{}
	}

	if m.TLS.MinVersion == "" {
		m.TLS.MinVersion = TLSVersion12
	}

	m.Timeouts = m.Timeouts.applyDefaults()
}

// validate checks the connection at the path.
func (m *MongoDBConnection) validate(val *validator, path string) {
	val.tagged(path, m)

	switch {
	case m.Database == "":
		val.fail(path+".database", ErrMissingValue)
	case !storekit.ValidMongoDatabase(m.Database):
		val.failf(path+".database", ErrInvalidValue, "expected a MongoDB database name")
	}
}

// keyProblem says why key is no flag set of the connection, or "" for a collection name with the .json suffix.
func (m *MongoDBConnection) keyProblem(key string) string {
	name, found := strings.CutSuffix(key, mongoKeySuffix)

	switch {
	case !found:
		return "expected <collection>" + mongoKeySuffix + ": a mongodb connection reads one collection as a .json flag file"
	case !storekit.ValidMongoCollection(m.Database, name):
		return "the collection is not a valid MongoDB collection name"
	}

	return ""
}
