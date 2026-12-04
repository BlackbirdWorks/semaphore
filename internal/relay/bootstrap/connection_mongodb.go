package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// mongoKeySuffix ends the key of a flag set of a mongodb connection: the collection is the key without it.
const mongoKeySuffix = ".json"

// MongoDBConnection is a connection of type mongodb: a flag file is one collection of one database, read with one find.
// A document of the collection is one flag (the field flag holds its name, the other fields are the definition), as GO
// Feature Flag stores them. A flag source names the collection with key: <collection>.json.
type MongoDBConnection struct {
	RequestLimit `yaml:",inline"`

	// TLS applies to a connection that uses TLS (tls=true in the URI, or a mongodb+srv URI). A caBundleFile turns TLS
	// on and replaces the system roots.
	TLS      *HTTPTLS       `json:"tls,omitempty"      yaml:"tls,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`
	Type     string         `json:"type"               jsonschema:"enum=mongodb" yaml:"type"`
	// Database is the database that holds the collections.
	Database string `json:"database,omitempty" yaml:"database,omitempty"`
	// URI is the connection string, as a secret reference: it holds the user and the password.
	URI Secret `json:"uri,omitzero" yaml:"uri,omitempty"`
}

func (m *MongoDBConnection) applyDefaults() {
	if m.TLS == nil {
		m.TLS = &HTTPTLS{}
	}

	if m.TLS.MinVersion == "" {
		m.TLS.MinVersion = TLSVersion12
	}

	m.Timeouts = m.Timeouts.applyDefaults()
}

// validate checks the connection at the path.
func (m *MongoDBConnection) validate(val *validator, path string) {
	val.require(path+".uri", m.URI.IsSet(), "")
	val.secret(path+".uri", m.URI)

	switch {
	case m.Database == "":
		val.fail(path+".database", ErrMissingValue)
	case !storekit.ValidMongoDatabase(m.Database):
		val.failf(path+".database", ErrInvalidValue, "expected a MongoDB database name")
	}

	if m.TLS != nil {
		val.oneOf(path+".tls.minVersion", m.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	if m.Timeouts != nil && m.Timeouts.Request != nil &&
		*m.Timeouts.Request > Duration(storekit.MaxCloudRequestTimeout) {
		val.failf(path+".timeouts.request", ErrInvalidValue, "expected at most %s", storekit.MaxCloudRequestTimeout)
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
