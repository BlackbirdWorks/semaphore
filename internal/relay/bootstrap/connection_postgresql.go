package bootstrap

import (
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// PostgreSQLColumns are the names of the columns of the tables of a postgresql connection. A name that is not set is
// the one that GO Feature Flag uses.
type PostgreSQLColumns struct {
	// FlagName holds the name of the flag. Defaults to flag_name.
	FlagName string `json:"flagName,omitempty" yaml:"flagName,omitempty"`
	// Flagset holds the flag set of the row. Defaults to flagset. It is read only for a key with a flag set.
	Flagset string `json:"flagset,omitempty" yaml:"flagset,omitempty"`
	// Config holds the JSON definition of the flag. Defaults to config.
	Config string `json:"config,omitempty" yaml:"config,omitempty"`
}

// PostgreSQLConnection is a connection of type postgresql: a flag file is one table of one database, read with one
// SELECT. A row of the table is one flag (a column holds its name, another its JSON definition), as GO Feature Flag
// stores them. A flag source names the table with key: <table>.json, <schema>.<table>.json, or with the rows of one
// flag set <table>/<flagset>.json.
type PostgreSQLConnection struct {
	RequestLimit `yaml:",inline"`

	// TLS applies to a connection that uses TLS (sslmode in the URI). A caBundleFile turns TLS on, replaces the system
	// roots, and checks the name of the server.
	TLS      *HTTPTLS       `json:"tls,omitempty"      yaml:"tls,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`
	// Client sets the plain values of the connection pool (maxConns, minConns, minIdleConns, maxConnLifetime,
	// maxConnLifetimeJitter, maxConnIdleTime, healthCheckPeriod, connectTimeout) and the session parameters
	// application_name, statement_timeout, lock_timeout and idle_in_transaction_session_timeout (runtimeParams). The
	// decoding is strict and typed. See docs/relay-proxy/connection-client-settings.md.
	Client map[string]any `json:"client,omitempty" yaml:"client,omitempty"`
	// Columns are the names of the columns of the tables.
	Columns *PostgreSQLColumns `json:"columns,omitempty" yaml:"columns,omitempty"`
	Type    string             `json:"type"              jsonschema:"enum=postgresql" yaml:"type"`
	// URI is the connection string (a postgres:// URL or key=value pairs), as a secret reference: it holds the user and
	// the password, and names the database.
	URI Secret `json:"uri,omitzero" yaml:"uri,omitempty"`
}

func (p *PostgreSQLConnection) applyDefaults() {
	if p.TLS == nil {
		p.TLS = &HTTPTLS{}
	}

	if p.TLS.MinVersion == "" {
		p.TLS.MinVersion = TLSVersion12
	}

	p.Timeouts = p.Timeouts.applyDefaults()
}

// validate checks the connection at the path.
func (p *PostgreSQLConnection) validate(val *validator, path string) {
	val.require(path+".uri", p.URI.IsSet(), "")
	val.secret(path+".uri", p.URI)

	if p.Columns != nil {
		for name, value := range map[string]string{
			"flagName": p.Columns.FlagName, "flagset": p.Columns.Flagset, "config": p.Columns.Config,
		} {
			if value != "" && !storekit.ValidPostgresIdentifier(value) {
				val.failf(path+".columns."+name, ErrInvalidValue,
					"expected a PostgreSQL name: not empty, no NUL, at most 63 bytes")
			}
		}
	}

	if p.TLS != nil {
		val.oneOf(path+".tls.minVersion", p.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	if p.Timeouts != nil && p.Timeouts.Request != nil &&
		*p.Timeouts.Request > Duration(storekit.MaxCloudRequestTimeout) {
		val.failf(path+".timeouts.request", ErrInvalidValue, "expected at most %s", storekit.MaxCloudRequestTimeout)
	}
}

// keyProblem says why key is no flag set of the connection, or "" for a table name with the .json suffix.
func (*PostgreSQLConnection) keyProblem(key string) string {
	if _, ok := storekit.ParsePostgresKey(key); !ok {
		return "expected <table>.json, <schema>.<table>.json or <table>/<flagset>.json: a postgresql connection reads " +
			"one table as a .json flag file; a name is not empty, has no NUL, no dot, no slash and at most 63 bytes"
	}

	return ""
}
