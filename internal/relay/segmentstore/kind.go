package segmentstore

import (
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"log/slog"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Kind is the adapter of one kind of connection (redis, valkey): the port of this package. It is the only thing that
// knows the client library of the kind. The relay is given the kinds it serves as a value ([Options.Kinds], made by
// [NewKinds]); a kind that is not given cannot serve segments. A new kind is one package that implements Kind and
// one entry in that list.
type Kind interface {
	// Type is the type of the connections of the kind in the bootstrap file ("redis").
	Type() string
	// Capabilities is what the store of the kind serves, as its provider package states it.
	Capabilities() segment.StoreCapabilities
	// Plan says how to connect conn, a connection of this Type. It opens nothing: the dialer of the plan does, when
	// the connection is first needed.
	Plan(conn *bootstrap.Connection, env *Env) Plan
}

// Env is what the process gives every kind to build its clients with.
type Env struct {
	// Connection is the name of the connection that the plan is for.
	Connection string
	// Logger (optional) is the logger of the relay: a kind that works off the request path (a reconnect) writes its
	// lines to it. Nil means the default logger.
	Logger *slog.Logger
	// Tracing are the OpenTelemetry providers that the client is built with; the zero value is tracing off.
	Tracing tracing.Providers
	// Secrets reads the secrets and the files of the connection.
	Secrets bootstrap.LoadOptions
}

// Plan is how one connection is connected and bounded.
type Plan struct {
	// Dial connects the connection. Nil means that the connection cannot be dialled.
	Dial Dialer
	// Accelerator (optional) reads the state of the cache in front of the store of the connection (DAX for DynamoDB):
	// /info and the metrics show it. A kind that has no such concept leaves it nil. It must be cheap and safe for
	// concurrent use.
	Accelerator func() segment.AcceleratorStatus
	// Reconnects (optional) reads the counts of the background reconnects of the connection: the metrics show them. A kind
	// that does not reopen a lost connection itself leaves it nil. It must be cheap and safe for concurrent use.
	Reconnects func() segment.Reconnects
	// DialBound ends a dial attempt that does not return. Zero means [dialkit.DefaultDialBound].
	DialBound time.Duration
	// LookupBound is the lookupTimeout of the connection: the wait of a lookup for the first dial. Zero means
	// [bootstrap.DefaultLookupTimeout].
	LookupBound time.Duration
	// InitClass (optional) classifies the error of the provider's Init for the startup check: a command that the user may
	// not run is a permission. Nil leaves the class to [connectcheck.ClassOf].
	InitClass func(error) connectcheck.Class
	// Endpoint is host:port of the store, as the startup check names it: built from typed fields, never a URL with
	// credentials. Empty for a kind that has no startup check.
	Endpoint string
	// MetaForUncached is true for a connection whose store has a cache of its own: see
	// [segment.StoreCapabilities.MetaForUncached].
	MetaForUncached bool
}
