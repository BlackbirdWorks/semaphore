package segmentstore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// fakeKind is a kind of store for the tests of the core. It serves every mode, its dialer refuses, and it bounds a
// connection by the settings of the connection as a real kind does.
type fakeKind struct{ typ string }

var _ segmentstore.Kind = fakeKind{}

// testKinds are the kinds that the tests of the core register: the types that the bootstrap file of the tests uses.
func testKinds(tb testing.TB) segmentstore.Kinds {
	tb.Helper()

	return kindsOf(tb, fakeKind{typ: bootstrap.TypeRedis}, fakeKind{typ: bootstrap.TypeValkey})
}

// kindsOf are the kinds by type.
func kindsOf(tb testing.TB, kinds ...segmentstore.Kind) segmentstore.Kinds {
	tb.Helper()

	out, err := segmentstore.NewKinds(kinds...)
	require.NoError(tb, err)

	return out
}

func (k fakeKind) Type() string { return k.typ }

func (fakeKind) Capabilities() segment.StoreCapabilities {
	source := (*segmenttest.MemorySource)(nil)

	return segment.StoreCapabilities{Provider: source, Source: source, Versioner: source, Sizer: source}
}

func (fakeKind) Plan(conn *bootstrap.Connection, _ *segmentstore.Env) segmentstore.Plan {
	plan := segmentstore.Plan{Dial: func(context.Context) (segmentstore.Handle, error) { return nil, errDial }}

	switch {
	case conn.Redis != nil:
		plan.LookupBound = dialkit.LookupTimeout(conn.Redis.LookupTimeout)
	case conn.Valkey != nil:
		plan.LookupBound = dialkit.LookupTimeout(conn.Valkey.LookupTimeout)

		if t := conn.Valkey.Timeouts; t != nil {
			plan.DialBound = dialkit.Duration(t.Connect)
		}
	}

	return plan
}

// noStoreKind is a kind that serves no segment.
type noStoreKind struct{ typ string }

var _ segmentstore.Kind = noStoreKind{}

func (k noStoreKind) Type() string { return k.typ }

func (noStoreKind) Capabilities() segment.StoreCapabilities { return segment.StoreCapabilities{} }

func (noStoreKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{}
}

// envKind is a kind that gives the environment of its plan to the test.
type envKind struct {
	got chan<- *segmentstore.Env
}

var _ segmentstore.Kind = envKind{}

func (envKind) Type() string { return bootstrap.TypeRedis }

func (envKind) Capabilities() segment.StoreCapabilities { return segment.StoreCapabilities{} }

func (k envKind) Plan(_ *bootstrap.Connection, env *segmentstore.Env) segmentstore.Plan {
	k.got <- env

	return segmentstore.Plan{}
}
