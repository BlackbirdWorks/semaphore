package valkeyexporter_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

const (
	// replyBroken is a failure of the connection, with the server having run the transaction.
	replyBroken execReply = iota
	// replyNotAnArray is an answer of EXEC that is not the array of a transaction.
	replyNotAnArray
	// replyNull is a null answer of EXEC, which the client reports as the nil reply and never as an error reply.
	replyNull
)

// errBroken is the failure of a connection, not a reply of a server.
var errBroken = errors.New("connection broke")

// execReply is how the answer of the first transaction that a client carries is damaged after the server applied it.
type execReply int

// damagedExec is a client whose first transaction (not the probe of two commands) is applied by the server and whose
// EXEC answer is replaced by a failure while MULTI and the queued commands answer as the server did.
type damagedExec struct {
	valkey.Client

	armed *atomic.Bool
	kind  execReply
}

// cancelOnRead is a client whose first read ends the context of the flush (a read that used up the deadline) and fails.
type cancelOnRead struct {
	valkey.Client

	cancel context.CancelFunc
	armed  *atomic.Bool
}

func (c damagedExec) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	const probeLen = 2 // MULTI and DISCARD

	replies := c.Client.DoMulti(ctx, multi...)
	if len(multi) == probeLen || !c.armed.CompareAndSwap(true, false) {
		return replies
	}

	switch c.kind {
	case replyBroken:
		replies[len(replies)-1] = valkey.NewResult(valkey.ValkeyMessage{}, errBroken)
	case replyNotAnArray:
		replies[len(replies)-1] = valkey.NewResult(valkey.ValkeyMessage{}, nil)
	case replyNull:
		replies[len(replies)-1] = valkey.NewResult(valkey.ValkeyMessage{}, valkey.Nil)
	}

	return replies
}

func damagedEnv(t *testing.T, kind execReply) (*valkeyfake.Store, *valkeyexporter.Exporter) {
	t.Helper()

	store, fake := fakeEnv(t)
	armed := &atomic.Bool{}
	armed.Store(true)

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return damagedExec{Client: client, armed: armed, kind: kind}, nil
	}})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	return fake, exp
}

// TestExporter_Export_ExecAnswerDamaged: MULTI and the queued commands were answered and the server applied the set,
// but the answer of EXEC is a broken connection or not the answer of a transaction. The outcome is unknown, so the
// repeat reads the marker (present) and counts the set once.
func TestExporter_Export_ExecAnswerDamaged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		kind execReply
	}{
		{name: "the connection broke after MULTI was answered", kind: replyBroken},
		{name: "EXEC answered something that is not an array", kind: replyNotAnArray},
		{name: "EXEC answered null, which is not a reply of the server", kind: replyNull},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake, exp := damagedEnv(t, tt.kind)
			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))

			assert.EqualValues(t, 5, held(fake, "s"), "counted once")
			assert.Equal(t, 1, reads(fake), "the marker was read")
			assert.Zero(t, exp.Dropped())
		})
	}
}

// TestExporter_Export_MarkerOfAnotherTransaction: any value but the id of the frozen transaction in the marker key
// means that transaction was not delivered: its records are sent again.
func TestExporter_Export_MarkerOfAnotherTransaction(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
	used := now().Add(-time.Minute)
	events := []exporter.ExportableEvent{usage("s", "a", 5, used)}

	fake.InjectLostExec(true, 0)
	blind.Store(true)

	require.Error(t, exp.Export(t.Context(), events))

	found := markers(fake)
	require.Len(t, found, 1)

	// another writer put its own id there
	for key := range found {
		writer, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
		})
		require.NoError(t, err)
		t.Cleanup(writer.Close)

		require.NoError(t, writer.Do(t.Context(), writer.B().Set().Key(key).Value("another-1").Build()).Error())
	}

	blind.Store(false)
	clk.advance(time.Second)

	require.NoError(t, exp.Export(t.Context(), events))
	assert.EqualValues(t, 10, held(fake, "s"), "the marker is not the id of the frozen transaction: sent again")
}

func (c cancelOnRead) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if cmd.Commands()[0] == "GET" && c.armed.CompareAndSwap(true, false) {
		c.cancel()
	}

	return c.Client.Do(ctx, cmd)
}

// TestExporter_Export_MarkerReadUsesTheDeadline: the read of a marker that ends the context of the flush marks the set
// slow: the next flush sends the sets of healthy nodes first and reads that marker last.
func TestExporter_Export_MarkerReadUsesTheDeadline(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	armed := &atomic.Bool{}
	armed.Store(true)

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return cancelOnRead{Client: client, cancel: cancel, armed: armed}, nil
	}})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	first := []exporter.ExportableEvent{usage("a", "f", 5, used), usage("b", "f", 1, used)}

	// a is sent first: its answer is lost; the read of its marker ends the context
	fake.InjectLostExec(true, 0)

	require.Error(t, exp.Export(ctx, first))

	// b was delivered and is remembered; a brings the next flush and so does b with a new record
	next := make([]exporter.ExportableEvent, 0, len(first)+1)
	next = append(next, first...)
	next = append(next, usage("b", "f", 2, used))

	before := len(fake.Commands())

	require.NoError(t, exp.Export(t.Context(), next))
	assert.EqualValues(t, 5, held(fake, "a"))
	assert.EqualValues(t, 3, held(fake, "b"))

	var order []string

	for _, cmd := range fake.Commands()[before:] {
		switch {
		case strings.HasPrefix(cmd, "GET "):
			order = append(order, "read")
		case strings.HasPrefix(cmd, "HINCRBY "):
			order = append(order, "write")
		}
	}

	assert.Equal(t, []string{"write", "read"}, order, "the slow set is read after the healthy one is written")
}
