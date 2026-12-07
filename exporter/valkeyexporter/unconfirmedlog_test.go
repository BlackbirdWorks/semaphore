package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestExporter_Export_UnconfirmedDropIsLogged: an absent marker older than the safe age drops the counts of every
// attempt that it settles. One WARN for each flush names all of them (sets, records, counts), a later flush logs its
// own, and the line about the memory cap (a state of another rule) is never logged for them.
func TestExporter_Export_UnconfirmedDropIsLogged(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)

	lose := func(events ...exporter.ExportableEvent) {
		t.Helper()

		for range events {
			fake.InjectLostExec(false, 0)
		}

		blind.Store(true)
		require.ErrorIs(t, exp.Export(ctx, events), valkeyexporter.ErrBatch)
		blind.Store(false)
		clk.advance(3 * time.Hour)
	}

	first := []exporter.ExportableEvent{usage("s", "a", 5, used), usage("t", "a", 4, used)}

	lose(first...)
	require.NoError(t, exp.Export(ctx, first))

	warned := logs.FilterMessageSnippet("marker may have expired")
	require.Equal(t, 1, warned.Len(), "one WARN for the flush, both sets in it")
	assert.EqualValues(t, 2, warned.All()[0].ContextMap()["unconfirmed_sets"])
	assert.EqualValues(t, 2, warned.All()[0].ContextMap()["records"])
	assert.EqualValues(t, 9, warned.All()[0].ContextMap()["counts"])
	assert.EqualValues(t, 9, exp.Dropped())

	second := []exporter.ExportableEvent{usage("s", "a", 2, used)}

	lose(second...)
	require.NoError(t, exp.Export(ctx, second))

	warned = logs.FilterMessageSnippet("marker may have expired")
	require.Equal(t, 2, warned.Len(), "the next drop logs again")
	assert.EqualValues(t, 1, warned.All()[1].ContextMap()["unconfirmed_sets"])
	assert.EqualValues(t, 11, exp.Dropped())
	assert.Zero(t, logs.FilterMessageSnippet("memory cap").Len(), "no cap line: the cap never dropped")
}

// TestExporter_Export_MarkerGetRefusalNeedsAGet: while GET is refused, a SET that the server accepts does not clear the
// refusal: the markers still cannot settle a lost answer. A GET that the server answers clears it, with one INFO.
func TestExporter_Export_MarkerGetRefusalNeedsAGet(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, clk := rig.exp, rig.fake, rig.clk
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)

	export := func(count int64) {
		t.Helper()

		require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", count, used)}))
	}

	fake.Deny(denyGet, "GET")
	fake.InjectLostExec(true, 0)
	export(5)
	require.True(t, exp.MarkerRefused())

	// the interval has passed: a marker SET goes out and is accepted, the refusal of GET stays
	clk.advance(11 * time.Minute)
	export(2)
	assert.Len(t, markers(fake), 1, "the marker was written")
	assert.True(t, exp.MarkerRefused(), "reads are still refused")
	assert.Zero(t, logs.FilterMessageSnippet("writes its delivery markers again").Len())

	// GET is allowed again: the next lost answer is read, and that clears the refusal
	fake.Allow("GET")
	clk.advance(11 * time.Minute)
	fake.InjectLostExec(true, 0)
	export(3)
	assert.EqualValues(t, 15, held(fake, "s"), "10 (applied twice, before), 2, and 3 once: the marker proved it")
	assert.False(t, exp.MarkerRefused())
	assert.Equal(t, 1, logs.FilterMessageSnippet("writes its delivery markers again").Len(), "one INFO")
	assert.Equal(t, 1, logs.FilterMessageSnippet("runs without delivery markers").Len(), "one WARN")
}
