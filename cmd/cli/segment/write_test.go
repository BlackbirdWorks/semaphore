package segment_test

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	segFlags   = "flags"
	segSnap    = "snap"
	segNover   = "nover"
	snapKey    = "semaphore:segment:{snap}"
	snapMeta   = "semaphore:segment:{snap}:meta"
	noverKey   = "semaphore:segment:{nover}"
	noverMeta  = "semaphore:segment:{nover}:meta"
	snapVers   = "snap:version"
	vipMeta    = "semaphore:segment:{vip}:meta"
	flagsMeta  = "semaphore:segment:{flags}:meta"
	flagsKey   = "f:"
	flagDiff   = "--diff"
	flagDry    = "--dry-run"
	wantDryRun = "dry run: nothing written"

	modeLookup     = "lookup"
	modeSnapshot   = "snapshot"
	idsAB          = "a\nb\n"
	idsFive        = "a\nb\nc\nd\ne\n"
	wantUnchanged1 = "unchanged: 1"
	wantNotSwapped = "swapped: false"
	wantRemoved1   = "removed: 1"
	wantNotExists  = "exists: false"
	wantMetaV2     = "meta version: 2"
)

// connectFunc gives a new connection to the store of a test. A command closes the one it was given, so each call is a
// new one over the same state.
type connectFunc func() *segment.Backend

// envStart makes the store of one test and returns its connector.
type envStart func(t *testing.T) connectFunc

// env is a store that the table of write rows runs against.
type env struct {
	start envStart
	name  string
}

// step is one command of a row.
type step struct {
	stdin string
	args  []string
}

// writeCase is a row: the steps run in order, and the checks are about the state after the last one.
type writeCase struct {
	wantErr       error
	name          string
	segment       string
	versionKey    string
	wantMembers   []string
	wantOut       []string
	wantNotOut    []string
	steps         []step
	wantMeta      store.Meta
	wantCode      int
	wantAnnounced bool
	wantMetaKnown bool
	hold          bool
}

// envs are the stores of the rows without docker: the in-memory store, and the Valkey adapter over a stub server that
// speaks the protocol (the same adapter that the docker rows run against a real server).
func envs() []env {
	return []env{
		{name: "memory", start: func(*testing.T) connectFunc {
			mem, fake := segmentstest.NewMemory(), admintest.New()

			return func() *segment.Backend { return backendOf(fake, mem) }
		}},
		{name: "valkey stub", start: func(t *testing.T) connectFunc {
			t.Helper()

			return valkeyConnector(t, admintest.StartStub(t, false).Addr())
		}},
	}
}

// valkeyConnector connects to a server that speaks the Valkey protocol.
func valkeyConnector(t *testing.T, addr string) connectFunc {
	t.Helper()

	return func() *segment.Backend {
		client, err := valkey.NewClient(valkey.ClientOption{
			InitAddress: []string{addr}, DisableCache: true, ForceSingleClient: true,
		})
		require.NoError(t, err)

		seg, err := valkeystore.New(client)
		require.NoError(t, err)

		return &segment.Backend{Admin: valkeyadmin.New(client), Segments: seg}
	}
}

// runOn runs one command against a connector.
func runOn(t *testing.T, connect connectFunc, stdin string, args ...string) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	err := runWith(t.Context(),
		func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			return connect(), nil
		}, strings.NewReader(stdin), files(), &helper.Streams{Stdout: &out, Stderr: &errOut}, args)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

func cmdArgs(cmd, name string, extra ...string) []string {
	return append(append([]string{cmd}, extra...), common(name)...)
}

func writeCases() []writeCase {
	return slices.Concat(writeImportCases(), writeEditCases())
}

func writeImportCases() []writeCase {
	return []writeCase{
		{
			name: "keys layout import writes the difference", segment: segFlags,
			steps: []step{
				{stdin: "z\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
				{stdin: "a\nB\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
			},
			wantMembers: []string{"a", "b"}, wantMetaKnown: true,
			wantOut:  []string{wantAdded2, wantRemoved1, "unchanged: 0", wantNotSwapped},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutKeys, Mode: modeLookup, Members: 2, HasMembers: true},
		},
		{
			name: "the same input again writes nothing", segment: segFlags,
			steps: []step{
				{stdin: idsAB, args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
				{stdin: idsAB, args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
			},
			wantMembers: []string{"a", "b"}, wantMetaKnown: true,
			wantOut:  []string{"added: 0", "removed: 0", "unchanged: 2"},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 2, HasMembers: true},
		},
		{
			name: "diff on a lookup set is in place and never announced", segment: segVIP, versionKey: versionKey,
			steps: []step{
				{stdin: "old\n", args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)},
				{stdin: idsAB, args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)},
			},
			wantMembers: []string{"a", "b"}, wantMetaKnown: true,
			wantOut:  []string{wantAdded2, wantRemoved1, wantNotSwapped},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeLookup, Members: 2, HasMembers: true},
		},
		{
			name: "diff on a snapshot set with a small change is in place and announced once", segment: segSnap,
			versionKey: snapVers,
			steps: []step{
				{stdin: "a\nb\nc\nd\n", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
				{stdin: "a\nb\nc\ne\n", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
			},
			wantMembers: []string{"a", "b", "c", "e"}, wantAnnounced: true, wantMetaKnown: true,
			wantOut:  []string{wantAdded1, wantRemoved1, "unchanged: 3", wantNotSwapped},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeSnapshot, Members: 4, HasMembers: true},
		},
		{
			name: "diff on a snapshot set with a large change swaps", segment: segSnap, versionKey: snapVers,
			steps: []step{
				{stdin: "a\n", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
				{stdin: idsXY, args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
			},
			wantMembers: []string{"x", "y"}, wantAnnounced: true, wantMetaKnown: true,
			wantOut:  []string{wantAdded2, wantRemoved1, "swapped: true"},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeSnapshot, Members: 2, HasMembers: true},
		},
		{
			name: "dry run with diff prints the plan and writes nothing", segment: segSnap, versionKey: snapVers,
			steps: []step{
				{stdin: idsAB, args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
				{stdin: "b\nc\nd\n\n", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff, flagDry)},
			},
			wantMembers: []string{"a", "b"}, wantAnnounced: true, wantMetaKnown: true,
			wantOut:  []string{wantDryRun, wantAdded2, wantRemoved1, wantUnchanged1, "rejected empty: 1"},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutSet, Mode: modeSnapshot, Members: 2, HasMembers: true},
		},
		{
			name: "dry run of a keys layout import prints the plan and writes nothing", segment: segFlags,
			steps: []step{
				{stdin: "z\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
				{stdin: "a\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-", flagDry)},
			},
			wantMembers: []string{"z"}, wantMetaKnown: true,
			wantOut:  []string{wantDryRun, wantAdded1, wantRemoved1, "unchanged: 0"},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 1, HasMembers: true},
		},
		{
			name:    "an input with no id is refused",
			segment: segFlags,
			steps: []step{
				{stdin: "z\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
				{stdin: "\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
			},
			wantErr:       segmentadmin.ErrEmptyInput,
			wantCode:      helper.ExitInvalid,
			wantMembers:   []string{"z"},
			wantMetaKnown: true,
			wantMeta: store.Meta{
				Version:    1,
				Layout:     store.LayoutKeys,
				Mode:       modeLookup,
				Members:    1,
				HasMembers: true,
			},
		},
		{
			name: "allow empty empties a keys segment", segment: segFlags,
			steps: []step{
				{stdin: "z\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
				{stdin: "\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-", "--allow-empty")},
			},
			wantMembers: []string{}, wantMetaKnown: true, wantOut: []string{wantRemoved1},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutKeys, Mode: modeLookup, Members: 0, HasMembers: true},
		},
		{
			name: "a writer that holds the lock is a conflict", segment: segFlags, hold: true,
			steps:   []step{{stdin: "a\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")}},
			wantErr: segments.ErrWriterRunning, wantCode: helper.ExitConflict, wantMembers: []string{},
		},
	}
}

func writeEditCases() []writeCase {
	return []writeCase{
		{
			name: "add counts the new ids and announces a snapshot segment", segment: segSnap, versionKey: snapVers,
			steps: []step{
				{stdin: "a\n", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
				{args: cmdArgs(cmdAdd, segSnap, "A", " y ", "z")},
			},
			wantMembers: []string{"a", "y", "z"}, wantAnnounced: true, wantMetaKnown: true,
			wantOut:  []string{wantAdded2, wantUnchanged1, wantVersionLine},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeSnapshot, Members: 3, HasMembers: true},
		},
		{
			name: "remove from a lookup set is never announced", segment: segVIP, versionKey: versionKey,
			steps: []step{
				{stdin: idsAB, args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)},
				{args: cmdArgs(cmdRemove, segVIP, "A", "q")},
			},
			wantMembers: []string{"b"}, wantMetaKnown: true,
			wantOut:    []string{wantRemoved1, wantUnchanged1},
			wantNotOut: []string{wantVersionLine},
			wantMeta:   store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeLookup, Members: 1, HasMembers: true},
		},
		{
			name: "add in batches of two prints a block for each batch with --verbose", segment: segFlags,
			steps: []step{{stdin: idsFive, args: cmdArgs(cmdAdd, segFlags, flagFrom, "-",
				"--batch-size", "2", "--concurrency", "1", "--verbose")}},
			wantMembers: []string{"a", "b", "c", "d", "e"}, wantMetaKnown: true,
			wantOut:  []string{"batch: 0\nsize: 2", "batch: 1\nsize: 2", "batch: 2\nsize: 1", "added: 5"},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 5, HasMembers: true},
		},
		{
			name:    "remove without --verbose prints the totals only",
			segment: segFlags,
			steps: []step{
				{stdin: "a\nb\nc\n", args: cmdArgs(cmdAdd, segFlags, flagFrom, "-")},
				{
					stdin: "a\nb\nz\n",
					args:  cmdArgs(cmdRemove, segFlags, flagFrom, "-", "--batch-size", "2"),
				},
			},
			wantMembers:   []string{"c"},
			wantMetaKnown: true,
			wantOut:       []string{"removed: 2", wantUnchanged1},
			wantNotOut:    []string{"batch:"},
			wantMeta: store.Meta{
				Version:    2,
				Layout:     store.LayoutKeys,
				Mode:       modeLookup,
				Members:    1,
				HasMembers: true,
			},
		},
		{
			name: "add from standard input on a keys layout", segment: segFlags,
			steps:       []step{{stdin: "q\nr\n", args: cmdArgs(cmdAdd, segFlags, flagFrom, "-")}},
			wantMembers: []string{"q", "r"}, wantMetaKnown: true, wantOut: []string{wantAdded2},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 2, HasMembers: true},
		},
		{
			name: "an id with a line break is rejected, not split", segment: segFlags,
			steps:       []step{{args: cmdArgs(cmdAdd, segFlags, "a\nb", "ok")}},
			wantMembers: []string{"ok"}, wantMetaKnown: true, wantOut: []string{wantAdded1, "rejected invalid: 1"},
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 1, HasMembers: true},
		},
		{
			name: "an add while another writer holds the lock is a conflict", segment: segFlags, hold: true,
			steps:   []step{{args: cmdArgs(cmdAdd, segFlags, "a")}},
			wantErr: segments.ErrWriterRunning, wantCode: helper.ExitConflict, wantMembers: []string{},
		},
		{
			name: "bump announces a snapshot segment and counts the metadata", segment: segSnap, versionKey: snapVers,
			steps: []step{
				{stdin: "a\n", args: cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)},
				{args: cmdArgs(cmdBump, segSnap)},
			},
			wantMembers: []string{"a"}, wantAnnounced: true, wantMetaKnown: true,
			wantOut:  []string{wantVersionLine, wantMetaV2},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeSnapshot, Members: 1, HasMembers: true},
		},
		{
			name: "bump of a snapshot segment without a version key counts the metadata up", segment: segNover,
			steps: []step{
				{stdin: "a\n", args: cmdArgs(cmdImport, segNover, flagFrom, "-", flagDiff)},
				{args: cmdArgs(cmdBump, segNover)},
			},
			wantMembers: []string{"a"}, wantMetaKnown: true,
			wantOut:  []string{wantMetaV2, "metadata version was raised"},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeSnapshot, Members: 1, HasMembers: true},
		},
		{
			name: "bump of a lookup segment that declares a version key announces it", segment: segVIP,
			versionKey: versionKey,
			steps: []step{
				{stdin: "a\n", args: cmdArgs(cmdImport, segVIP, flagFrom, "-", flagDiff)},
				{args: cmdArgs(cmdBump, segVIP)},
			},
			wantMembers: []string{"a"}, wantAnnounced: true, wantMetaKnown: true,
			wantOut:  []string{wantVersionLine, wantMetaV2},
			wantMeta: store.Meta{Version: 2, Layout: store.LayoutSet, Mode: modeLookup, Members: 1, HasMembers: true},
		},
		{
			name: "bump of a lookup segment with no version key and complete metadata is refused", segment: segFlags,
			steps: []step{
				{stdin: "a\n", args: cmdArgs(cmdImport, segFlags, flagFrom, "-")},
				{args: cmdArgs(cmdBump, segFlags)},
			},
			wantErr: segment.ErrLookupBump, wantMembers: []string{"a"}, wantMetaKnown: true,
			wantMeta: store.Meta{Version: 1, Layout: store.LayoutKeys, Mode: modeLookup, Members: 1, HasMembers: true},
		},
	}
}

func refOfSegment(name string) *store.Ref {
	switch name {
	case segFlags:
		return &store.Ref{Name: name, Key: flagsKey, Layout: store.LayoutKeys}
	case segSnap:
		return &store.Ref{Name: name, Key: snapKey, Layout: store.LayoutSet}
	case segNover:
		return &store.Ref{Name: name, Key: noverKey, Layout: store.LayoutSet}
	}

	return &store.Ref{Name: name, Key: liveKey, Layout: store.LayoutSet}
}

func metaKeyOf(name string) string {
	switch name {
	case segFlags:
		return flagsMeta
	case segSnap:
		return snapMeta
	case segNover:
		return noverMeta
	}

	return vipMeta
}

// membersOf reads the members through the store port.
func membersOf(t *testing.T, back store.Store, ref *store.Ref) []string {
	t.Helper()

	got := []string{}

	require.NoError(t, back.Scan(t.Context(), ref, func(ids []string) error {
		got = append(got, ids...)

		return nil
	}))

	slices.Sort(got)

	return got
}

// runWriteCases runs the rows of the write commands against the stores that start gives.
func runWriteCases(t *testing.T, name string, start envStart) {
	t.Helper()

	cases := writeCases()

	for i := range cases {
		tt := &cases[i]

		t.Run(name+"/"+tt.name, func(t *testing.T) {
			t.Parallel()

			connect := start(t)
			ref := refOfSegment(tt.segment)

			if tt.hold {
				holder := connect()
				held, err := holder.Segments.Lock(t.Context(), ref, "other", time.Hour)
				require.NoError(t, err)
				require.True(t, held)
			}

			last := runSteps(t, connect, tt)

			assertOutcome(t, tt, last)
			assertState(t, tt, connect(), ref)
		})
	}
}

// runSteps runs the commands of a row. A step before the last one must succeed.
func runSteps(t *testing.T, connect connectFunc, tt *writeCase) *outcome {
	t.Helper()

	var last *outcome

	for _, one := range tt.steps {
		last = runOn(t, connect, one.stdin, one.args...)
		if tt.wantErr == nil {
			require.NoError(t, last.err)
		}
	}

	return last
}

func assertOutcome(t *testing.T, tt *writeCase, last *outcome) {
	t.Helper()

	if tt.wantErr != nil {
		require.ErrorIs(t, last.err, tt.wantErr)

		if tt.wantCode != 0 {
			assert.Equal(t, tt.wantCode, helper.ExitCodeOf(last.err))
		}
	}

	for _, want := range tt.wantOut {
		assert.Contains(t, last.stdout, want)
	}

	for _, not := range tt.wantNotOut {
		assert.NotContains(t, last.stdout, not)
	}
}

// assertState checks the members, the version key and the metadata through the store port.
func assertState(t *testing.T, tt *writeCase, back *segment.Backend, ref *store.Ref) {
	t.Helper()

	t.Cleanup(back.Admin.Close)

	assert.Equal(t, tt.wantMembers, membersOf(t, back.Segments, ref))

	if tt.versionKey != "" {
		_, announced, err := back.Segments.Value(t.Context(), tt.versionKey)
		require.NoError(t, err)
		assert.Equal(t, tt.wantAnnounced, announced)
	}

	meta, found, err := back.Segments.Meta(t.Context(), metaKeyOf(tt.segment))
	require.NoError(t, err)
	assert.Equal(t, tt.wantMetaKnown, found)

	if tt.wantMetaKnown {
		assert.False(t, meta.UpdatedAt.IsZero())

		assert.NotEmpty(t, meta.Epoch, "every record the writer made has an identity")
		assert.Equal(t, 1, meta.Format)
		assert.Equal(t, normalizeTrimLower, meta.Normalize)
		assert.Equal(t, 40, meta.MaxIDBytes)
		assert.True(t, meta.HasMaxIDBytes)
		assert.Equal(t, "localdev", meta.Writer)

		meta.UpdatedAt, meta.Epoch = tt.wantMeta.UpdatedAt, tt.wantMeta.Epoch
		meta.Format, meta.Normalize, meta.MaxIDBytes, meta.HasMaxIDBytes, meta.Writer = 0, "", 0, false, ""

		assert.Equal(t, tt.wantMeta, meta)
	}
}

func TestRun_write(t *testing.T) {
	t.Parallel()

	for _, one := range envs() {
		runWriteCases(t, one.name, one.start)
	}
}
