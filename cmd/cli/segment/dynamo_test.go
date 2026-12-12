package segment_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	ddbBootstrap = `version: 2
connections:
  ddb: {type: dynamodb, region: us-east-1, table: seg_table}
  src: {type: s3, region: us-east-1, bucket: bkt}
`
	ddbSegments = `apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: vip, connection: ddb}
  - {name: cats, connection: ddb, mode: lookup, layout: keys}
`
	ddbBootFile = "ddb.yaml"
	ddbSegFile  = "ddbseg.yaml"
	ddbSnap     = "vip"
	ddbListURL  = "s3://bkt/ids/list.txt"
	ddbKeys     = "cats"
)

// memPlain is the plain part of a backend in memory: the fingerprints of the segments.
type memPlain struct {
	stamps map[string]string
	mu     sync.Mutex
}

func (*memPlain) Ping(context.Context) error { return nil }
func (*memPlain) Close()                     {}

func (m *memPlain) Fingerprint(_ context.Context, name string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	stamp, ok := m.stamps[name]

	return stamp, ok, nil
}

func (m *memPlain) SetFingerprint(_ context.Context, name, stamp string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stamps[name] = stamp

	return nil
}

func (m *memPlain) ForgetFingerprint(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.stamps, name)

	return nil
}

// tooLarge refuses every write of a set, as the DynamoDB adapter does for a set that does not fit in an item.
type tooLarge struct {
	store.Store
}

func (tooLarge) Apply(context.Context, *store.Ref, *store.Change) (int64, bool, error) {
	return 0, true, fmt.Errorf("%w: %w: too many", store.ErrRefused, dynamoproto.ErrSetTooLarge)
}

func (tooLarge) Replace(context.Context, *store.Ref, *store.Replacement) (int64, error) {
	return 0, fmt.Errorf("%w: %w: too many", store.ErrRefused, dynamoproto.ErrSetTooLarge)
}

// fullAfterOne takes the first Apply and refuses the next ones as a set that has grown too large for its item.
type fullAfterOne struct {
	store.Store

	applies *atomic.Int64
}

func (f fullAfterOne) Apply(ctx context.Context, ref *store.Ref, change *store.Change) (int64, bool, error) {
	if f.applies.Add(1) == 1 {
		changed, held, err := f.Store.Apply(ctx, ref, change)
		if err != nil {
			return changed, held, fmt.Errorf("inner apply: %w", err)
		}

		return changed, held, nil
	}

	return 0, true, fmt.Errorf("%w: %w: too many", store.ErrRefused, dynamoproto.ErrSetTooLarge)
}

type ddbWorld struct {
	mem   *segmentstest.Memory
	plain *memPlain
	s3    *fakeS3
}

func newWorld() *ddbWorld {
	return &ddbWorld{mem: segmentstest.NewMemory(), plain: &memPlain{stamps: map[string]string{}}, s3: newFakeS3()}
}

func (w *ddbWorld) run(t *testing.T, wrap func(store.Store) store.Store, stdin string, args ...string) *outcome {
	t.Helper()

	var out, errOut bytes.Buffer

	all := map[string]string{ddbBootFile: ddbBootstrap, ddbSegFile: ddbSegments}

	deps := segment.Deps{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile: func(name string) ([]byte, error) {
			if body, ok := all[name]; ok {
				return []byte(body), nil
			}

			return nil, io.ErrUnexpectedEOF
		},
		Stdin: strings.NewReader(stdin),
		Connect: func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*segment.Backend, error) {
			var seg store.Store = w.mem
			if wrap != nil {
				seg = wrap(seg)
			}

			return &segment.Backend{Plain: w.plain, Segments: seg}, nil
		},
		NewS3: func(context.Context, *connection.S3Spec, string) (segment.S3Client, error) { return w.s3, nil },
	}

	full := append(append([]string{}, args...), "--config", ddbBootFile, "--segments", ddbSegFile)
	err := segment.Run(t.Context(), full, &helper.Streams{Stdout: &out, Stderr: &errOut}, &deps)

	return &outcome{stdout: out.String(), stderr: errOut.String(), err: err}
}

func refFor(name string) *store.Ref {
	layout, kind := store.LayoutSet, redissegment.LayoutSet
	if name == ddbKeys {
		layout, kind = store.LayoutKeys, redissegment.LayoutKeys
	}

	return &store.Ref{Name: name, Key: redissegment.DefaultKey("", name, kind), Layout: layout}
}

func (w *ddbWorld) metaVersion(t *testing.T, name string) string {
	t.Helper()

	return w.mem.Hash(redisproto.MetaKey("", name))["version"]
}

// Every command works for a segment of a dynamodb connection: add, remove, import (with or without --diff), stat and
// bump, through the writer, with the metadata that an import of Valkey leaves.
func TestRun_dynamoCommands(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		stdin       string
		wantVersion string
		steps       [][]string
		wantMembers []string
		wantOut     []string
	}{
		{
			name: "add and remove", segment: ddbSnap,
			steps:       [][]string{{cmdAdd, "a", "b", "c"}, {cmdRemove, "b", "zz"}},
			wantMembers: []string{"a", "c"}, wantOut: []string{wantRemoved1, wantUnchanged1}, wantVersion: "2",
		},
		{
			name: "add on the keys layout", segment: ddbKeys,
			steps:       [][]string{{cmdAdd, "x", "y"}},
			wantMembers: []string{"x", "y"}, wantOut: []string{"added: 2"}, wantVersion: "1",
		},
		{
			name: "add of members that are there changes nothing", segment: ddbSnap,
			steps:       [][]string{{cmdAdd, "a"}, {cmdAdd, "a"}},
			wantMembers: []string{"a"}, wantOut: []string{"added: 0", wantUnchanged1}, wantVersion: "1",
		},
		{
			name:    "import replaces the members",
			segment: ddbSnap,
			stdin:   "b\nc\n",
			steps:   [][]string{{cmdAdd, "a", "b"}, {cmdImport, flagFrom, "-"}},
			wantMembers: []string{
				"b",
				"c",
			},
			wantOut:     []string{wantAdded1, wantRemoved1, wantUnchanged1},
			wantVersion: "2",
		},
		{
			name: "import with --diff on the keys layout", segment: ddbKeys, stdin: "b\nc\n",
			steps:       [][]string{{cmdAdd, "a", "b"}, {cmdImport, flagDiff, flagFrom, "-"}},
			wantMembers: []string{"b", "c"}, wantOut: []string{wantAdded1, wantRemoved1}, wantVersion: "2",
		},
		{
			name: "dry run writes nothing", segment: ddbSnap, stdin: "z\n",
			steps:       [][]string{{cmdAdd, "a"}, {cmdImport, flagDry, flagFrom, "-"}},
			wantMembers: []string{"a"}, wantOut: []string{wantDryRun, wantAdded1, wantRemoved1}, wantVersion: "1",
		},
		{
			name: "dry run of the keys layout writes nothing", segment: ddbKeys, stdin: "z\n",
			steps:       [][]string{{cmdAdd, "a"}, {cmdImport, flagDry, flagFrom, "-"}},
			wantMembers: []string{"a"}, wantOut: []string{wantDryRun}, wantVersion: "1",
		},
		{
			name: "bump raises the version once", segment: ddbSnap,
			steps:       [][]string{{cmdAdd, "a"}, {"bump"}},
			wantMembers: []string{"a"}, wantOut: []string{"meta version: 2"}, wantVersion: "2",
		},
		{
			name:    "stat shows the members and the metadata",
			segment: ddbSnap,
			steps:   [][]string{{cmdAdd, "a", "b"}, {cmdStat}},
			wantMembers: []string{
				"a",
				"b",
			},
			wantOut:     []string{"exists: true", "members: 2", "meta version: 1"},
			wantVersion: "1",
		},
		{
			name: "stat of a segment nobody wrote", segment: ddbSnap,
			steps:   [][]string{{cmdStat}},
			wantOut: []string{"exists: false", "members: 0"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			world := newWorld()

			var last *outcome

			for _, step := range tt.steps {
				stdin := ""
				if step[0] == cmdImport {
					stdin = tt.stdin
				}

				last = world.run(t, nil, stdin, append(step, flagSegment, tt.segment)...)
				require.NoError(t, last.err, step)
			}

			for _, want := range tt.wantOut {
				assert.Contains(t, last.stdout, want)
			}

			assert.ElementsMatch(t, tt.wantMembers, world.mem.Members(refFor(tt.segment)))
			assert.Equal(t, tt.wantVersion, world.metaVersion(t, tt.segment))
		})
	}
}

// A set that does not fit in an item is refused with its own hint and the exit code of invalid input, and writes
// nothing.
func TestRun_dynamoSetTooLarge(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: cmdAdd, args: []string{cmdAdd, "a"}},
		{name: "import", args: []string{cmdImport, flagFrom, "-"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			world := newWorld()
			got := world.run(t, func(inner store.Store) store.Store { return tooLarge{Store: inner} }, "a\n",
				append(tt.args, flagSegment, ddbSnap)...)

			require.ErrorIs(t, got.err, dynamoproto.ErrSetTooLarge)
			assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(got.err))
			assert.Contains(t, got.err.Error(), "use layout: keys")
			assert.Empty(t, world.mem.Members(refFor(ddbSnap)))
			assert.Empty(t, world.metaVersion(t, ddbSnap))
		})
	}
}

// A set that fills up half way is a partial result, not "nothing was written": the hint says that part of the ids
// landed and the exit code is the one of the other partial results, never the one of invalid input.
func TestRun_dynamoSetTooLargeHalfWay(t *testing.T) {
	t.Parallel()

	const written = 16000 // the writer sends this many ids in one call

	var lines strings.Builder

	for i := range written + 1 {
		fmt.Fprintf(&lines, "id%05d\n", i)
	}

	world := newWorld()
	applies := &atomic.Int64{}
	got := world.run(t, func(inner store.Store) store.Store { return fullAfterOne{Store: inner, applies: applies} },
		lines.String(), cmdImport, flagFrom, "-", flagSegment, ddbKeys)

	require.ErrorIs(t, got.err, dynamoproto.ErrSetTooLarge)
	require.ErrorIs(t, got.err, segments.ErrPartial)
	assert.Equal(t, helper.ExitTransport, helper.ExitCodeOf(got.err))
	assert.Contains(t, got.err.Error(), "applied in part")
	assert.NotContains(t, got.err.Error(), "nothing was written")
	assert.Contains(t, got.err.Error(), "16000 added")
	assert.Len(t, world.mem.Members(refFor(ddbKeys)), written)
}

// A stamp "0|<fingerprint>" (an import that changed nothing on a segment with no record) is not trusted while a change
// was begun and not announced, though that change has no version yet.
func TestRun_dynamoSyncPendingWithoutVersion(t *testing.T) {
	t.Parallel()

	probe := newWorld()
	probe.s3.put("ids/list.txt", "a\nb\n")

	args := []string{cmdSync, flagOnce, flagFrom, ddbListURL, flagSegment, ddbSnap}
	require.NoError(t, probe.run(t, nil, "", args...).err)

	world := newWorld()
	world.s3.put("ids/list.txt", "a\nb\n")
	world.plain.stamps[ddbSnap] = "0|" + fingerprintOf(t, probe)
	world.mem.Mark(redisproto.MetaKey("", ddbSnap), "begun-not-announced")

	got := world.run(t, nil, "", args...)
	require.NoError(t, got.err)

	assert.Positive(t, gets(world.s3), "the source is read again")
	assert.ElementsMatch(t, []string{"a", "b"}, world.mem.Members(refFor(ddbSnap)))
}

// The fingerprint of a source is valid for the metadata version that its own import produced, and for no pending mark:
// the same rule as on Valkey. A change by any writer since, or a mark, makes the next round import again.
func TestRun_dynamoSyncFingerprint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		between     func(t *testing.T, world *ddbWorld)
		name        string
		wantMembers []string
		wantRead    bool
	}{
		{
			name:        "nothing changed",
			between:     func(*testing.T, *ddbWorld) {},
			wantMembers: []string{"a", "b"},
			wantRead:    false,
		},
		{
			name: "a writer changed the members", wantMembers: []string{"a", "b"}, wantRead: true,
			between: func(t *testing.T, world *ddbWorld) {
				t.Helper()

				out := world.run(t, nil, "", cmdAdd, "extra", flagSegment, ddbSnap)
				require.NoError(t, out.err)
			},
		},
		{
			name: "a pending mark is left", wantMembers: []string{"a", "b"}, wantRead: true,
			between: func(t *testing.T, world *ddbWorld) {
				t.Helper()

				world.mem.Mark(redisproto.MetaKey("", ddbSnap), "dead-writer")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			world := newWorld()
			world.s3.put("ids/list.txt", "a\nb\n")

			args := []string{cmdSync, flagOnce, flagFrom, ddbListURL, flagSegment, ddbSnap}

			first := world.run(t, nil, "", args...)
			require.NoError(t, first.err)
			assert.ElementsMatch(t, []string{"a", "b"}, world.mem.Members(refFor(ddbSnap)))

			meta, found, err := world.mem.Meta(t.Context(), metaKeyOf(ddbSnap))
			require.NoError(t, err)
			require.True(t, found)
			require.NotEmpty(t, meta.Epoch)
			assert.Equal(t, meta.Epoch+"|"+fingerprintOf(t, world), world.plain.stamps[ddbSnap])

			tt.between(t, world)

			before := gets(world.s3)
			second := world.run(t, nil, "", args...)
			require.NoError(t, second.err)

			assert.ElementsMatch(t, tt.wantMembers, world.mem.Members(refFor(ddbSnap)))

			if tt.wantRead {
				assert.Greater(t, gets(world.s3), before, "a stale stamp reads the source again")
			} else {
				assert.Equal(t, before, gets(world.s3), "an unchanged source is not read")
			}
		})
	}
}

func gets(client *fakeS3) int {
	const prefix = "GET "

	client.mu.Lock()
	defer client.mu.Unlock()

	count := 0

	for _, call := range client.calls {
		if strings.HasPrefix(call, prefix) {
			count++
		}
	}

	return count
}

// fingerprintOf is the fingerprint that the source of the object has: what follows the version in the stamp.
func fingerprintOf(t *testing.T, world *ddbWorld) string {
	t.Helper()

	stamp := world.plain.stamps[ddbSnap]
	_, fp, ok := strings.Cut(stamp, "|")
	require.True(t, ok, stamp)

	return fp
}
