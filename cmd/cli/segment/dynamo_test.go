package segment_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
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
	ddbKeys     = "cats"
)

// memPlain is the plain part of a backend in memory: the fingerprints of the segments.
type memPlain struct {
	stamps map[string]string
	mu     sync.Mutex
}

func (m *memPlain) Ping(context.Context) error { return nil }
func (m *memPlain) Close()                     {}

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

	return w.mem.Hash(segments.MetaKey("", name))["version"]
}

// Every command works for a segment of a dynamodb connection: add, remove, import (with or without --diff), stat and
// bump, through the writer, with the metadata that an import of Valkey leaves.
func TestRun_dynamoCommands(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		segment     string
		steps       [][]string
		stdin       string
		wantMembers []string
		wantOut     []string
		wantVersion string
	}{
		{
			name: "add and remove", segment: ddbSnap,
			steps:       [][]string{{"add", "a", "b", "c"}, {"remove", "b", "zz"}},
			wantMembers: []string{"a", "c"}, wantOut: []string{"removed: 1", "unchanged: 1"}, wantVersion: "2",
		},
		{
			name: "add on the keys layout", segment: ddbKeys,
			steps:       [][]string{{"add", "x", "y"}},
			wantMembers: []string{"x", "y"}, wantOut: []string{"added: 2"}, wantVersion: "1",
		},
		{
			name: "add of members that are there changes nothing", segment: ddbSnap,
			steps:       [][]string{{"add", "a"}, {"add", "a"}},
			wantMembers: []string{"a"}, wantOut: []string{"added: 0", "unchanged: 1"}, wantVersion: "1",
		},
		{
			name: "import replaces the members", segment: ddbSnap, stdin: "b\nc\n",
			steps:       [][]string{{"add", "a", "b"}, {"import", "--from", "-"}},
			wantMembers: []string{"b", "c"}, wantOut: []string{"added: 1", "removed: 1", "unchanged: 1"}, wantVersion: "2",
		},
		{
			name: "import with --diff on the keys layout", segment: ddbKeys, stdin: "b\nc\n",
			steps:       [][]string{{"add", "a", "b"}, {"import", "--diff", "--from", "-"}},
			wantMembers: []string{"b", "c"}, wantOut: []string{"added: 1", "removed: 1"}, wantVersion: "2",
		},
		{
			name: "dry run writes nothing", segment: ddbSnap, stdin: "z\n",
			steps:       [][]string{{"add", "a"}, {"import", "--dry-run", "--from", "-"}},
			wantMembers: []string{"a"}, wantOut: []string{"dry run: nothing written", "added: 1", "removed: 1"}, wantVersion: "1",
		},
		{
			name: "dry run of the keys layout writes nothing", segment: ddbKeys, stdin: "z\n",
			steps:       [][]string{{"add", "a"}, {"import", "--dry-run", "--from", "-"}},
			wantMembers: []string{"a"}, wantOut: []string{"dry run: nothing written"}, wantVersion: "1",
		},
		{
			name: "bump raises the version once", segment: ddbSnap,
			steps:       [][]string{{"add", "a"}, {"bump"}},
			wantMembers: []string{"a"}, wantOut: []string{"meta version: 2"}, wantVersion: "2",
		},
		{
			name: "stat shows the members and the metadata", segment: ddbSnap,
			steps:       [][]string{{"add", "a", "b"}, {"stat"}},
			wantMembers: []string{"a", "b"}, wantOut: []string{"exists: true", "members: 2", "meta version: 1"}, wantVersion: "1",
		},
		{
			name: "stat of a segment nobody wrote", segment: ddbSnap,
			steps:   [][]string{{"stat"}},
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
				if step[0] == "import" {
					stdin = tt.stdin
				}

				last = world.run(t, nil, stdin, append(step, "--segment", tt.segment)...)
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

// A set that does not fit in an item is refused with its own hint and the exit code of invalid input, and writes nothing.
func TestRun_dynamoSetTooLarge(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
	}{
		{name: "add", args: []string{"add", "a"}},
		{name: "import", args: []string{"import", "--from", "-"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			world := newWorld()
			got := world.run(t, func(inner store.Store) store.Store { return tooLarge{Store: inner} }, "a\n",
				append(tt.args, "--segment", ddbSnap)...)

			require.ErrorIs(t, got.err, dynamoproto.ErrSetTooLarge)
			assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(got.err))
			assert.Contains(t, got.err.Error(), "use layout: keys")
			assert.Empty(t, world.mem.Members(refFor(ddbSnap)))
			assert.Empty(t, world.metaVersion(t, ddbSnap))
		})
	}
}

// The fingerprint of a source is valid for the metadata version that its own import produced, and for no pending mark:
// the same rule as on Valkey. A change by any writer since, or a mark, makes the next round import again.
func TestRun_dynamoSyncFingerprint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		between     func(t *testing.T, world *ddbWorld)
		name        string
		wantMembers []string
		wantOut     string
	}{
		{name: "nothing changed", between: func(*testing.T, *ddbWorld) {}, wantMembers: []string{"a", "b"}, wantOut: "unchanged"},
		{
			name: "a writer changed the members", wantMembers: []string{"a", "b"}, wantOut: "changed",
			between: func(t *testing.T, world *ddbWorld) {
				t.Helper()

				out := world.run(t, nil, "", "add", "extra", "--segment", ddbSnap)
				require.NoError(t, out.err)
			},
		},
		{
			name: "a pending mark is left", wantMembers: []string{"a", "b"}, wantOut: "changed",
			between: func(t *testing.T, world *ddbWorld) {
				t.Helper()

				_, err := world.mem.SetPending(t.Context(), segments.MetaKey("", ddbSnap), "dead-writer")
				require.NoError(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			world := newWorld()
			world.s3.put("ids/list.txt", "a\nb\n")

			args := []string{"sync", "--once", "--from", "s3://bkt/ids/list.txt", "--segment", ddbSnap}

			first := world.run(t, nil, "", args...)
			require.NoError(t, first.err)
			assert.ElementsMatch(t, []string{"a", "b"}, world.mem.Members(refFor(ddbSnap)))
			assert.Equal(t, "1|"+fingerprintOf(t, world), world.plain.stamps[ddbSnap])

			tt.between(t, world)

			gets := countCalls(world.s3, "GET ")
			second := world.run(t, nil, "", args...)
			require.NoError(t, second.err)

			assert.ElementsMatch(t, tt.wantMembers, world.mem.Members(refFor(ddbSnap)))

			if tt.wantOut == "unchanged" {
				assert.Equal(t, gets, countCalls(world.s3, "GET "), "an unchanged source is not read")
			} else {
				assert.Greater(t, countCalls(world.s3, "GET "), gets, "a stale stamp reads the source again")
			}
		})
	}
}

func countCalls(client *fakeS3, prefix string) int {
	client.mu.Lock()
	defer client.mu.Unlock()

	n := 0

	for _, call := range client.calls {
		if strings.HasPrefix(call, prefix) {
			n++
		}
	}

	return n
}

// fingerprintOf is the fingerprint that the source of the object has: what follows the version in the stamp.
func fingerprintOf(t *testing.T, world *ddbWorld) string {
	t.Helper()

	stamp := world.plain.stamps[ddbSnap]
	_, fp, ok := strings.Cut(stamp, "|")
	require.True(t, ok, stamp)

	return fp
}

