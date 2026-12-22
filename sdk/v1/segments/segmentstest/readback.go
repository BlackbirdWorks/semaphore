package segmentstest

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	readBackMaxID = 8
	readBackAlice = "alice"
	readBackBob   = "bob"
)

// ReadBackSpec says what a [ReadBack] reads: the segment the writer wrote, and the rules the relay reads it with. They
// are the same rules on both sides: the normalisation and the longest id.
type ReadBackSpec struct {
	// Definition is the segment, as the writer has it: name, key, mode and layout.
	Definition segments.Definition
	// Normalize is the normalisation of the relay for the segment.
	Normalize resolver.Normalization
	// MaxIDBytes is the longest id that the relay looks up.
	MaxIDBytes int
}

// ReadBack is the relay side of one segment: the reader that the relay itself uses (the resolver in front of the
// provider for a lookup, the snapshot source for a snapshot), on the store that the writer wrote to.
type ReadBack interface {
	// Contains asks the relay whether each id is a member, in the order of the ids.
	Contains(ctx context.Context, ids ...string) ([]bool, error)
	// Members lists what the relay reads of the segment as a whole. ok is false when the relay cannot list the
	// segment (the keys layout has no list).
	Members(ctx context.Context) (members []string, ok bool, err error)
}

// ReadBackRig is a store with a writer side and a relay side. It is called once for each row.
type ReadBackRig func(t *testing.T) (writerSide store.Store, relaySide RelaySide)

// RelaySide makes the relay-side reader of one segment.
type RelaySide func(spec ReadBackSpec) ReadBack

// ReadBackOption changes what [RunReadBack] runs.
type ReadBackOption func(*readBackConfig)

type readBackConfig struct {
	caps *segment.StoreCapabilities
}

type readBackRow struct {
	name string
	// seed is written with Set first, then remove with Remove.
	seed   []string
	remove []string

	// the answers of the relay
	wantMembers     []string
	wantFound       []string
	wantAbsent      []string
	wantRejectedBig int64
	// empty replaces the members by none, as the last step.
	empty bool
}

// WithReadBackCapabilities gives the capabilities that the relay-side adapter states (for example
// redissegment.Capabilities()). A shape whose mode the adapter does not serve is skipped, and the name of the skipped
// shape says so. Without it every shape runs.
func WithReadBackCapabilities(caps *segment.StoreCapabilities) ReadBackOption {
	return func(c *readBackConfig) { c.caps = caps }
}

func readBackRows() []readBackRow {
	return []readBackRow{
		{
			name: "members written are read back, normalised", seed: []string{" Alice ", "BOB"},
			wantMembers: []string{readBackAlice, readBackBob},
			wantFound:   []string{readBackAlice, "  ALICE ", readBackBob},
			wantAbsent:  []string{"carol"},
		},
		{
			name:        "a removed member is absent",
			seed:        []string{readBackAlice, readBackBob},
			remove:      []string{readBackBob},
			wantMembers: []string{readBackAlice},
			wantFound:   []string{readBackAlice},
			wantAbsent:  []string{readBackBob},
		},
		{
			name:        "an over-long id is refused by the one length rule",
			seed:        []string{"ok", "abcdefghi", "  ABCDEFGH  "},
			wantMembers: []string{"abcdefgh", "ok"}, wantFound: []string{"ok", " ABCDEFGH ", "abcdefgh"},
			wantAbsent: []string{"abcdefghi", "  ABCDEFGHI  "}, wantRejectedBig: 1,
		},
		{
			name: "an empty set has no member", seed: []string{readBackAlice}, empty: true,
			wantMembers: nil, wantAbsent: []string{readBackAlice},
		},
	}
}

// RunReadBack is the contract between the writer and the relay: for each mode of a segment (lookup and snapshot) and
// each layout the writer supports, what the writer stores is what the relay reads. Members written are present,
// members removed are absent, an id over the limit is refused on both sides by the one rule
// ([resolver.KeyWithin]) and an empty set has no member. The rig gives a store for the writer and the reader of the
// relay on the same store, so the two cannot drift apart without a row failing.
func RunReadBack(t *testing.T, rig ReadBackRig, opts ...ReadBackOption) {
	t.Helper()

	var cfg readBackConfig

	for _, opt := range opts {
		opt(&cfg)
	}

	layouts := []struct {
		name   string
		mode   segments.Mode
		layout segments.Layout
	}{
		{name: "snapshot set", mode: segments.ModeSnapshot, layout: segments.LayoutSet},
		{name: "lookup set", mode: segments.ModeLookup, layout: segments.LayoutSet},
		{name: "lookup keys", mode: segments.ModeLookup, layout: segments.LayoutKeys},
	}

	for shapeNo, shape := range layouts {
		name := shape.name
		skip := ""

		if cfg.caps != nil && !segment.SupportsMode(cfg.caps, segment.Mode(shape.mode)) {
			skip = "the adapter does not serve the " + string(shape.mode) + " mode"
			name += " (skipped: " + skip + ")"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if skip != "" {
				t.Skip(skip)
			}

			rows := readBackRows()
			for i := range rows {
				row := &rows[i]

				t.Run(row.name, func(t *testing.T) {
					t.Parallel()

					runReadBackRow(
						t,
						rig,
						row,
						shape.mode,
						shape.layout,
						"rb-"+strconv.Itoa(shapeNo)+"-"+strconv.Itoa(i),
					)
				})
			}
		})
	}
}

func runReadBackRow(
	t *testing.T, rig ReadBackRig, row *readBackRow, mode segments.Mode, layout segments.Layout, name string,
) {
	t.Helper()

	backend, relaySide := rig(t)

	key := "readback:" + name
	if layout == segments.LayoutKeys {
		key += ":"
	}

	def := segments.Definition{Name: name, Key: key, VersionKey: key + "-version", Mode: mode, Layout: layout}

	writer, err := segments.New(backend, []segments.Definition{def},
		segments.WithNormalize(segments.NormalizeTrimLower), segments.WithMaxIDBytes(readBackMaxID))
	require.NoError(t, err)

	ctx := WithInstantWaits(t.Context())

	rep, err := writer.Set(ctx, name, row.seed)
	require.NoError(t, err)
	assert.Equal(t, row.wantRejectedBig, rep.Rejected.TooLong)

	if len(row.remove) > 0 {
		_, err = writer.Remove(ctx, name, row.remove)
		require.NoError(t, err)
	}

	if row.empty {
		_, err = writer.Set(ctx, name, nil, segments.WithAllowEmpty())
		require.NoError(t, err)
	}

	reader := relaySide(
		ReadBackSpec{Definition: def, Normalize: resolver.NormalizeTrimLower, MaxIDBytes: readBackMaxID},
	)

	if members, ok, listErr := reader.Members(ctx); ok {
		require.NoError(t, listErr)
		assert.ElementsMatch(t, row.wantMembers, members)
	}

	found, err := reader.Contains(ctx, row.wantFound...)
	require.NoError(t, err)

	for i, id := range row.wantFound {
		assert.True(t, found[i], "%q is a member for the relay", id)
	}

	absent, err := reader.Contains(ctx, row.wantAbsent...)
	require.NoError(t, err)

	for i, id := range row.wantAbsent {
		assert.False(t, absent[i], "%q is not a member for the relay", id)
	}
}
