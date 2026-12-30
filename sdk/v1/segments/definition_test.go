package segments_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

const connWest = "west"

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		defs    []segments.Definition
		opts    []segments.Option
	}{
		{name: "valid", defs: definitions()},
		{name: "no segments", defs: nil},
		{name: "no count reserve", opts: []segments.Option{segments.WithCountBudget(time.Second, 0)}},
		{
			name: "no count bound", opts: []segments.Option{segments.WithCountBudget(0, time.Second)},
			wantErr: segments.ErrBadOptions,
		},
		{
			name: "a negative count reserve", opts: []segments.Option{segments.WithCountBudget(time.Second, -1)},
			wantErr: segments.ErrBadOptions,
		},
		{name: "a bad name", defs: []segments.Definition{{Name: "Bad Name"}}, wantErr: segments.ErrBadDefinition},
		{name: "an empty name", defs: []segments.Definition{{}}, wantErr: segments.ErrBadDefinition},
		{name: "a bad mode", defs: []segments.Definition{{Name: "a", Mode: "x"}}, wantErr: segments.ErrBadDefinition},
		{
			name:    "a bad layout",
			defs:    []segments.Definition{{Name: "a", Layout: "x"}},
			wantErr: segments.ErrBadDefinition,
		},
		{
			name: "keys layout needs lookup", defs: []segments.Definition{{Name: "a", Layout: segments.LayoutKeys}},
			wantErr: segments.ErrBadDefinition,
		},
		{
			name:    "a name twice",
			defs:    []segments.Definition{{Name: "a"}, {Name: "a"}},
			wantErr: segments.ErrBadDefinition,
		},
		{
			name: "the same key twice", defs: []segments.Definition{{Name: "a", Key: "k"}, {Name: "b", Key: "k"}},
			wantErr: segments.ErrKeyOverlap,
		},
		{
			name: "a prefix over another key",
			defs: []segments.Definition{
				{Name: "a", Key: "p:", Layout: segments.LayoutKeys, Mode: segments.ModeLookup}, {Name: "b", Key: "p:x"},
			},
			wantErr: segments.ErrKeyOverlap,
		},
		{
			name:    "batch size",
			defs:    definitions(),
			opts:    []segments.Option{segments.WithBatchSize(-1)},
			wantErr: segments.ErrBadOptions,
		},
		{
			name:    "pipeline",
			defs:    definitions(),
			opts:    []segments.Option{segments.WithPipeline(-1)},
			wantErr: segments.ErrBadOptions,
		},
		{
			name:    "share",
			defs:    definitions(),
			opts:    []segments.Option{segments.WithSwapShare(2)},
			wantErr: segments.ErrBadOptions,
		},
		{
			name:    "lock ttl",
			defs:    definitions(),
			opts:    []segments.Option{segments.WithLockTTL(time.Millisecond)},
			wantErr: segments.ErrBadOptions,
		},
		{
			name:    "max id",
			defs:    definitions(),
			opts:    []segments.Option{segments.WithMaxIDBytes(-1)},
			wantErr: segments.ErrBadOptions,
		},
		{
			name:    "normalize",
			defs:    definitions(),
			opts:    []segments.Option{segments.WithNormalize("x")},
			wantErr: segments.ErrBadOptions,
		},
		{
			name: "a nil option",
			defs: definitions(),
			opts: []segments.Option{nil, segments.WithKeyPrefix("p:"), segments.WithLockTTL(time.Hour)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			writer, err := segments.New(segmentstest.NewMemory(), tt.defs, tt.opts...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, writer)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, writer)
		})
	}
}

func TestNewFromDocument(t *testing.T) {
	t.Parallel()

	doc := &flagspec.SegmentsDocument{Segments: []flagspec.SegmentDefinition{
		{Name: "static-one", Members: flagspec.MemberList{"a"}},
		{Name: segVIP, Connection: "main", Version: &flagspec.SegmentVersion{Key: "my:version"}},
		{Name: segCats, Connection: "main", Mode: "lookup", Layout: "keys", Key: "my:cats:"},
	}}

	defs, err := segments.DefinitionsOf(doc, "")
	require.NoError(t, err)
	assert.Equal(t, []segments.Definition{
		{Name: segVIP, VersionKey: "my:version"},
		{Name: segCats, Mode: segments.ModeLookup, Layout: segments.LayoutKeys, Key: "my:cats:"},
	}, defs)

	mem := segmentstest.NewMemory()

	writer, err := segments.NewFromDocument(mem, doc, "main")
	require.NoError(t, err)

	rep, err := writer.Set(instantCtx(t), segVIP, []string{"a"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), rep.Added)
	assert.NotEmpty(t, mem.Version("my:version"))

	_, err = writer.Set(instantCtx(t), "static-one", []string{"a"})
	require.ErrorIs(t, err, segments.ErrUnknownSegment)

	_, err = segments.NewFromDocument(
		mem,
		&flagspec.SegmentsDocument{Segments: []flagspec.SegmentDefinition{{Name: "Bad"}}},
		"",
	)
	require.Error(t, err)
}

func TestDefinitionsOf_connections(t *testing.T) {
	t.Parallel()

	doc := &flagspec.SegmentsDocument{Segments: []flagspec.SegmentDefinition{
		{Name: "east-one", Connection: "east"},
		{Name: "west-one", Connection: connWest},
		{Name: "west-two", Connection: connWest, Mode: "lookup"},
		{Name: "static-one", Members: flagspec.MemberList{"a"}},
	}}

	tests := []struct {
		name       string
		connection string
		wantErr    string
		wantNames  []string
	}{
		{name: "the segments of the east store", connection: "east", wantNames: []string{"east-one"}},
		{name: "the segments of the west store", connection: connWest, wantNames: []string{"west-one", "west-two"}},
		{name: "a connection without segments", connection: "north"},
		{
			name:    "no connection for a document with two",
			wantErr: "the segments document has segments on the connections east, west: name the connection",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			defs, err := segments.DefinitionsOf(doc, tt.connection)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, segments.ErrBadDefinition)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)

			var names []string
			for i := range defs {
				names = append(names, defs[i].Name)
			}

			assert.Equal(t, tt.wantNames, names)
		})
	}

	writer, err := segments.NewFromDocument(segmentstest.NewMemory(), doc, "east")
	require.NoError(t, err)

	_, err = writer.Set(instantCtx(t), "west-one", []string{"a"})
	require.ErrorIs(t, err, segments.ErrUnknownSegment)
}

func TestMetaKey(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "semaphore:segment:{vip}:meta", redisproto.MetaKey("", segVIP))
	assert.Equal(t, "p:{vip}:meta", redisproto.MetaKey("p:", segVIP))
}
