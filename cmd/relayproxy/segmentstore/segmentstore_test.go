package segmentstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// New describes every connection of the file: its kind, and for a kind that serves segments the type that serves
// them, which implements the interfaces of the modes it can serve.
func TestNew(t *testing.T) {
	t.Parallel()

	const doc = `version: 2
connections:
  cache: {type: redis, addresses: ["127.0.0.1:6379"]}
  fast: {type: valkey, addresses: ["127.0.0.1:6380"]}
  control: {type: file, path: /tmp/control}
`

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	table := segmentstore.New(cfg, testKinds()...)
	require.Len(t, table, 3)

	tests := []struct {
		name         string
		conn         string
		wantKind     string
		wantLookup   bool
		wantSnapshot bool
		wantNoStore  bool
	}{
		{name: kindRedis, conn: connCache, wantKind: kindRedis, wantLookup: true, wantSnapshot: true},
		{name: "valkey", conn: connFast, wantKind: kindValkey, wantLookup: true, wantSnapshot: true},
		{name: kindFile, conn: "control", wantKind: kindFile, wantNoStore: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			facts, found := table.SegmentStore(tt.conn)
			require.True(t, found)
			assert.Equal(t, tt.wantKind, facts.Kind)
			assert.Equal(t, tt.wantNoStore, !facts.Capabilities.Serves())
			assert.Equal(t, tt.wantLookup, segment.SupportsMode(facts.Capabilities, segment.ModeLookup))
			assert.Equal(t, tt.wantSnapshot, segment.SupportsMode(facts.Capabilities, segment.ModeSnapshot))
		})
	}

	_, found := table.SegmentStore("nowhere")
	assert.False(t, found, "a name that the file does not have")
}

// A kind that is not registered cannot serve segments, whatever its type; a later kind replaces an earlier one of
// its type.
func TestNew_Kinds(t *testing.T) {
	t.Parallel()

	const doc = `version: 2
connections:
  cache: {type: redis, addresses: ["127.0.0.1:6379"]}
  fast: {type: valkey, addresses: ["127.0.0.1:6380"]}
`

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	tests := []struct {
		wantServes map[string]bool
		wantKinds  map[string]string
		name       string
		kinds      []segmentstore.Kind
	}{
		{
			name: "none registered", kinds: nil,
			wantServes: map[string]bool{connCache: false, connFast: false},
			wantKinds:  map[string]string{connCache: kindRedis, connFast: kindValkey},
		},
		{
			name: "one registered", kinds: []segmentstore.Kind{fakeKind{typ: bootstrap.TypeRedis}},
			wantServes: map[string]bool{connCache: true, connFast: false},
			wantKinds:  map[string]string{connCache: kindRedis, connFast: kindValkey},
		},
		{
			name:       "a later kind of the same type replaces the earlier",
			kinds:      []segmentstore.Kind{fakeKind{typ: bootstrap.TypeRedis}, noStoreKind{typ: bootstrap.TypeRedis}},
			wantServes: map[string]bool{connCache: false, connFast: false},
			wantKinds:  map[string]string{connCache: kindRedis, connFast: kindValkey},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			table := segmentstore.New(cfg, tt.kinds...)

			for conn, wantServes := range tt.wantServes {
				facts, found := table.SegmentStore(conn)
				require.True(t, found)
				assert.Equal(t, tt.wantKinds[conn], facts.Kind)
				assert.Equal(t, wantServes, facts.Capabilities.Serves(), conn)
			}
		})
	}
}

// A file without connections gives an empty table.
func TestNew_NoConnections(t *testing.T) {
	t.Parallel()

	assert.Empty(t, segmentstore.New(&bootstrap.Config{}))
}
