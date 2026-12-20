package segmentstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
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

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	table := segmentstore.New(cfg, testKinds(t))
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

			facts, found := table.Store(tt.conn)
			require.True(t, found)
			assert.Equal(t, tt.wantKind, facts.Kind)
			assert.Equal(t, tt.wantNoStore, !facts.Capabilities.Serves())
			assert.Equal(t, tt.wantLookup, segment.SupportsMode(&facts.Capabilities, segment.ModeLookup))
			assert.Equal(t, tt.wantSnapshot, segment.SupportsMode(&facts.Capabilities, segment.ModeSnapshot))
		})
	}

	_, found := table.Store("nowhere")
	assert.False(t, found, "a name that the file does not have")
}

// A kind that is not registered cannot serve segments, whatever its type.
func TestNew_Kinds(t *testing.T) {
	t.Parallel()

	const doc = `version: 2
connections:
  cache: {type: redis, addresses: ["127.0.0.1:6379"]}
  fast: {type: valkey, addresses: ["127.0.0.1:6380"]}
`

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	tests := []struct {
		kinds      segmentstore.Kinds
		wantServes map[string]bool
		name       string
	}{
		{name: "none registered", kinds: nil, wantServes: map[string]bool{connCache: false, connFast: false}},
		{
			name: "one registered", kinds: kindsOf(t, fakeKind{typ: bootstrap.TypeRedis}),
			wantServes: map[string]bool{connCache: true, connFast: false},
		},
		{
			name: "a kind that serves nothing", kinds: kindsOf(t, noStoreKind{typ: bootstrap.TypeRedis}),
			wantServes: map[string]bool{connCache: false, connFast: false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			table := segmentstore.New(cfg, tt.kinds)

			for conn, wantServes := range tt.wantServes {
				facts, found := table.Store(conn)
				require.True(t, found)
				assert.Equal(t, map[string]string{connCache: kindRedis, connFast: kindValkey}[conn], facts.Kind)
				assert.Equal(t, wantServes, facts.Capabilities.Serves(), conn)
			}
		})
	}
}

// Two kinds of one type are an error that names the type.
func TestNewKinds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		wantText  string
		kinds     []segmentstore.Kind
		wantTypes []string
	}{
		{name: "none", kinds: nil, wantTypes: nil},
		{
			name:      "two types",
			kinds:     []segmentstore.Kind{fakeKind{typ: kindRedis}, fakeKind{typ: kindValkey}},
			wantTypes: []string{kindRedis, kindValkey},
		},
		{
			name:     "a type twice",
			kinds:    []segmentstore.Kind{fakeKind{typ: kindRedis}, noStoreKind{typ: kindRedis}},
			wantErr:  segmentstore.ErrDuplicateKind,
			wantText: `"redis"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := segmentstore.NewKinds(tt.kinds...)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Contains(t, err.Error(), tt.wantText)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.Len(t, got, len(tt.wantTypes))

			for _, typ := range tt.wantTypes {
				assert.Contains(t, got, typ)
			}
		})
	}
}

// A file without connections gives an empty table.
func TestNew_NoConnections(t *testing.T) {
	t.Parallel()

	assert.Empty(t, segmentstore.New(&bootstrap.Config{}, nil))
}
