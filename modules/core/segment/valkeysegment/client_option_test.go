package valkeysegment_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

func TestClientOption(t *testing.T) {
	t.Parallel()

	// a command is built by the builder of a client, which only needs to connect
	client, err := valkey.NewClient(*newStubServer(t).clientOption())
	require.NoError(t, err)
	t.Cleanup(client.Close)

	builder := client.B()

	sscan := builder.Sscan().Key("k").Cursor(0).Build()
	get := builder.Get().Key("k").Build()
	smismember := builder.Smismember().Key("k").Member("a").Build()
	exists := builder.Exists().Key("k").Build()
	toReplicas := func(valkey.Completed) bool { return true }

	tests := []struct {
		name                 string
		wantUser             string
		replicaCommands      []valkey.Completed
		wantRouted           []bool
		wantAddress          []string
		opts                 valkeysegment.Options
		base                 valkey.ClientOption
		wantBlockingPipeline int
		wantAlways           bool
		wantDisableRetry     bool
		wantReplicaChoice    bool
	}{
		{
			name: "defaults are safe", wantAlways: true, wantDisableRetry: true, wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "always", opts: valkeysegment.Options{Pipelining: valkeysegment.PipeliningAlways},
			wantAlways: true, wantDisableRetry: true, wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "auto is the library default", opts: valkeysegment.Options{Pipelining: valkeysegment.PipeliningAuto},
			wantDisableRetry: true, wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "retry", opts: valkeysegment.Options{Retry: true}, wantAlways: true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "blocking pipeline threshold", opts: valkeysegment.Options{BlockingPipeline: 500},
			wantAlways: true, wantDisableRetry: true, wantBlockingPipeline: 500,
		},
		{
			name: "the settings of the client are overridden and the rest is kept",
			base: valkey.ClientOption{
				InitAddress: []string{"a:1"}, Username: "u", DisableAutoPipelining: true, BlockingPipeline: 7,
			},
			wantAddress: []string{"a:1"}, wantUser: "u", wantAlways: true, wantDisableRetry: true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "no replica choice stays none", wantAlways: true, wantDisableRetry: true,
			wantBlockingPipeline: math.MaxInt,
		},
		{
			name: "a snapshot read never goes to a replica, the other commands keep the choice of the caller",
			base: valkey.ClientOption{SendToReplicas: toReplicas}, wantAlways: true, wantDisableRetry: true,
			wantBlockingPipeline: math.MaxInt, wantReplicaChoice: true,
			replicaCommands: []valkey.Completed{sscan, get, smismember, exists},
			wantRouted:      []bool{false, false, true, true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := tt.base

			got := valkeysegment.ClientOption(&tt.base, &tt.opts)

			assert.Equal(t, tt.wantAlways, got.AlwaysPipelining)
			assert.False(t, got.DisableAutoPipelining)
			assert.True(t, got.DisableCache, "lookups are never cached by the client")
			assert.Equal(t, tt.wantDisableRetry, got.DisableRetry)
			assert.Equal(t, tt.wantBlockingPipeline, got.BlockingPipeline)
			assert.Equal(t, tt.wantAddress, got.InitAddress)
			assert.Equal(t, tt.wantUser, got.Username)
			assert.Equal(t, before.BlockingPipeline, tt.base.BlockingPipeline, "the base is not changed")
			assert.Equal(t, tt.wantReplicaChoice, got.SendToReplicas != nil)

			if tt.wantReplicaChoice {
				routed := make([]bool, 0, len(tt.replicaCommands))
				for _, cmd := range tt.replicaCommands {
					routed = append(routed, got.SendToReplicas(cmd))
				}

				require.Equal(t, tt.wantRouted, routed)
			}
		})
	}
}
