//go:build docker

package valkeydial_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// A valkey connection is dialled by the loop, serves the lookups of a bound generation and the version of its key,
// and is closed by Shutdown.
func TestConnectionsValkeyServes(t *testing.T) {
	t.Parallel()

	container, err := redis.Run(t.Context(), "docker.io/valkey/valkey:9-alpine")
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.Endpoint(t.Context(), "")
	require.NoError(t, err)

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{address}})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, client.Do(t.Context(), client.B().Sadd().Key(segKey).Member(memberAlice).Build()).Error())
	require.NoError(t, client.Do(t.Context(), client.B().Set().Key(segVersion).Value("7").Build()).Error())

	doc := "version: 2\nconnections:\n  store: {type: valkey, addresses: [\"" + address + "\"], forceSingleClient: true}\n"
	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: dialtest.Kinds(t, valkeydial.New()), RetryInterval: dialtest.Tick,
	})

	binding, err := conns.Bind("store", []segmentruntime.BoundDefinition{
		{Name: segAudience, Key: segKey, VersionKey: segVersion, Layout: segment.LayoutSet},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	require.Eventually(
		t,
		func() bool { return dialtest.StateOf(conns, "store") == connectedState },
		dialtest.WaitFor,
		dialtest.Tick,
	)

	lookups := []segment.Lookup{{Segment: segAudience, ID: memberAlice}, {Segment: segAudience, ID: "bob"}}
	require.NoError(t, binding.Provider.Contains(t.Context(), lookups))
	assert.Equal(
		t,
		[]segment.State{segment.Member, segment.NotMember},
		[]segment.State{lookups[0].State, lookups[1].State},
	)

	version, err := binding.Versioner.Version(t.Context(), segAudience)
	require.NoError(t, err)
	assert.Equal(t, "v:7", version)

	cancel()

	select {
	case <-done:
	case <-time.After(dialtest.WaitFor):
		assert.Fail(t, "the loop did not stop when its context ended")
	}

	require.NoError(t, conns.Shutdown(t.Context()))
	assert.Equal(t, "closed", dialtest.StateOf(conns, "store"), "the client is gone after Shutdown")
}

// A ring size that crashed valkey-go is a refused setting now, and the largest allowed one serves a real server.
func TestRingScaleEachConn_RealServer(t *testing.T) {
	t.Parallel()

	container, err := redis.Run(t.Context(), "docker.io/valkey/valkey:9-alpine")
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.Endpoint(t.Context(), "")
	require.NoError(t, err)

	for _, scale := range []string{"64", "40", "7"} {
		conn := valkeyConn(
			t,
			`addresses: ["`+address+`"], forceSingleClient: true, client: {ringScaleEachConn: `+scale+`}`,
		)

		_, err = valkeydial.New().Plan(conn, &segmentstore.Env{}).Dial(t.Context())
		require.ErrorIs(t, err, optyaml.ErrSetting, scale)
		require.ErrorContains(
			t,
			err,
			"client.ringScaleEachConn: invalid client setting: expected an integer from 8 to 14",
		)
	}

	conn := valkeyConn(
		t,
		`addresses: ["`+address+`"], forceSingleClient: true, client: {ringScaleEachConn: 14, pipelineMultiplex: 4}`,
	)

	handle, err := valkeydial.New().Plan(conn, &segmentstore.Env{}).Dial(t.Context())
	require.NoError(t, err)
	require.NoError(t, handle.Close())
}
