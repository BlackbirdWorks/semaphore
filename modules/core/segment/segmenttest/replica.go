//go:build docker

package segmenttest

import (
	"context"
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/valkey-io/valkey-go"
)

const (
	// serversInPair is the number of servers of the container: the primary and its replica.
	serversInPair = 2
	primaryPort   = "6379"
	replicaPort   = "6380"
	// replicaWaitMillis bounds the WAIT that lets the replica take the writes before the test reads.
	replicaWaitMillis = "10000"
	// replicaCount is the number of replicas that the WAIT of AwaitReplica asks for.
	replicaCount = 1
)

// StartReplicaPair starts one container that runs a Valkey primary and a read-only replica of it, the way a secondary
// region of a Global Datastore serves reads: a write sent to the replica is refused with READONLY. The two are
// reached through the mapped ports of the host. Use [Server.AwaitReplica] after a write to the primary, before a read
// from the replica.
func StartReplicaPair(tb testing.TB) (*Server, *Server) {
	tb.Helper()

	ctx := context.Background()
	script := "valkey-server --port " + primaryPort + " --appendonly no --save '' & " +
		"valkey-server --port " + replicaPort + " --replicaof 127.0.0.1 " + primaryPort + " --appendonly no --save '' & wait"

	node, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image: ValkeyImage, Entrypoint: []string{"sh", "-c"}, Cmd: []string{script},
		ExposedPorts: []string{primaryPort + "/tcp", replicaPort + "/tcp"},
		WaitingFor:   wait.ForLog("Ready to accept connections").WithOccurrence(serversInPair),
		Started:      true,
	})
	testcontainers.CleanupContainer(tb, node)
	require.NoError(tb, err)

	host, err := node.Host(ctx)
	require.NoError(tb, err)

	address := func(port string) *Server {
		mapped, portErr := node.MappedPort(ctx, port+"/tcp")
		require.NoError(tb, portErr)

		return &Server{Addrs: []string{net.JoinHostPort(host, mapped.Port())}, mapped: map[string]string{}}
	}

	return address(primaryPort), address(replicaPort)
}

// AwaitReplica blocks until the replica has every write that was sent to this primary before the call: it writes a
// marker key and sends WAIT 1 behind it on one dedicated connection, and the replica takes writes in order. It is the
// primitive for a test that writes to the primary and reads from the replica; it says nothing of how long the replica
// takes.
func (s *Server) AwaitReplica(tb testing.TB) {
	tb.Helper()

	opt := s.ValkeyOption()
	opt.DisableRetry = false

	client, err := valkey.NewClient(opt)
	require.NoError(tb, err)

	defer client.Close()

	// WAIT covers the writes of its own connection: the marker and the WAIT go through one dedicated connection
	dedicated, release := client.Dedicate()
	defer release()

	results := dedicated.DoMulti(context.Background(),
		dedicated.B().Set().Key("segmenttest:await").Value("1").Build(),
		dedicated.B().Arbitrary("WAIT").Args(strconv.Itoa(replicaCount), replicaWaitMillis).Build(),
	)
	require.NoError(tb, results[0].Error())

	acked, err := results[1].AsInt64()
	require.NoError(tb, err)
	require.Equal(tb, int64(replicaCount), acked, "the replica took the writes")
}
