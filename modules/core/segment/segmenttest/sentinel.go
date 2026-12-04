//go:build docker

package segmenttest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// The bounds of the waits of a sentinel deployment. They are limits of a deadline, never a pause: every wait ends the
// moment its condition holds.
const (
	sentinelReadyWithin    = 60 * time.Second
	sentinelFailoverWithin = 60 * time.Second
	sentinelPoll           = 100 * time.Millisecond
	sentinelCount          = 3
	dataNodes              = 2
	replicaWaitMs          = 200
	sentinelQuorum         = 2
	sentinelDownAfterMs    = 1000
	sentinelFailoverMs     = 3000
	nameBytes              = 4
	maxOutput              = 1 << 20
)

// SentinelOptions sets what a [Sentinel] deployment runs. A zero value is a Valkey deployment with no password.
type SentinelOptions struct {
	// Image is the server image; Server is the name of its server program (valkey-server or redis-server).
	Image, Server string
	// DataPassword is the password of the master and of the replica; empty means none.
	DataPassword string
	// SentinelUser and SentinelPassword are the login of the sentinels; empty means none. A user needs a password.
	SentinelUser, SentinelPassword string
}

// Sentinel is one master, one replica and three sentinels that run in one container (`reme-...`) in the network of
// the host, on its loopback address: the addresses the sentinels hand out (127.0.0.1:port) are the ones a client on the
// host dials.
type Sentinel struct {
	container testcontainers.Container
	opts      SentinelOptions
	// MasterName is the name that the sentinels monitor the master by.
	MasterName string
	// MasterPort is the port of the master at the start.
	MasterPort string
	// ReplicaPort is the port of the replica at the start.
	ReplicaPort string
	// Addrs are the sentinels, host:port.
	Addrs []string
}

// StartSentinel starts a deployment and waits until the sentinels agree on one master, one replica and each other.
func StartSentinel(tb testing.TB, opts *SentinelOptions) *Sentinel {
	tb.Helper()

	ctx := context.Background()
	ports := freePorts(tb, dataNodes+sentinelCount)
	dep := &Sentinel{
		opts: *opts, MasterName: "mymaster", MasterPort: ports[0], ReplicaPort: ports[1],
	}

	for _, port := range ports[dataNodes:] {
		dep.Addrs = append(dep.Addrs, net.JoinHostPort("127.0.0.1", port))
	}

	suffix := make([]byte, nameBytes)
	_, err := rand.Read(suffix)
	require.NoError(tb, err)

	node, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image: opts.Image, Name: "reme-sentinel-" + hex.EncodeToString(suffix),
		Entrypoint: []string{"sh", "-c"}, Cmd: []string{dep.script(ports)}, NetworkMode: "host",
		Started: true,
	})
	testcontainers.CleanupContainer(tb, node)
	require.NoError(tb, err)

	dep.container = node

	tb.Cleanup(func() {
		if tb.Failed() {
			logs, logErr := node.Logs(context.Background())
			if logErr == nil {
				body, _ := boundedio.Read(logs, maxOutput)
				tb.Logf("the logs of the deployment:\n%s", body)
			}
		}
	})

	dep.awaitReady(tb)

	return dep
}

// freePorts returns n ports that nothing listens on now. The container takes the ports as they are, so they must be
// known before the container starts (it shares the network of the host). The window between the pick and the start is
// the only one of this helper.
func freePorts(tb testing.TB, count int) []string {
	tb.Helper()

	listeners := make([]net.Listener, 0, count)
	ports := make([]string, 0, count)

	for range count {
		listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
		require.NoError(tb, err)

		listeners = append(listeners, listener)

		_, port, err := net.SplitHostPort(listener.Addr().String())
		require.NoError(tb, err)

		ports = append(ports, port)
	}

	for _, listener := range listeners {
		require.NoError(tb, listener.Close())
	}

	return ports
}

// SentinelClient is a go-redis client of one sentinel, for the questions the sentinel answers.
func (s *Sentinel) SentinelClient(addr string) *redis.SentinelClient {
	return redis.NewSentinelClient(&redis.Options{
		Addr: addr, Username: s.opts.SentinelUser, Password: s.opts.SentinelPassword, MaxRetries: -1,
		DialTimeout: time.Second, ReadTimeout: time.Second, DisableIdentity: true,
	})
}

// MasterAddr asks the sentinels, one after the other, for the address of the master.
func (s *Sentinel) MasterAddr(ctx context.Context) (string, error) {
	var last error

	for _, addr := range s.Addrs {
		client := s.SentinelClient(addr)
		got, err := client.GetMasterAddrByName(ctx, s.MasterName).Result()

		_ = client.Close()

		if err == nil && len(got) == 2 {
			return net.JoinHostPort(got[0], got[1]), nil
		}

		last = err
	}

	return "", fmt.Errorf("no sentinel knows the master: %w", last)
}

// Admin is a go-redis client that finds the master through the sentinels: the writes of a test. It rides out a
// failover by itself, within its retries.
func (s *Sentinel) Admin(tb testing.TB) *redis.Client {
	tb.Helper()

	client := redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName: s.MasterName, SentinelAddrs: s.Addrs, Password: s.opts.DataPassword,
		SentinelUsername: s.opts.SentinelUser, SentinelPassword: s.opts.SentinelPassword,
		DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, MaxRetries: -1,
	})

	tb.Cleanup(func() { _ = client.Close() })

	return client
}

// AwaitReplicated waits until the replica has what the master holds, through the admin client of the deployment.
func (*Sentinel) AwaitReplicated(tb testing.TB, admin *redis.Client) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		acked, err := admin.Do(context.Background(), "WAIT", 1, replicaWaitMs).Int()

		return err == nil && acked >= 1
	}, sentinelReadyWithin, sentinelPoll, "the replica did not get the writes")
}

// StopMaster shuts the master down without saving: its port stops answering at once, as a crashed node's does.
func (s *Sentinel) StopMaster(tb testing.TB) {
	tb.Helper()

	cli := strings.Replace(s.opts.Server, "-server", "-cli", 1)
	cmd := []string{cli, "-p", s.MasterPort}

	if s.opts.DataPassword != "" {
		cmd = append(cmd, "-a", s.opts.DataPassword, "--no-auth-warning")
	}

	code, out, err := s.container.Exec(context.Background(), append(cmd, "shutdown", "nosave"))
	require.NoError(tb, err)

	body, _ := boundedio.Read(out, maxOutput)
	tb.Logf("shutdown of the master: exit %d %s", code, strings.TrimSpace(string(body)))
}

// AwaitNewMaster waits until the sentinels hand out an address other than old, and returns it. A sentinel that says
// the old address still, or none, is not an answer yet.
func (s *Sentinel) AwaitNewMaster(tb testing.TB, old string) string {
	tb.Helper()

	var got string

	require.Eventually(tb, func() bool {
		addr, err := s.MasterAddr(context.Background())
		if err != nil || addr == old {
			return false
		}

		got = addr

		return true
	}, sentinelFailoverWithin, sentinelPoll, "the sentinels did not promote a new master")

	return got
}

// script is the shell script that starts the five processes.
func (s *Sentinel) script(ports []string) string {
	var out strings.Builder

	data := ""
	if s.opts.DataPassword != "" {
		data = " --requirepass " + s.opts.DataPassword + " --masterauth " + s.opts.DataPassword
	}

	common := " --bind 127.0.0.1 --save '' --appendonly no --replica-announce-ip 127.0.0.1" + data

	fmt.Fprintf(&out, "%s --port %s%s & ", s.opts.Server, ports[0], common)
	fmt.Fprintf(&out, "%s --port %s --replicaof 127.0.0.1 %s%s & ", s.opts.Server, ports[1], ports[0], common)

	for i, port := range ports[dataNodes:] {
		conf := "/tmp/sentinel-" + strconv.Itoa(i) + ".conf"
		lines := []string{
			"port " + port, "bind 127.0.0.1",
			fmt.Sprintf("sentinel monitor %s 127.0.0.1 %s %d", s.MasterName, ports[0], sentinelQuorum),
			fmt.Sprintf("sentinel down-after-milliseconds %s %d", s.MasterName, sentinelDownAfterMs),
			fmt.Sprintf("sentinel failover-timeout %s %d", s.MasterName, sentinelFailoverMs),
			"sentinel parallel-syncs " + s.MasterName + " 1",
		}

		if s.opts.DataPassword != "" {
			lines = append(lines, "sentinel auth-pass "+s.MasterName+" "+s.opts.DataPassword)
		}

		if s.opts.SentinelPassword != "" {
			lines = append(lines,
				"user default off",
				"user "+s.opts.SentinelUser+" on >"+s.opts.SentinelPassword+" ~* &* +@all",
				"sentinel sentinel-user "+s.opts.SentinelUser,
				"sentinel sentinel-pass "+s.opts.SentinelPassword,
			)
		}

		fmt.Fprintf(&out, "printf '%%s\\n' '%s' > %s && %s %s --sentinel & ",
			strings.Join(lines, "' '"), conf, s.opts.Server, conf)
	}

	out.WriteString("wait")

	return out.String()
}

// awaitReady waits until a sentinel sees the replica and the two other sentinels, and the replica has synced.
func (s *Sentinel) awaitReady(tb testing.TB) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		for _, addr := range s.Addrs {
			client := s.SentinelClient(addr)
			got, err := client.Master(context.Background(), s.MasterName).Result()

			_ = client.Close()

			if err != nil || got["num-slaves"] != "1" || got["num-other-sentinels"] != strconv.Itoa(sentinelCount-1) ||
				got["flags"] != "master" {
				return false
			}
		}

		return true
	}, sentinelReadyWithin, sentinelPoll, "the sentinels did not agree on a master, a replica and each other")
}
