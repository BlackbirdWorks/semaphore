//go:build docker

package segmenttest

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

// The bounds of the waits of a sentinel deployment. They are limits of a deadline, never a pause: every wait ends the
// moment its condition holds.
const (
	sentinelReadyWithin    = 60 * time.Second
	sentinelFailoverWithin = 60 * time.Second
	sentinelPoll           = 100 * time.Millisecond
	sentinelChargeCap      = time.Second
	sentinelHostLimit      = 10 * time.Minute
	sentinelCount          = 3
	dataNodes              = 2
	replicaWaitMs          = 200
	sentinelQuorum         = 2
	sentinelDownAfterMs    = 1000
	sentinelFailoverMs     = 3000
	nameBytes              = 4
	startBytes             = 2
	lowestPort             = 20000
	fallbackCeiling        = 29999
	rangeFileLimit         = 64
	maxOutput              = 1 << 20
	replicaPIDFile         = "/tmp/replica.pid"
	diagnoseLimit          = 8 << 10
	diagnoseWithin         = 10 * time.Second
)

// startAttempts is how many times the setup of a deployment is tried: a port that another process took between the
// pick and the start fails the setup, never an assertion, and the setup is then made again with other ports.
const startAttempts = 4

// errNoPorts is the failure of a span of ports that has fewer free ports than a deployment needs.
var errNoPorts = errors.New("not enough free ports")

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

// StartSentinel starts a deployment and waits until the sentinels agree on one master, one replica and each other. The
// setup is tried again with new ports when a process of it cannot bind (the container stops, or the sentinels never
// agree): that is the only retry, and it covers the fixture, never an assertion of a test.
func StartSentinel(tb testing.TB, opts *SentinelOptions) *Sentinel {
	tb.Helper()

	for range startAttempts {
		dep := tryStart(tb, opts)
		if dep != nil {
			return dep
		}
	}

	require.FailNow(tb, "the sentinel deployment did not start", "after %d attempts", startAttempts)

	return nil
}

// tryStart makes one attempt; it returns nil, with the container removed, when the deployment is not ready within the
// bound or its container stopped.
func tryStart(tb testing.TB, opts *SentinelOptions) *Sentinel {
	tb.Helper()

	ctx := context.Background()

	ports, err := freePorts(dataNodes + sentinelCount)
	require.NoError(tb, err)

	dep := &Sentinel{opts: *opts, MasterName: "mymaster", MasterPort: ports[0], ReplicaPort: ports[1]}

	for _, port := range ports[dataNodes:] {
		dep.Addrs = append(dep.Addrs, net.JoinHostPort("127.0.0.1", port))
	}

	suffix := make([]byte, nameBytes)
	_, err = rand.Read(suffix)
	require.NoError(tb, err)

	node, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image: opts.Image, Name: "reme-sentinel-" + hex.EncodeToString(suffix),
		Entrypoint: []string{"sh", "-c"}, Cmd: []string{dep.script(ports)}, NetworkMode: "host",
		Started: true,
	})
	if err != nil {
		tb.Logf("the deployment did not start (%v): trying again", err)

		//nolint:errcheck // best-effort test container cleanup
		_ = testcontainers.TerminateContainer(node)

		return nil
	}

	dep.container = node

	if !dep.awaitReady(ctx) {
		tb.Logf("the deployment is not ready (a port taken, or the sentinels do not agree): trying again")
		tb.Logf("the logs of the attempt:\n%s", dep.logs())

		//nolint:errcheck // best-effort test container cleanup
		_ = testcontainers.TerminateContainer(node)

		return nil
	}

	testcontainers.CleanupContainer(tb, node)
	tb.Cleanup(func() {
		if tb.Failed() {
			tb.Logf("the logs of the deployment:\n%s", dep.logs())
		}
	})

	return dep
}

// freePorts returns count ports that nothing listens on now. The container takes the ports as they are, so they must be
// known before it starts (it shares the network of the host). They are taken from below the ephemeral range of the
// kernel (net.ipv4.ip_local_port_range), where no outgoing connection of any process can take one in the window between
// this check and the start; a process that listens on one of them is found by the check, or by the retry of the setup.
func freePorts(count int) ([]string, error) {
	high := portCeiling()
	start := make([]byte, startBytes)

	_, err := rand.Read(start)
	if err != nil {
		return nil, fmt.Errorf("random port: %w", err)
	}

	span := high - lowestPort + 1
	first := int(binary.BigEndian.Uint16(start))
	ports := make([]string, 0, count)

	for i := 0; i < span && len(ports) < count; i++ {
		port := strconv.Itoa(lowestPort + (first+i)%span)

		listener, listenErr := (&net.ListenConfig{}).Listen(
			context.Background(), "tcp", net.JoinHostPort("127.0.0.1", port))
		if listenErr != nil {
			continue
		}

		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = listener.Close()

		ports = append(ports, port)
	}

	if len(ports) < count {
		return nil, fmt.Errorf("%w: %d of %d", errNoPorts, len(ports), count)
	}

	return ports, nil
}

// portCeiling is the last port of the span of the ports of a deployment: the port before the ephemeral range of the
// kernel, or 29999 when the range cannot be read or leaves no room.
func portCeiling() int {
	file, err := os.Open("/proc/sys/net/ipv4/ip_local_port_range")
	if err != nil {
		return fallbackCeiling
	}

	//nolint:errcheck // best-effort close during teardown or error rollback
	defer func() { _ = file.Close() }()

	text, err := boundedio.Read(file, rangeFileLimit)
	if err != nil {
		return fallbackCeiling
	}

	fields := strings.Fields(string(text))
	if len(fields) < 1 {
		return fallbackCeiling
	}

	ephemeral, err := strconv.Atoi(fields[0])
	if err != nil || ephemeral-1 < lowestPort+dataNodes+sentinelCount {
		return fallbackCeiling
	}

	return min(ephemeral-1, fallbackCeiling)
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

		//nolint:errcheck // best-effort close during teardown or error rollback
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

	//nolint:errcheck // best-effort close during teardown or error rollback
	tb.Cleanup(func() { _ = client.Close() })

	return client
}

// AwaitReplicated waits until the replica has what the master holds, through the admin client of the deployment: the
// replica acknowledged the writes (WAIT) AND its own link is up and it holds as many keys as the master. The WAIT alone
// is not enough: a replica can acknowledge while its main thread has not yet loaded the data it downloaded, and a
// replica frozen then (as [Sentinel.FreezeReplica] does) and promoted later serves an empty data set.
func (s *Sentinel) AwaitReplicated(tb testing.TB, admin *redis.Client) {
	tb.Helper()

	replica := redis.NewClient(&redis.Options{
		Addr: net.JoinHostPort("127.0.0.1", s.ReplicaPort), Password: s.opts.DataPassword, MaxRetries: -1,
		DialTimeout: time.Second, ReadTimeout: time.Second, DisableIdentity: true,
	})

	//nolint:errcheck // best-effort close during teardown or error rollback
	tb.Cleanup(func() { _ = replica.Close() })

	require.Eventually(tb, func() bool {
		acked, err := admin.Do(context.Background(), "WAIT", 1, replicaWaitMs).Int()
		if err != nil || acked < 1 {
			return false
		}

		want, err := admin.DBSize(context.Background()).Result()
		if err != nil {
			return false
		}

		got, err := replica.DBSize(context.Background()).Result()
		if err != nil || got != want {
			return false
		}

		info, err := replica.Info(context.Background(), "replication").Result()

		return err == nil && strings.Contains(info, "master_link_status:up")
	}, sentinelReadyWithin, sentinelPoll, "the replica did not get the writes")
}

// StopMaster shuts the master down without saving and without waiting for a lagging replica (NOW; a frozen replica lags
// for ever, and a plain SHUTDOWN holds the master for shutdown-timeout, 10 s): its port stops answering
// at once, as a crashed node's does.
func (s *Sentinel) StopMaster(tb testing.TB) {
	tb.Helper()

	cli := strings.Replace(s.opts.Server, "-server", "-cli", 1)
	cmd := []string{cli, "-p", s.MasterPort}

	if s.opts.DataPassword != "" {
		cmd = append(cmd, "-a", s.opts.DataPassword, "--no-auth-warning")
	}

	code, out, err := s.container.Exec(context.Background(), append(cmd, "shutdown", "nosave", "now"))
	require.NoError(tb, err)

	//nolint:errcheck // best-effort diagnostic output read
	body, _ := boundedio.Read(out, maxOutput)
	tb.Logf("shutdown of the master: exit %d %s", code, strings.TrimSpace(string(body)))
}

// FreezeReplica stops the replica process (SIGSTOP) and waits until every sentinel counts it down: no sentinel can then
// promote it, so a master that stops after this call stays without a master until [Sentinel.ThawReplica]. The wait is
// on what the sentinels report, never a pause, so no test depends on winning a race against a failover.
func (s *Sentinel) FreezeReplica(tb testing.TB) {
	tb.Helper()

	s.signalReplica(tb, "STOP")

	for _, addr := range s.Addrs {
		client := s.SentinelClient(addr)

		//nolint:errcheck // best-effort close during teardown or error rollback
		tb.Cleanup(func() { _ = client.Close() })

		require.Eventually(tb, func() bool {
			replicas, err := client.Replicas(context.Background(), s.MasterName).Result()
			if err != nil || len(replicas) == 0 {
				return false
			}

			for _, replica := range replicas {
				if !strings.Contains(replica["flags"], "s_down") {
					return false
				}
			}

			return true
		}, sentinelFailoverWithin, sentinelPoll, "the sentinel %s did not count the frozen replica down", addr)
	}
}

// ThawReplica lets the replica run again (SIGCONT), so that the sentinels can promote it. It first waits until every
// sentinel counts the master down (s_down) and agrees on it (o_down): a sentinel skips a replica that has been cut off
// from its master for longer than ten times down-after-milliseconds plus the time the master has been down in its own
// view, so a replica that notices the loss of the master before the sentinels do (a sentinel that is stalled, or in
// TILT mode, under load) is not a candidate for good. Thawed after the sentinels count the master down, the replica's
// time cut off is always shorter than that. The first election is then over (it aborts with no good replica while
// the replica is frozen) and the next one, after twice the failover timeout, finds the replica.
//
// Why no schedule makes the replica stale: a frozen replica cannot see the master's connection close, so its own
// cut-off clock (master_link_down_since_seconds) starts when it runs again, at the thaw, never at the stop, and the
// time it spent frozen before the stop is not counted. At the thaw every sentinel has had the master down for some
// time d > 0, so the replica's cut-off time is at most the time since the thaw, which stays below
// down-after-milliseconds*10 + d (10 s + d here) at every later moment: the margin is the 10 s, whatever the length of
// the freeze, and the load of the host moves both clocks alike.
//
// The limit that remains is the host itself: a host that stalls puts every sentinel in TILT mode, and no sentinel takes
// a decision for 30 s after each stall. The waits of this helper therefore do not count the polls in which a sentinel
// reports TILT (see awaitHealthy), so a stalled host lengthens the test and never fails it; a host that never stops
// stalling ends the wait after ten minutes, and the dump of the failed wait (sentinel_tilt in INFO sentinel,
// master-link-down-time against down-after-milliseconds*10 plus the master's s-down-time) says whether it was that. No
// wait is retried.
func (s *Sentinel) ThawReplica(tb testing.TB) {
	tb.Helper()

	for _, addr := range s.Addrs {
		client := s.SentinelClient(addr)

		//nolint:errcheck // best-effort close during teardown or error rollback
		tb.Cleanup(func() { _ = client.Close() })

		s.awaitHealthy(tb, func() bool {
			master, err := client.Master(context.Background(), s.MasterName).Result()
			if err != nil {
				return false
			}

			return strings.Contains(master["flags"], "s_down") && strings.Contains(master["flags"], "o_down")
		}, "the sentinel "+addr+" did not count the stopped master down")
	}

	s.signalReplica(tb, "CONT")
}

// AwaitNewMaster waits until the sentinels hand out an address other than old, and returns it. A sentinel that says
// the old address still, or none, is not an answer yet.
func (s *Sentinel) AwaitNewMaster(tb testing.TB, old string) string {
	tb.Helper()

	var got string

	tb.Cleanup(func() {
		if tb.Failed() {
			tb.Logf("what the sentinels and the replica report:\n%s", s.diagnose())
		}
	})

	s.awaitHealthy(tb, func() bool {
		addr, err := s.MasterAddr(context.Background())
		if err != nil || addr == old {
			return false
		}

		got = addr

		return true
	}, "the sentinels did not promote a new master")

	return got
}

// AwaitWrite waits until admin can write key on the new master: a promoted replica takes writes only after the
// sentinels made it the master, and the client finds it by asking them. It counts its budget like
// [Sentinel.AwaitNewMaster].
func (s *Sentinel) AwaitWrite(tb testing.TB, admin *redis.Client, key string, value any) {
	tb.Helper()

	s.awaitHealthy(tb, func() bool {
		return admin.Set(context.Background(), key, value, 0).Err() == nil
	}, "the new master did not take the write of "+key)
}

// awaitHealthy polls cond until it holds. It fails the test when sentinelFailoverWithin of healthy time has passed: a
// poll counts toward it only when no sentinel reports TILT mode at its start and end, and at most sentinelChargeCap per
// poll. A sentinel in TILT takes no decision for 30 s after each stall of its host (a timer that runs more than 2 s
// late), so the time of a stalled host is not time in which a failover could have happened; the sentinels' own report
// tells it, not a longer clock. sentinelHostLimit ends the wait of a host that never stops stalling.
func (s *Sentinel) awaitHealthy(tb testing.TB, cond func() bool, msg string) {
	tb.Helper()

	var spent time.Duration

	//nolint:forbidigo // polls real Redis Sentinel failover duration
	begin := time.Now()

	for spent < sentinelFailoverWithin && time.Since(begin) < sentinelHostLimit {
		tiltBefore := s.inTilt()
		//nolint:forbidigo // measures real wall-clock poll slice excluding TILT mode
		tick := time.Now()

		if cond() {
			return
		}

		//nolint:errcheck // best-effort wait pause; caller checks context or retries
		_ = ctxwait.Sleep(context.Background(), sentinelPoll)

		if !tiltBefore && !s.inTilt() {
			spent += min(time.Since(tick), sentinelChargeCap)
		}
	}

	require.FailNow(tb, "condition never satisfied", "%s (healthy time %s, wall time %s)", msg, spent,
		time.Since(begin))
}

// inTilt tells whether any sentinel reports TILT mode (INFO sentinel: sentinel_tilt:1).
func (s *Sentinel) inTilt() bool {
	for _, addr := range s.Addrs {
		client := s.SentinelClient(addr)
		cmd := redis.NewStringCmd(context.Background(), "info", "sentinel")
		err := client.Process(context.Background(), cmd)

		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = client.Close()

		if err == nil && strings.Contains(cmd.Val(), "sentinel_tilt:1") {
			return true
		}
	}

	return false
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
	fmt.Fprintf(&out, "%s --port %s --replicaof 127.0.0.1 %s%s & echo $! > %s; ",
		s.opts.Server, ports[1], ports[0], common, replicaPIDFile)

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

	_, _ = out.WriteString("wait")

	return out.String()
}

// awaitReady waits until every sentinel sees the master, the replica and the other sentinels. It returns false when
// the bound passes, or the container stopped.
func (s *Sentinel) awaitReady(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, sentinelReadyWithin)
	defer cancel()

	for {
		if s.ready(ctx) {
			return true
		}

		state, err := s.container.State(ctx)
		if err == nil && !state.Running {
			return false
		}

		if ctxwait.Sleep(ctx, sentinelPoll) != nil {
			return false
		}
	}
}

// ready tells whether every sentinel sees the master, one replica and the other sentinels.
func (s *Sentinel) ready(ctx context.Context) bool {
	for _, addr := range s.Addrs {
		client := s.SentinelClient(addr)
		got, err := client.Master(ctx, s.MasterName).Result()

		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = client.Close()

		if err != nil || got["num-slaves"] != "1" || got["num-other-sentinels"] != strconv.Itoa(sentinelCount-1) ||
			got["flags"] != "master" {
			return false
		}
	}

	return true
}

// logs are the logs of the container, as far as they can be read.
func (s *Sentinel) logs() string {
	logs, err := s.container.Logs(context.Background())
	if err != nil {
		return ""
	}

	//nolint:errcheck // best-effort diagnostic output read
	body, _ := boundedio.Read(logs, maxOutput)

	return string(body)
}

// signalReplica sends a signal to the replica process of the container.
func (s *Sentinel) signalReplica(tb testing.TB, signal string) {
	tb.Helper()

	code, out, err := s.container.Exec(context.Background(),
		[]string{"sh", "-c", "kill -" + signal + " $(cat " + replicaPIDFile + ")"})
	require.NoError(tb, err)

	//nolint:errcheck // best-effort diagnostic output read
	body, _ := boundedio.Read(out, maxOutput)
	require.Zero(tb, code, "kill -%s of the replica: %s", signal, strings.TrimSpace(string(body)))
}

// diagnose is what every sentinel and the replica report about the deployment, for the log of a failed wait: the
// sentinels' view of the master, the replicas and the other sentinels, and the replication state of the replica. It is
// bounded, and holds no password (the login is passed to the tool, not printed).
func (s *Sentinel) diagnose() string {
	cli := strings.Replace(s.opts.Server, "-server", "-cli", 1)

	var out strings.Builder

	run := func(port string, login []string, args ...string) {
		cmd := append([]string{"timeout", "5", cli, "-p", port}, login...)
		cmd = append(cmd, args...)
		_, _ = fmt.Fprintf(&out, "--- %s:%s %s\n", "127.0.0.1", port, strings.Join(args, " "))

		ctx, cancel := context.WithTimeout(context.Background(), diagnoseWithin)
		defer cancel()

		_, body, err := s.container.Exec(ctx, cmd)
		if err != nil {
			_, _ = fmt.Fprintf(&out, "exec: %v\n", err)

			return
		}

		//nolint:errcheck // best-effort diagnostic output read
		text, _ := boundedio.Read(body, diagnoseLimit)
		_, _ = out.Write(text)
	}

	sentinelLogin := []string{"--no-auth-warning"}
	if s.opts.SentinelPassword != "" {
		sentinelLogin = append(sentinelLogin, "--user", s.opts.SentinelUser, "--pass", s.opts.SentinelPassword)
	}

	dataLogin := []string{"--no-auth-warning"}
	if s.opts.DataPassword != "" {
		dataLogin = append(dataLogin, "-a", s.opts.DataPassword)
	}

	for _, addr := range s.Addrs {
		//nolint:errcheck // fallback ignores malformed address string
		_, port, _ := net.SplitHostPort(addr)
		run(port, sentinelLogin, "sentinel", "master", s.MasterName)
		run(port, sentinelLogin, "sentinel", "replicas", s.MasterName)
		run(port, sentinelLogin, "sentinel", "sentinels", s.MasterName)
		run(port, sentinelLogin, "info", "sentinel")
	}

	run(s.ReplicaPort, dataLogin, "info", "replication")
	run(s.ReplicaPort, dataLogin, "role")

	return out.String()
}
