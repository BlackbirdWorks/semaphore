package gopherstack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// daxContainerPort is the port of the DAX data plane in the container.
	daxContainerPort = "8111"
	// daxHost is the address the data plane is advertised on: the emulator runs on the Docker of this machine.
	daxHost = "127.0.0.1"
	// daxTarget is the prefix of the X-Amz-Target header of the control plane of DAX.
	daxTarget = "AmazonDAXV3."
	// daxContentType is the content type of the JSON protocol of DAX.
	daxContentType = "application/x-amz-json-1.1"
	// daxRole is the (not validated) role of the clusters the helper makes.
	daxRole = "arn:aws:iam::000000000000:role/DAXRole"
	// daxParameterGroup is the parameter group of the item cache.
	daxParameterGroup = "item-cache"
	// daxCluster is the name of the cluster the helper makes.
	daxCluster = "semaphore"
	// recordTTLParameter is the parameter of a parameter group that sets the item TTL.
	recordTTLParameter = "record-ttl-millis"
)

// relayBuffer is the size of the buffer of a copy.
const relayBuffer = 32 << 10

// pipeEnds is the number of copies of a connection: one for each direction.
const pipeEnds = 2

// errDAXControl is the error of an operation of the control plane that the emulator refused.
var errDAXControl = errors.New("gopherstack: DAX control plane refused the operation")

// forwarder copies the connections of one address of this machine to the DAX port that Docker mapped. Its listener is
// open from the start to [forwarder.close]: the port is never released, so nothing else can take it while the cluster
// is stopped. A stopped cluster accepts a connection and closes it at once, which is what a client sees of a cluster
// that is down behind a proxy.
type forwarder struct {
	lis   net.Listener
	conns map[net.Conn]struct{}
	// accepted is closed when the accept loop ends, which only [forwarder.close] causes.
	accepted chan struct{}
	target   string
	pipes    sync.WaitGroup
	mu       sync.Mutex
	stopped  bool
	closed   bool
}

// StartDAX starts an emulator of its own whose DAX data plane a client on this machine can reach: [Server.DAXEndpoint]
// names it. A DAX client dials the address that the emulator advertises, not the one it was given, and the emulator
// cannot know the port that Docker maps for it. So the helper takes a free port of this machine, advertises it, and
// forwards its connections to the port that Docker mapped. The caller removes the emulator with [Server.Terminate],
// which stops the forwarding too.
func StartDAX(ctx context.Context) (*Server, error) {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", net.JoinHostPort(daxHost, "0"))
	if err != nil {
		return nil, fmt.Errorf("find a free port for DAX: %w", err)
	}

	advertised := lis.Addr().String()

	_, port, err := net.SplitHostPort(advertised)
	if err != nil {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = lis.Close()

		return nil, fmt.Errorf("read the free port of DAX: %w", err)
	}

	srv, err := startContainer(ctx, []string{daxContainerPort + "/tcp"}, map[string]string{
		"DAX_ADVERTISE_HOST": daxHost,
		"DAX_ADVERTISE_PORT": port,
	})
	if err != nil {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = lis.Close()

		return nil, err
	}

	mapped, err := srv.container.PortEndpoint(ctx, daxContainerPort+"/tcp", "")
	if err != nil {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = lis.Close()
		//nolint:errcheck // best-effort test container cleanup
		_ = srv.Terminate()

		return nil, fmt.Errorf("get the mapped DAX port: %w", err)
	}

	srv.DAXEndpoint = advertised
	srv.dax = &forwarder{target: mapped}
	srv.dax.begin(ctx, lis)

	return srv, nil
}

// begin forwards the connections of lis. The forwarding does not end with ctx: only [forwarder.close] ends it.
func (f *forwarder) begin(ctx context.Context, lis net.Listener) {
	ctx = context.WithoutCancel(ctx)

	f.mu.Lock()
	f.lis = lis
	f.conns = map[net.Conn]struct{}{}
	f.accepted = make(chan struct{})
	f.mu.Unlock()

	go func() {
		defer close(f.accepted)

		for {
			inbound, err := lis.Accept()
			if err != nil {
				return
			}

			// the connection is tracked in the same critical section that decides whether it is let through
			if f.admit(inbound) {
				go func() {
					defer f.pipes.Done()

					f.pipe(ctx, inbound)
				}()
			}
		}
	}()
}

// admit tracks an accepted connection and counts its pipe; it closes the connection and returns false while the
// cluster is stopped or the forwarder is closed.
func (f *forwarder) admit(conn net.Conn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.stopped || f.closed {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = conn.Close()

		return false
	}

	f.conns[conn] = struct{}{}
	f.pipes.Add(1)

	return true
}

// track adds the connection to the set; false (and the connection closed) while the cluster is stopped.
func (f *forwarder) track(conn net.Conn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.stopped || f.closed {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = conn.Close()

		return false
	}

	f.conns[conn] = struct{}{}

	return true
}

// release closes a connection that ended and drops it from the set.
func (f *forwarder) release(conn net.Conn) {
	f.mu.Lock()
	delete(f.conns, conn)
	f.mu.Unlock()

	//nolint:errcheck // best-effort close in test fake/helper
	_ = conn.Close()
}

// pipe connects inbound to the target and copies both ways until both directions ended.
func (f *forwarder) pipe(ctx context.Context, inbound net.Conn) {
	defer f.release(inbound)

	outbound, err := (&net.Dialer{Timeout: probeTimeout}).DialContext(ctx, "tcp", f.target)
	if err != nil {
		return
	}

	if !f.track(outbound) {
		return
	}

	defer f.release(outbound)

	done := make(chan struct{}, pipeEnds)
	copyTo := func(dst, src net.Conn) {
		relay(dst, src)
		//nolint:errcheck // best-effort close in test fake/helper
		_ = dst.Close()
		//nolint:errcheck // best-effort close in test fake/helper
		_ = src.Close()

		done <- struct{}{}
	}

	go copyTo(outbound, inbound)
	go copyTo(inbound, outbound)

	for range pipeEnds {
		<-done
	}
}

// relay writes what src sends to dst until either side ends.
func relay(dst, src net.Conn) {
	buf := make([]byte, relayBuffer)

	for {
		n, err := src.Read(buf)
		if n > 0 {
			_, werr := dst.Write(buf[:n])
			if werr != nil {
				return
			}
		}

		if err != nil {
			return
		}
	}
}

// stop makes the cluster down: every connection that went through the forwarder is closed, the ones that arrive later
// are closed as they are accepted, and the pipes are waited for. The listener stays open.
func (f *forwarder) stop() {
	f.mu.Lock()
	f.stopped = true
	f.closeConnsLocked()
	f.mu.Unlock()

	f.pipes.Wait()
}

// resume lets the connections through again.
func (f *forwarder) resume() {
	f.mu.Lock()
	f.stopped = false
	f.mu.Unlock()
}

// close ends the forwarding for good: it releases the port and waits for the accept loop and the pipes.
func (f *forwarder) close() {
	f.mu.Lock()

	if f.closed {
		f.mu.Unlock()

		return
	}

	f.closed = true
	//nolint:errcheck // best-effort close in test fake/helper
	_ = f.lis.Close()
	f.closeConnsLocked()
	f.mu.Unlock()

	<-f.accepted
	f.pipes.Wait()
}

func (f *forwarder) closeConnsLocked() {
	for conn := range f.conns {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = conn.Close()
	}

	clear(f.conns)
}

// StopDAX makes the DAX endpoint answer as a cluster that is down: the connections of the clients are closed and the
// ones that arrive are closed at once. The port stays bound to the helper, so nothing else can take it.
// [Server.StartDAXAgain] undoes it. The emulator and its DynamoDB endpoint keep running.
// The server must come from [StartDAX]: any other fails the test.
func (s *Server) StopDAX(tb testing.TB) {
	tb.Helper()

	require.NotNil(tb, s.dax, "gopherstack: StopDAX needs a server made by StartDAX")

	s.dax.stop()
}

// StartDAXAgain makes the DAX endpoint forward again, on the same address.
// The server must come from [StartDAX]: any other fails the test.
func (s *Server) StartDAXAgain(tb testing.TB) {
	tb.Helper()

	require.NotNil(tb, s.dax, "gopherstack: StartDAXAgain needs a server made by StartDAX")

	s.dax.resume()
}

// EnableDAXItemCache makes the DAX data plane keep an item cache with the given item TTL (the emulator has none by
// default): it makes a cluster on a parameter group whose record-ttl-millis is set. The TTL is in milliseconds, so it
// is rounded down to them; a TTL of one second or more is expected.
func (s *Server) EnableDAXItemCache(ctx context.Context, ttl time.Duration) error {
	// the fields are named as the wire names them
	type nameValue struct {
		ParameterName  string
		ParameterValue string
	}

	type createGroup struct {
		ParameterGroupName string
		Description        string
	}

	type updateGroup struct {
		ParameterGroupName  string
		ParameterNameValues []nameValue
	}

	type cluster struct {
		ClusterName        string
		NodeType           string
		IamRoleArn         string
		ParameterGroupName string
		ReplicationFactor  int
	}

	steps := []struct {
		body      any
		operation string
	}{
		{createGroup{ParameterGroupName: daxParameterGroup, Description: "item cache"}, "CreateParameterGroup"},
		{cluster{
			ClusterName: daxCluster, NodeType: "dax.r5.large", IamRoleArn: daxRole,
			ParameterGroupName: daxParameterGroup, ReplicationFactor: 1,
		}, "CreateCluster"},
		{updateGroup{ParameterGroupName: daxParameterGroup, ParameterNameValues: []nameValue{
			{ParameterName: recordTTLParameter, ParameterValue: strconv.FormatInt(ttl.Milliseconds(), 10)},
		}}, "UpdateParameterGroup"},
	}

	for _, step := range steps {
		err := s.daxCall(ctx, step.operation, step.body)
		if err != nil {
			return err
		}
	}

	return nil
}

// daxCall sends one operation of the control plane of DAX.
func (s *Server) daxCall(ctx context.Context, operation string, body any) error {
	payload, err := jsonkit.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode DAX %s: %w", operation, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Endpoint+"/", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create DAX %s request: %w", operation, err)
	}

	req.Header.Set("Content-Type", daxContentType)
	req.Header.Set("X-Amz-Target", daxTarget+operation)
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/20260101/%s/dax/aws4_request, SignedHeaders=host, Signature=00",
		AccessKey,
		Region,
	))

	resp, err := (&http.Client{Timeout: probeTimeout}).Do(req)
	if err != nil {
		return fmt.Errorf("DAX %s: %w", operation, err)
	}

	//nolint:errcheck // best-effort HTTP body close after reading or on error path
	defer func() { _ = resp.Body.Close() }()

	//nolint:errcheck // best-effort diagnostic output read
	answer, _ := boundedio.Read(resp.Body, logMaxLine)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: DAX %s: status %d: %s", errDAXControl, operation, resp.StatusCode, answer)
	}

	return nil
}
