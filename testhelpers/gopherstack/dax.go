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
	"time"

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

// errDAXControl is the error of an operation of the control plane that the emulator refused.
var errDAXControl = errors.New("gopherstack: DAX control plane refused the operation")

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
		_ = lis.Close()

		return nil, fmt.Errorf("read the free port of DAX: %w", err)
	}

	srv, err := startContainer(ctx, []string{daxContainerPort + "/tcp"}, map[string]string{
		"DAX_ADVERTISE_HOST": daxHost,
		"DAX_ADVERTISE_PORT": port,
	})
	if err != nil {
		_ = lis.Close()

		return nil, err
	}

	mapped, err := srv.container.PortEndpoint(ctx, daxContainerPort+"/tcp", "")
	if err != nil {
		_ = lis.Close()
		_ = srv.Terminate()

		return nil, fmt.Errorf("get the mapped DAX port: %w", err)
	}

	srv.DAXEndpoint = advertised
	srv.dax = &forwarder{listenAddr: advertised, target: mapped}
	srv.dax.begin(ctx, lis)

	return srv, nil
}

// forwarder copies the connections of one address of this machine to the DAX port that Docker mapped.
type forwarder struct {
	lis        net.Listener
	target     string
	listenAddr string
	conns      []net.Conn
	group      sync.WaitGroup
	mu         sync.Mutex
}

// start listens on the address again (the port is free after [forwarder.stop]) and forwards.
func (f *forwarder) start(ctx context.Context) error {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", f.listenAddr)
	if err != nil {
		return fmt.Errorf("listen for DAX on %s: %w", f.listenAddr, err)
	}

	f.begin(ctx, lis)

	return nil
}

// begin forwards the connections of lis. The forwarding does not end with ctx: only [forwarder.stop] ends it.
func (f *forwarder) begin(ctx context.Context, lis net.Listener) {
	ctx = context.WithoutCancel(ctx)

	f.mu.Lock()
	f.lis = lis
	f.mu.Unlock()

	f.group.Go(func() {
		for {
			inbound, err := lis.Accept()
			if err != nil {
				return
			}

			f.track(inbound)
			f.group.Go(func() { f.pipe(ctx, inbound) })
		}
	})
}

func (f *forwarder) track(conn net.Conn) {
	f.mu.Lock()
	f.conns = append(f.conns, conn)
	f.mu.Unlock()
}

// relayBuffer is the size of the buffer of a copy.
const relayBuffer = 32 << 10

// pipeEnds is the number of copies of a connection: one for each direction.
const pipeEnds = 2

// pipe connects inbound to the target and copies both ways until both directions ended.
func (f *forwarder) pipe(ctx context.Context, inbound net.Conn) {
	outbound, err := (&net.Dialer{Timeout: probeTimeout}).DialContext(ctx, "tcp", f.target)
	if err != nil {
		_ = inbound.Close()

		return
	}

	f.track(outbound)

	done := make(chan struct{}, pipeEnds)
	copyTo := func(dst, src net.Conn) {
		relay(dst, src)
		_ = dst.Close()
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

// stop closes the listener and every connection that went through it, and waits for the copies to end.
func (f *forwarder) stop() {
	f.mu.Lock()

	if f.lis != nil {
		_ = f.lis.Close()
	}

	for _, conn := range f.conns {
		_ = conn.Close()
	}

	f.conns = nil
	f.mu.Unlock()

	f.group.Wait()
}

// StopDAX makes the DAX endpoint unreachable, as a cluster that is down: the connections of the clients are closed and
// new ones are refused. [Server.StartDAXAgain] undoes it. The emulator and its DynamoDB endpoint keep running.
func (s *Server) StopDAX() { s.dax.stop() }

// StartDAXAgain makes the DAX endpoint reachable again, on the same address.
func (s *Server) StartDAXAgain(ctx context.Context) error { return s.dax.start(ctx) }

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

	defer func() { _ = resp.Body.Close() }()

	answer, _ := boundedio.Read(resp.Body, logMaxLine)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: DAX %s: status %d: %s", errDAXControl, operation, resp.StatusCode, answer)
	}

	return nil
}
