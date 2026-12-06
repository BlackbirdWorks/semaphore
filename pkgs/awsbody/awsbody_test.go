package awsbody_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/smithy-go/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
)

const (
	bodySize   = 256 << 10
	calls      = 3
	eventually = 10 * time.Second
	tick       = time.Millisecond
	region     = "us-east-1"
)

// rig is a server that answers a request only after the client has read the last byte of the request body, and a
// client whose request body holds back the last read of net/http (the one that looks for more bytes after the body
// was sent) until the SDK has closed the body, which it does when the response has arrived. That is the order that
// smithy-go gets with a server that is quicker than the client, made certain.
type rig struct {
	server      *httptest.Server
	gate        atomic.Pointer[gate]
	connections atomic.Int32
	waitingRead atomic.Int32 // reads of the client sockets that wait now
}

// gate orders the two sides of one attempt: sent is closed when net/http has read the last byte of the request body
// (the server answers then, not before), open when the SDK is done with the HTTP client (it has closed the body).
type gate struct {
	sent     chan struct{}
	open     chan struct{}
	sendOnce sync.Once
	openOnce sync.Once
}

func newGate() *gate { return &gate{sent: make(chan struct{}), open: make(chan struct{})} }

func (g *gate) bodySent() { g.sendOnce.Do(func() { close(g.sent) }) }

func (g *gate) release() { g.openOnce.Do(func() { close(g.open) }) }

// newRig starts a server that answers every request with status 200, the content type and the body given.
func newRig(t *testing.T, contentType, response string) *rig {
	t.Helper()

	harness := &rig{}
	harness.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-harness.gate.Load().sent:
		case <-r.Context().Done():
			return
		}

		// answer before the body is read, without the server closing the connection for the unread rest
		_ = http.NewResponseController(w).EnableFullDuplex()

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.Itoa(len(response)))
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, response)

		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		_, _ = io.Copy(io.Discard, r.Body)
	}))
	harness.server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			harness.connections.Add(1)
		}
	}
	harness.server.Start()
	t.Cleanup(harness.server.Close)

	return harness
}

// config is the configuration of a client of the rig, with or without the middleware under test.
func (rg *rig) config(hardened bool) aws.Config {
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		var dialer net.Dialer

		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, fmt.Errorf("dial: %w", err)
		}

		return &countedConn{Conn: conn, waiting: &rg.waitingRead}, nil
	}}

	cfg := aws.Config{
		Region:       region,
		Credentials:  credentials.NewStaticCredentialsProvider("id", "secret", ""),
		HTTPClient:   &http.Client{Transport: &holdingTransport{base: transport, rig: rg}},
		BaseEndpoint: aws.String(rg.server.URL),
		Retryer:      func() aws.Retryer { return aws.NopRetryer{} },
		APIOptions: []func(*middleware.Stack) error{func(stack *middleware.Stack) error {
			return stack.Deserialize.Add(openGate{rig: rg}, middleware.After)
		}},
	}

	if hardened {
		return awsbody.Config(&cfg)
	}

	return cfg
}

// passed returns what a read of a wrapped reader returned, as the wrapped reader returned it: [io.EOF] is compared by
// identity by the standard library, so it is never wrapped.
func passed(count int, err error) (int, error) {
	if errors.Is(err, io.EOF) {
		return count, io.EOF
	}

	if err != nil {
		return count, fmt.Errorf("read: %w", err)
	}

	return count, nil
}

// countedConn counts the reads that wait on the socket: one that waits after a call is the connection waiting for
// its next request in the idle pool of the transport.
type countedConn struct {
	net.Conn

	waiting *atomic.Int32
}

func (c *countedConn) Read(buf []byte) (int, error) {
	c.waiting.Add(1)
	defer c.waiting.Add(-1)

	return passed(c.Conn.Read(buf))
}

// holdingTransport gives the body of each request to a body that holds back the read after the last byte.
type holdingTransport struct {
	base *http.Transport
	rig  *rig
}

func (h *holdingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	next := req.Clone(req.Context())

	if req.Body != nil && req.ContentLength > 0 {
		hold := &holdingBody{ReadCloser: req.Body, total: req.ContentLength, gate: h.rig.gate.Load()}
		if _, ok := req.Body.(io.WriterTo); ok {
			next.Body = &holdingWriterTo{holdingBody: hold}
		} else {
			next.Body = hold
		}
	}

	resp, err := h.base.RoundTrip(next)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	return resp, nil
}

// holdingBody has the Read of the body of the SDK, and waits for the SDK to be done before it reads past the end.
type holdingBody struct {
	io.ReadCloser

	gate  *gate
	total int64
	read  int64
}

func (b *holdingBody) Read(buf []byte) (int, error) {
	if b.read >= b.total {
		<-b.gate.open
	}

	got, err := b.ReadCloser.Read(buf)
	b.read += int64(got)

	if b.read >= b.total {
		b.gate.bodySent()
	}

	return passed(got, err)
}

// holdingWriterTo is a holdingBody that has WriteTo as the body of the SDK has it (only when its stream has it).
type holdingWriterTo struct{ *holdingBody }

func (b *holdingWriterTo) WriteTo(w io.Writer) (int64, error) {
	<-b.gate.open

	writerTo, _ := b.ReadCloser.(io.WriterTo)

	written, err := writerTo.WriteTo(w)
	if errors.Is(err, io.EOF) {
		return written, io.EOF
	}

	if err != nil {
		return written, fmt.Errorf("write to: %w", err)
	}

	return written, nil
}

// openGate is the step that opens the gate of the attempt when the HTTP client has returned and the SDK has closed
// the request body (it does that right after the client returns, before it reads the response).
type openGate struct{ rig *rig }

func (openGate) ID() string { return "TestOpenGate" }

func (o openGate) HandleDeserialize(
	ctx context.Context, input middleware.DeserializeInput, next middleware.DeserializeHandler,
) (middleware.DeserializeOutput, middleware.Metadata, error) {
	current := newGate()
	o.rig.gate.Store(current)

	defer current.release()

	out, metadata, err := next.HandleDeserialize(ctx, input)
	if err != nil {
		return out, metadata, fmt.Errorf("deserialize: %w", err)
	}

	return out, metadata, nil
}

// scenario sends one request with a body of bodySize bytes to the rig.
type scenario struct {
	call     func(ctx context.Context, cfg aws.Config, body []byte) error
	name     string
	protocol string
	response string
}

func scenarios() []scenario {
	return []scenario{s3Scenario(), sqsScenario(), dynamoScenario(), kinesisScenario()}
}

// TestConfig_KeepsTheConnectionWhenTheAnswerComesFirst sends several requests in a row to a server that answers
// before it has the whole body. With the configuration of awsbody every call succeeds on the one connection; without
// it net/http takes the closed body for a failed write and closes the connection, so the calls do not share one.
// The rows without the middleware record the defect of smithy-go: when they fail, the SDK has fixed it, and this
// package can go.
func TestConfig_KeepsTheConnectionWhenTheAnswerComesFirst(t *testing.T) {
	t.Parallel()

	for _, tt := range scenarios() {
		for _, hardened := range []bool{true, false} {
			name := tt.name + " without the middleware"
			if hardened {
				name = tt.name + " with the middleware"
			}

			t.Run(name, func(t *testing.T) {
				t.Parallel()

				harness := newRig(t, tt.protocol, tt.response)
				cfg := harness.config(hardened)
				body := bytes.Repeat([]byte("x"), bodySize)

				for range calls {
					// without the middleware the call may fail with "use of closed network connection", or
					// finish before the connection is closed: the connections are what is asserted
					err := tt.call(t.Context(), cfg, body)
					if hardened {
						require.NoError(t, err)

						// the connection is back in the pool of the transport when a read waits on it
						require.Eventually(t, func() bool { return harness.waitingRead.Load() > 0 }, eventually, tick)
					}
				}

				if hardened {
					assert.Equal(t, int32(1), harness.connections.Load(), "one connection for every call")

					return
				}

				assert.Greater(t, harness.connections.Load(), int32(1),
					"smithy-go no longer closes the connection without the middleware: the SDK bug is fixed upstream; "+
						"delete pkgs/awsbody and its call sites")
			})
		}
	}
}
