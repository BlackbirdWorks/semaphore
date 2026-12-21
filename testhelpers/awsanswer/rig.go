// Package awsanswer is a fake AWS endpoint that answers a request before it has read the whole body, and the
// operations to send to it. It exists to guard one thing: the AWS SDK keeps the connection of a request whose answer
// arrived before the body was fully sent (aws/smithy-go issue 719, fixed in smithy-go v1.31.2).
package awsanswer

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
	"github.com/aws/smithy-go/middleware"
	"github.com/stretchr/testify/require"
)

const (
	// BodySize is the size of the request body of every scenario.
	BodySize    = 256 << 10
	drainBuffer = 32 << 10
	eventually  = 10 * time.Second
	tick        = time.Millisecond
)

// Rig is a server that answers a request only after the client has read the last byte of the request body, and a
// client whose request body holds back the last read of net/http (the one that looks for more bytes after the body
// was sent) until the SDK has closed the body, which it does when the response has arrived. That is the order that
// smithy-go gets with a server that is quicker than the client, made certain.
type Rig struct {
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

// countedConn counts the reads that wait on the socket: one that waits after a call is the connection waiting for
// its next request in the idle pool of the transport.
type countedConn struct {
	net.Conn

	waiting *atomic.Int32
}

// holdingTransport gives the body of each request to a body that holds back the read after the last byte.
type holdingTransport struct {
	base *http.Transport
	rig  *Rig
}

// holdingBody has the Read of the body of the SDK, and waits for the SDK to be done before it reads past the end.
type holdingBody struct {
	io.ReadCloser

	gate  *gate
	total int64
	read  int64
}

// holdingWriterTo is a holdingBody that has WriteTo as the body of the SDK has it (only when its stream has it).
type holdingWriterTo struct{ *holdingBody }

// openGate is the step that opens the gate of the attempt when the HTTP client has returned and the SDK has closed
// the request body (it does that right after the client returns, before it reads the response).
type openGate struct{ rig *Rig }

// Scenario sends one request with a body of BodySize bytes to a rig.
type Scenario struct {
	Call     func(ctx context.Context, cfg aws.Config, body []byte) error
	Name     string
	Protocol string
	Response string
}

func newGate() *gate { return &gate{sent: make(chan struct{}), open: make(chan struct{})} }

func (g *gate) bodySent() { g.sendOnce.Do(func() { close(g.sent) }) }

func (g *gate) release() { g.openOnce.Do(func() { close(g.open) }) }

// NewRig starts a server that answers every request with status 200, the content type and the body given.
func NewRig(t *testing.T, contentType, response string) *Rig {
	t.Helper()

	harness := &Rig{}
	harness.gate.Store(newGate())
	harness.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-harness.gate.Load().sent:
		case <-r.Context().Done():
			return
		}

		// answer before the body is read, without the server closing the connection for the unread rest
		//nolint:errcheck // best-effort full-duplex hint for streaming test server
		_ = http.NewResponseController(w).EnableFullDuplex()

		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.Itoa(len(response)))
		w.WriteHeader(http.StatusOK)
		//nolint:errcheck // best-effort write in test fake server
		_, _ = io.WriteString(w, response)

		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		buf := make([]byte, drainBuffer)

		for {
			_, err := r.Body.Read(buf)
			if err != nil {
				break
			}
		}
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

// Connections is the number of connections the clients of the rig have opened.
func (rg *Rig) Connections() int32 { return rg.connections.Load() }

// WaitIdle waits until the connection of the last call is back in the pool of the transport (a read waits on it).
func (rg *Rig) WaitIdle(t *testing.T) {
	t.Helper()

	require.Eventually(t, func() bool { return rg.waitingRead.Load() > 0 }, eventually, tick)
}

// Apply points the configuration at the rig: its endpoint, a transport that holds back the end of the request body,
// no retries and the step that opens the gate. Everything else in cfg stays as it is.
func (rg *Rig) Apply(cfg *aws.Config) {
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		var dialer net.Dialer

		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, fmt.Errorf("dial: %w", err)
		}

		return &countedConn{Conn: conn, waiting: &rg.waitingRead}, nil
	}}

	cfg.HTTPClient = &http.Client{Transport: &holdingTransport{base: transport, rig: rg}}
	cfg.BaseEndpoint = aws.String(rg.server.URL)
	cfg.Retryer = func() aws.Retryer { return aws.NopRetryer{} }
	cfg.APIOptions = append(cfg.APIOptions, func(stack *middleware.Stack) error {
		return stack.Deserialize.Add(openGate{rig: rg}, middleware.After)
	})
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

func (c *countedConn) Read(buf []byte) (int, error) {
	c.waiting.Add(1)
	defer c.waiting.Add(-1)

	return passed(c.Conn.Read(buf))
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

func (b *holdingWriterTo) WriteTo(w io.Writer) (int64, error) {
	<-b.gate.open

	//nolint:errcheck // optional WriterTo fast path; nil falls back to standard Read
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

// Scenarios are the four operations whose bodies the SDK sends as a stream: S3 PutObject, SQS SendMessageBatch,
// DynamoDB PutItem and Kinesis PutRecords.
func Scenarios() []Scenario {
	return []Scenario{s3Scenario(), sqsScenario(), dynamoScenario(), kinesisScenario()}
}

// Body is a request body of BodySize bytes.
func Body() []byte { return bytes.Repeat([]byte("x"), BodySize) }
