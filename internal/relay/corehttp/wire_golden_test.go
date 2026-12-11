package corehttp_test

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// wireFlags is the flags of the wire golden test: flagsYAML and a float flag.
const wireFlags = flagsYAML + `
float-flag:
  variations: {a: 1.5, b: 2.5}
  defaultRule: {name: default, variation: a}
`

// wireRequest is one request of the wire golden test, sent on a raw connection so that the framing is the test's.
type wireRequest struct {
	name string
	path string
	// key is the API key; empty sends none.
	key string
	// contentType is the Content-Type header; empty sends application/json.
	contentType string
	// length is the Content-Length header: empty sends none, lengthChunked sends Transfer-Encoding: chunked.
	length string
	// sent is what goes on the wire after the headers; the write side closes after it.
	sent string
}

// wireJSON is a request with the body as its own declared length.
func wireJSON(name, path, key, body string) wireRequest {
	return wireRequest{name: name, path: path, key: key, length: strconv.Itoa(len(body)), sent: body}
}

func wireRequests() []wireRequest {
	const vip = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

	const plain = `{"context":{"targetingKey":"user-1"}}`

	// A declared length over the limit goes with a short body: the server refuses on the header and reads no more, and
	// a client that kept writing a megabyte would race the close of the connection.
	over := strings.Repeat(" ", 1<<20+1)

	single := func(flag string) string { return pathOFREPOne + flag }

	return []wireRequest{
		wireJSON("single boolean", single("bool-flag"), tenantKey, vip),
		wireJSON("single string", single("string-flag"), tenantKey, plain),
		wireJSON("single integer", single("number-flag"), tenantKey, plain),
		wireJSON("single float", single("float-flag"), tenantKey, plain),
		wireJSON("single object", single("json-flag"), tenantKey, plain),
		wireJSON("single flag not found", single("missing-flag"), tenantKey, plain),
		wireJSON("single unauthorised", single("bool-flag"), "", plain),
		wireJSON("single wrong key", single("bool-flag"), "other-key", plain),
		{
			name: "single wrong content type", path: single("bool-flag"), key: tenantKey, contentType: "text/plain",
			length: strconv.Itoa(len(plain)), sent: plain,
		},
		wireJSON("single invalid JSON", single("bool-flag"), tenantKey, `{"context":`),
		{
			name: "single over the limit, declared", path: single("bool-flag"), key: tenantKey,
			length: strconv.Itoa(len(over)), sent: vip,
		},
		{
			name: "single over the limit, chunked", path: single("bool-flag"), key: tenantKey,
			length: lengthChunked, sent: strconv.FormatInt(int64(len(over)), 16) + "\r\n" + over + "\r\n0\r\n\r\n",
		},
		{
			name: "single declared longer than sent", path: single("bool-flag"), key: tenantKey,
			length: strconv.Itoa(len(vip) + 10), sent: vip,
		},
		{
			name: "single declared shorter than sent", path: single("bool-flag"), key: tenantKey,
			length: strconv.Itoa(len(vip) - 10), sent: vip,
		},
		wireJSON("bulk success", pathOFREPBulk, tenantKey, vip),
		wireJSON("bulk success plain", pathOFREPBulk, tenantKey, plain),
		{
			name: "bulk over the limit, declared", path: pathOFREPBulk, key: tenantKey,
			length: strconv.Itoa(len(over)), sent: vip,
		},
		{
			name: "bulk over the limit, chunked", path: pathOFREPBulk, key: tenantKey,
			length: lengthChunked, sent: strconv.FormatInt(int64(len(over)), 16) + "\r\n" + over + "\r\n0\r\n\r\n",
		},
		{
			name: "bulk declared longer than sent", path: pathOFREPBulk, key: tenantKey,
			length: strconv.Itoa(len(vip) + 10), sent: vip,
		},
		{
			name: "bulk declared shorter than sent", path: pathOFREPBulk, key: tenantKey,
			length: strconv.Itoa(len(vip) - 10), sent: vip,
		},
	}
}

// wireVolatile are the response headers that differ from one request to the next.
var wireVolatile = []string{"Date", "X-Request-Id"}

// wireExchange sends the request on a new connection to the server and renders what the client reads: the status
// line, the headers except the volatile ones (sorted, with every value) and the body.
func wireExchange(tb testing.TB, base string, request *wireRequest) string {
	tb.Helper()

	target, err := url.Parse(base)
	require.NoError(tb, err)

	conn, err := (&net.Dialer{}).DialContext(tb.Context(), "tcp", target.Host)
	require.NoError(tb, err)

	defer func() { assert.NoError(tb, conn.Close()) }()

	contentType := request.contentType
	if contentType == "" {
		contentType = applicationJSON
	}

	var head strings.Builder

	_, _ = head.WriteString("POST " + request.path + " HTTP/1.1\r\nHost: " + target.Host + "\r\n")
	_, _ = head.WriteString("Content-Type: " + contentType + "\r\nConnection: close\r\n")

	if request.key != "" {
		_, _ = head.WriteString(xAPIKey + ": " + request.key + "\r\n")
	}

	switch request.length {
	case "":
	case lengthChunked:
		_, _ = head.WriteString("Transfer-Encoding: chunked\r\n")
	default:
		_, _ = head.WriteString("Content-Length: " + request.length + "\r\n")
	}

	_, err = io.WriteString(conn, head.String()+"\r\n"+request.sent)
	require.NoError(tb, err)

	tcp, ok := conn.(*net.TCPConn)
	require.True(tb, ok)
	require.NoError(tb, tcp.CloseWrite())

	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return "no response\n"
	}

	defer func() { assert.NoError(tb, resp.Body.Close()) }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(tb, err)

	var out strings.Builder

	fmt.Fprintf(&out, "status: %s\n", resp.Status)

	names := make([]string, 0, len(resp.Header))

	for name := range resp.Header {
		if !slices.Contains(wireVolatile, name) {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	for _, name := range names {
		fmt.Fprintf(&out, "header %s: %s\n", name, strings.Join(resp.Header[name], ","))
	}

	fmt.Fprintf(&out, "content length: %d\n", resp.ContentLength)
	fmt.Fprintf(&out, "body: %q\n", body)

	return out.String()
}

// The answers of the OFREP evaluation endpoints are pinned as a client reads them from a real round trip through the
// whole handler chain: status, the stable response headers (Content-Type, Content-Length and what the chain adds),
// the body bytes, for each kind of value, each refusal, a body over the limit with and without a declared length,
// a declared length that is wrong in both directions, and the bulk endpoint that shares the reading of the body. The
// fixture was recorded on the main branch before the single answer was built from preset values.
func TestServer_OFREPWireGolden(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: wireFlags})
	requests := wireRequests()
	got := make([]string, len(requests))

	t.Run("exchanges", func(t *testing.T) {
		for i := range requests {
			t.Run(requests[i].name, func(t *testing.T) {
				t.Parallel()

				got[i] = wireExchange(t, rig.url, &requests[i])
			})
		}
	})

	var out strings.Builder

	for i := range requests {
		fmt.Fprintf(&out, "## %s\n%s\n", requests[i].name, got[i])
	}

	fixture.Assert(t, fixturesFS, "wire_ofrep.txt", out.String())
}
