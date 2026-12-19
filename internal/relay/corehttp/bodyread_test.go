package corehttp_test

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lengthChunked stands for a request without Content-Length that is sent in chunks.
const lengthChunked = "chunked"

// bodyReadStatus sends a request with its own framing to the server and returns the status of the answer. head is
// the value of the Content-Length header (empty for none, with chunked set the body is sent in chunks), sent is what
// goes on the wire after the headers, and the write side closes after it.
func bodyReadStatus(tb testing.TB, base, path, length, sent string) (int, string) {
	tb.Helper()

	target, err := url.Parse(base)
	require.NoError(tb, err)

	conn, err := (&net.Dialer{}).DialContext(tb.Context(), "tcp", target.Host)
	require.NoError(tb, err)

	defer func() { assert.NoError(tb, conn.Close()) }()

	var head strings.Builder

	_, _ = head.WriteString(
		"POST " + path + " HTTP/1.1\r\nHost: " + target.Host + "\r\nX-API-Key: " + tenantKey + "\r\n",
	)
	_, _ = head.WriteString("Content-Type: application/json\r\nConnection: close\r\n")

	if length == lengthChunked {
		_, _ = head.WriteString("Transfer-Encoding: chunked\r\n")
	} else if length != "" {
		_, _ = head.WriteString("Content-Length: " + length + "\r\n")
	}

	_, _ = head.WriteString("\r\n")

	_, err = io.WriteString(conn, head.String()+sent)
	require.NoError(tb, err)

	tcp, ok := conn.(*net.TCPConn)
	require.True(tb, ok)
	require.NoError(tb, tcp.CloseWrite())

	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(tb, err)

	defer func() { assert.NoError(tb, resp.Body.Close()) }()

	out, err := io.ReadAll(resp.Body)
	require.NoError(tb, err)

	return resp.StatusCode, string(out)
}

// The body of an evaluation is read into a buffer of its declared size. A body as long as it says, shorter, longer,
// without a length (chunked), and over the bound each answer as they did before.
func TestServer_BodyRead(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	const body = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

	size := strconv.Itoa(len(body))
	chunked := strconv.FormatInt(int64(len(body)), 16) + "\r\n" + body + "\r\n0\r\n\r\n"
	over := strconv.Itoa(64<<10 + 1)

	tests := []struct {
		name       string
		length     string
		sent       string
		wantStatus int
	}{
		{name: "as long as declared", length: size, sent: body, wantStatus: http.StatusOK},
		{name: "chunked, no length", length: lengthChunked, sent: chunked, wantStatus: http.StatusOK},
		{name: "no length, no body", length: "", sent: "", wantStatus: http.StatusBadRequest},
		{name: "shorter than declared", length: size, sent: body[:len(body)-10], wantStatus: http.StatusBadRequest},
		{
			name: "longer than declared", length: strconv.Itoa(len(body) - 10), sent: body,
			wantStatus: http.StatusBadRequest,
		},
		{name: "declared over the bound", length: over, sent: body, wantStatus: http.StatusRequestEntityTooLarge},
		{
			name: "chunked over the bound", length: lengthChunked, wantStatus: http.StatusRequestEntityTooLarge,
			sent: strconv.FormatInt(64<<10+1, 16) + "\r\n" + strings.Repeat(" ", 64<<10+1) + "\r\n0\r\n\r\n",
		},
		{
			name: "declared at the bound", length: strconv.Itoa(64 << 10), wantStatus: http.StatusOK,
			sent: body + strings.Repeat(" ", 64<<10-len(body)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, _ := bodyReadStatus(t, rig.url, pathOFREPOne+"bool-flag", tt.length, tt.sent)

			assert.Equal(t, tt.wantStatus, status)
		})
	}
}
