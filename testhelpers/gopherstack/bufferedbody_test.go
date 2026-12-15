package gopherstack_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// eofAfterClose is the request body of the SDK: its WriteTo returns [io.EOF] once it is closed (aws/smithy-go#719).
type eofAfterClose struct {
	*strings.Reader

	closeErr error
	closed   bool
}

func (b *eofAfterClose) Close() error {
	b.closed = true

	return b.closeErr
}

func (b *eofAfterClose) WriteTo(w io.Writer) (int64, error) {
	if b.closed {
		return 0, io.EOF
	}

	n, err := b.Reader.WriteTo(w)
	if err != nil {
		return n, fmt.Errorf("write the body: %w", err)
	}

	return n, nil
}

// recorder answers at once and keeps what the transport got.
type recorder struct {
	got *http.Request
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.got = req

	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

func TestHTTPClient_SendsTheBodyAsOneBuffer(t *testing.T) {
	t.Parallel()

	rec := &recorder{}
	body := &eofAfterClose{Reader: strings.NewReader("payload")}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://emulator.invalid/", body)
	require.NoError(t, err)

	resp, err := gopherstack.HTTPClient(rec).Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	require.NotNil(t, rec.got)
	assert.True(t, body.closed, "the original body is closed")
	assert.EqualValues(t, len("payload"), rec.got.ContentLength)
	require.NotNil(t, rec.got.GetBody)

	sent, err := io.ReadAll(rec.got.Body)
	require.NoError(t, err)
	assert.Equal(t, "payload", string(sent))

	again, err := rec.got.GetBody()
	require.NoError(t, err)

	sent, err = io.ReadAll(again)
	require.NoError(t, err)
	assert.Equal(t, "payload", string(sent), "a retry gets the same bytes")

	// a closed buffer does not write an error: what net/http drains after the request (the failure of the SDK body)
	_, copyErr := io.Copy(io.Discard, rec.got.Body)
	require.NoError(t, copyErr)
}

func TestHTTPClient_AnswersBeforeTheBodyIsRead(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "answer") // answers without reading the request
	}))
	t.Cleanup(srv.Close)

	transport := &http.Transport{}
	client := gopherstack.HTTPClient(transport)
	t.Cleanup(client.CloseIdleConnections)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL,
		&eofAfterClose{Reader: strings.NewReader(strings.Repeat("x", 1<<16))})
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)

	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, "answer", string(answer))
}
