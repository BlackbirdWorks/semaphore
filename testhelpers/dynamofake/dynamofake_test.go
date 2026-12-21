package dynamofake_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	tableBody  = `{"TableName":"t"}`
	validation = "ValidationException"
	scanTarget = "DynamoDB_20120810.Scan"
)

type failingReader struct{ err error }

// call posts a body to the fake and returns the status and the answer.
func call(t *testing.T, srv *dynamofake.Server, target, auth, body string) (int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL(), strings.NewReader(body))
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", target)
	req.Header.Set("Authorization", auth)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(out)
}

func TestServer_Scan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup      func(srv *dynamofake.Server)
		name       string
		target     string
		body       string
		wantBody   string
		wantStatus int
	}{
		{
			name: "the items of a table", body: tableBody,
			setup:      func(srv *dynamofake.Server) { srv.SetTable("t", `{"a":{"S":"1"}}`) },
			wantStatus: http.StatusOK, wantBody: `{"Items":[{"a":{"S":"1"}}],"Count":1}`,
		},
		{
			name: "an empty table has an empty list", body: tableBody,
			setup:      func(srv *dynamofake.Server) { srv.SetTable("t") },
			wantStatus: http.StatusOK, wantBody: `{"Items":[],"Count":0}`,
		},
		{
			name: "the first page names the cursor of the next", body: tableBody,
			setup: func(srv *dynamofake.Server) {
				srv.SetPageSize(1)
				srv.SetTable("t", `{"a":{"S":"1"}}`, `{"a":{"S":"2"}}`)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"LastEvaluatedKey":{"fakeCursor":{"N":"1"}},"Items":[{"a":{"S":"1"}}],"Count":1}`,
		},
		{
			name: "the next page from the cursor",
			body: `{"TableName":"t","ExclusiveStartKey":{"fakeCursor":{"N":"1"}}}`,
			setup: func(srv *dynamofake.Server) {
				srv.SetPageSize(1)
				srv.SetTable("t", `{"a":{"S":"1"}}`, `{"a":{"S":"2"}}`)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"Items":[{"a":{"S":"2"}}],"Count":1}`,
		},
		{
			name: "a cursor that is no number", body: `{"TableName":"t","ExclusiveStartKey":{"fakeCursor":"x"}}`,
			setup:      func(srv *dynamofake.Server) { srv.SetTable("t", `{"a":{"S":"1"}}`) },
			wantStatus: http.StatusBadRequest, wantBody: validation,
		},
		{
			name: "a missing table", body: `{"TableName":"gone"}`, setup: func(*dynamofake.Server) {},
			wantStatus: http.StatusBadRequest, wantBody: "ResourceNotFoundException",
		},
		{
			name: "a deleted table", body: tableBody,
			setup: func(srv *dynamofake.Server) {
				srv.SetTable("t", `{"a":{"S":"1"}}`)
				srv.DeleteTable("t")
			},
			wantStatus: http.StatusBadRequest, wantBody: "ResourceNotFoundException",
		},
		{
			name: "another operation", target: "DynamoDB_20120810.GetItem", body: tableBody,
			setup:      func(*dynamofake.Server) {},
			wantStatus: http.StatusBadRequest, wantBody: validation,
		},
		{
			name: "a body that is no JSON", body: `{`, setup: func(*dynamofake.Server) {},
			wantStatus: http.StatusBadRequest, wantBody: validation,
		},
		{
			name: "a scripted failure comes first", body: tableBody,
			setup: func(srv *dynamofake.Server) {
				srv.SetTable("t", `{"a":{"S":"1"}}`)
				srv.Fail(dynamofake.Failure{Status: 503, Code: "ServiceUnavailable", Message: "later"})
			},
			wantStatus: http.StatusServiceUnavailable, wantBody: "com.amazonaws.dynamodb.v20120810#ServiceUnavailable",
		},
		{
			name: "a signature of another key", body: tableBody,
			setup: func(srv *dynamofake.Server) {
				srv.SetTable("t", `{"a":{"S":"1"}}`)
				srv.RequireAccessKey(testsecret.Decode("QUtJQU9USEVS"))
			},
			wantStatus: http.StatusBadRequest, wantBody: "UnrecognizedClientException",
		},
		{
			name: "the signature of the key", body: tableBody,
			setup: func(srv *dynamofake.Server) {
				srv.SetTable("t", `{"a":{"S":"1"}}`)
				srv.RequireAccessKey(testsecret.Decode("QUtJQVRFU1Q="))
			},
			wantStatus: http.StatusOK, wantBody: `{"Items":[{"a":{"S":"1"}}],"Count":1}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := dynamofake.New(t)
			tt.setup(srv)

			target := tt.target
			if target == "" {
				target = scanTarget
			}

			status, body := call(t, srv, target, signed(), tt.body)
			assert.Equal(t, tt.wantStatus, status)

			if strings.HasPrefix(tt.wantBody, "{") {
				assert.JSONEq(t, tt.wantBody, body)

				return
			}

			assert.Contains(t, body, tt.wantBody)
		})
	}
}

func TestServer_Requests(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.SetTable("t", `{"a":{"S":"1"}}`)

	call(t, srv, scanTarget, signed(), `{"TableName":"t","ConsistentRead":true}`)
	call(t, srv, scanTarget, "", `{"TableName":"t","ExclusiveStartKey":{"fakeCursor":{"N":"0"}}}`)

	assert.Equal(t, []dynamofake.Request{
		{Target: scanTarget, Table: "t", AccessKey: testsecret.Decode("QUtJQVRFU1Q="), ConsistentRead: true},
		{Target: scanTarget, Table: "t", Continued: true},
	}, srv.Requests())
}

func TestServer_Reached(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.SetTable("t", `{"a":{"S":"1"}}`)

	second := srv.Reached(2)
	alreadyMet := srv.Reached(0)

	assert.True(t, closed(alreadyMet), "no request is needed for zero")
	assert.False(t, closed(second), "no request was seen")

	call(t, srv, scanTarget, signed(), `{"TableName":"t"}`)
	assert.False(t, closed(second), "one request was seen")

	call(t, srv, scanTarget, signed(), `{"TableName":"t"}`)
	assert.True(t, closed(second), "two requests were seen")
	assert.True(t, closed(srv.Reached(2)), "a request count that is met is closed at once")
	assert.False(t, closed(srv.Reached(3)), "a third request was not seen")
}

// closed tells whether ch is closed, without waiting.
func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestServer_EndlessAndStall(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	srv.SetTable("t")
	srv.SetEndless("t")

	status, body := call(t, srv, scanTarget, signed(), tableBody)
	assert.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"Items":[],"Count":0,"LastEvaluatedKey":{"fakeCursor":{"N":"1"}}}`, body)

	srv.StallFrom(2)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL(), strings.NewReader(tableBody))
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", scanTarget)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err, "the headers come")

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	// the stall window starts when the headers are here, so a slow start of the request cannot end it
	giveUp := time.AfterFunc(100*time.Millisecond, cancel)
	defer giveUp.Stop()

	_, err = io.ReadAll(resp.Body)
	require.ErrorIs(t, err, context.Canceled, "the body is held until the client gives up")
}

// A request that the transport sends has its body, also when the caller closes the body at once; a request with no
// body is sent as it is.
func TestTransport_SendsTheBody(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	client := &http.Client{Transport: dynamofake.Transport(t)}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL(), strings.NewReader(tableBody))
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", scanTarget)
	req.Header.Set("Authorization", signed())

	resp, err := client.Do(req)
	require.NoError(t, err)

	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "no such table: the body arrived and was read")
	assert.Contains(t, string(out), "ResourceNotFoundException")

	bare, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL(), http.NoBody)
	require.NoError(t, err)

	resp, err = client.Do(bare)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	client.CloseIdleConnections()
}

// A body that cannot be read fails the request before anything is sent.
func TestTransport_BodyReadError(t *testing.T) {
	t.Parallel()

	srv := dynamofake.New(t)
	client := &http.Client{Transport: dynamofake.Transport(t)}

	req, err := http.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		srv.URL(),
		io.NopCloser(failingReader{err: io.ErrClosedPipe}),
	)
	require.NoError(t, err)

	resp, err := client.Do(req)
	if resp != nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()
	}

	require.ErrorIs(t, err, io.ErrClosedPipe)
	assert.Empty(t, srv.Requests())
}

func (f failingReader) Read([]byte) (int, error) { return 0, f.err }

func signed() string {
	return "AWS4-HMAC-SHA256 Credential=" + testsecret.Decode(
		"QUtJQVRFU1Q=",
	) + "/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host"
}

// NewHandler serves DynamoDB requests through an in-memory transport with no listener.
func TestNewHandler(t *testing.T) {
	t.Parallel()

	srv := dynamofake.NewHandler()
	srv.SetTable("t", `{"a":{"S":"1"}}`)

	network := memhttp.New()
	network.Handle("ddb.test", srv)

	client := &http.Client{Transport: network}

	req, err := http.NewRequestWithContext(
		t.Context(), http.MethodPost, "https://ddb.test/", strings.NewReader(tableBody),
	)
	require.NoError(t, err)

	req.Header.Set("X-Amz-Target", scanTarget)

	resp, err := client.Do(req)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.JSONEq(t, `{"Count":1,"Items":[{"a":{"S":"1"}}]}`, string(out))
}
