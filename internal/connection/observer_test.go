package connection_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/pkgs/awsnotmodified"
)

func TestObserver_GetObject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		steps           []step
		ifNoneMatch     string
		wantObs         []observation
		wantRequests    int
		wantErr         bool
		wantNotModified bool
	}{
		{
			name:         "200 is ok",
			steps:        []step{{status: 200, body: valueHello}},
			wantObs:      []observation{{connC, opGet, resOK}},
			wantRequests: 1,
		},
		{
			name:            "304 on a conditional get is not_modified and distinguishable",
			steps:           []step{{status: 304}},
			ifNoneMatch:     `"etag-1"`,
			wantObs:         []observation{{connC, opGet, resNotModified}},
			wantRequests:    1,
			wantErr:         true,
			wantNotModified: true,
		},
		{
			name:         "404 is not_found and not retried",
			steps:        []step{{status: 404, body: noSuchKeyXML}},
			wantObs:      []observation{{connC, opGet, resNotFound}},
			wantRequests: 1,
			wantErr:      true,
		},
		{
			name:         "403 is client_error and not retried",
			steps:        []step{{status: 403, body: accessDeniedXML}},
			wantObs:      []observation{{connC, opGet, resClientError}},
			wantRequests: 1,
			wantErr:      true,
		},
		{
			name:         "503 SlowDown then 200 is two observations",
			steps:        []step{{status: 503, body: slowDownXML}, {status: 200, body: valueHello}},
			wantObs:      []observation{{connC, opGet, resThrottled}, {connC, opGet, resOK}},
			wantRequests: 2,
		},
		{
			name:         "500 then 200 is server_error then ok",
			steps:        []step{{status: 500, body: internalErrorXML}, {status: 200, body: valueHello}},
			wantObs:      []observation{{connC, opGet, resServerError}, {connC, opGet, resOK}},
			wantRequests: 2,
		},
		{
			name:         "429 Throttling then 200",
			steps:        []step{{status: 429, body: tooManyXML}, {status: 200, body: valueHello}},
			wantObs:      []observation{{connC, opGet, resThrottled}, {connC, opGet, resOK}},
			wantRequests: 2,
		},
		{
			name: "three attempts all throttled give three observations and an error",
			steps: []step{
				{status: 503, body: slowDownXML}, {status: 503, body: slowDownXML}, {status: 503, body: slowDownXML},
			},
			wantObs: []observation{
				{connC, opGet, resThrottled},
				{connC, opGet, resThrottled},
				{connC, opGet, resThrottled},
			},
			wantRequests: 3,
			wantErr:      true,
		},
		{
			name:         "transport error then 200",
			steps:        []step{{err: io.ErrUnexpectedEOF}, {status: 200, body: valueHello}},
			wantObs:      []observation{{connC, opGet, resError}, {connC, opGet, resOK}},
			wantRequests: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := newScripted(tt.steps...)
			rec := &recorder{}
			fac := connection.New(connection.WithRoundTripper(transport), connection.WithObserver(rec))
			require.NoError(t, fac.Set(connC, testS3()))

			client, err := fac.S3(t.Context(), connC)
			require.NoError(t, err)

			in := &s3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("k")}
			if tt.ifNoneMatch != "" {
				in.IfNoneMatch = aws.String(tt.ifNoneMatch)
			}

			out, err := client.GetObject(t.Context(), in)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)

				body, readErr := io.ReadAll(out.Body)
				require.NoError(t, readErr)
				assert.Equal(t, valueHello, string(body))
			}

			assert.Equal(t, tt.wantNotModified, awsnotmodified.Is(err))
			assert.Equal(t, tt.wantObs, rec.all())
			assert.Equal(t, tt.wantRequests, transport.count())
		})
	}
}

func TestObserver_OperationLabels(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		call func(context.Context, *s3.Client) error
		want string
	}{
		{opGet, func(ctx context.Context, c *s3.Client) error {
			_, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
			if err != nil {
				return fmt.Errorf("get object: %w", err)
			}

			return nil
		}, opGet},
		{opHead, func(ctx context.Context, c *s3.Client) error {
			_, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
			if err != nil {
				return fmt.Errorf("head object: %w", err)
			}

			return nil
		}, opHead},
		{opList, func(ctx context.Context, c *s3.Client) error {
			_, err := c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String("b")})
			if err != nil {
				return fmt.Errorf("list objects v2: %w", err)
			}

			return nil
		}, opList},
		{opDelete, func(ctx context.Context, c *s3.Client) error {
			_, err := c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
			if err != nil {
				return fmt.Errorf("delete object: %w", err)
			}

			return nil
		}, opDelete},
		{"create bucket is other", func(ctx context.Context, c *s3.Client) error {
			_, err := c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("b")})
			if err != nil {
				return fmt.Errorf("create bucket: %w", err)
			}

			return nil
		}, opOther},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transport := newScripted(step{status: 200, body: "<Result/>"})
			rec := &recorder{}
			fac := connection.New(connection.WithRoundTripper(transport), connection.WithObserver(rec))
			require.NoError(t, fac.Set(connC, testS3()))

			client, err := fac.S3(t.Context(), connC)
			require.NoError(t, err)

			//nolint:errcheck // error is intentionally ignored; test asserts resulting state or logs
			_ = tt.call(t.Context(), client)

			assert.Equal(t, 1, transport.count())
			require.NotEmpty(t, rec.all())
			assert.Equal(t, observation{connC, tt.want, resOK}, rec.all()[0])
		})
	}
}

func TestObserver_PutObjectIsPut(t *testing.T) {
	t.Parallel()

	transport := newScripted(step{status: 200, header: http.Header{"Etag": {`"x"`}}})
	rec := &recorder{}
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithObserver(rec))
	require.NoError(t, fac.Set(connC, testS3()))

	client, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)

	_, err = client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
	require.NoError(t, err)
	assert.Equal(t, 1, transport.count())
	assert.Equal(t, []observation{{connC, opPut, resOK}}, rec.all())
}

func TestObserver_AppliesToOtherAWSClients(t *testing.T) {
	t.Parallel()

	transport := newScripted(
		step{
			status: 200,
			body:   `{"QueueUrls":[]}`,
			header: http.Header{headerType: {"application/x-amz-json-1.0"}},
		},
	)
	rec := &recorder{}
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithObserver(rec))
	require.NoError(t, fac.Set("queue", &connection.AWSSpec{Type: connection.KindSQS, Common: testS3().Common}))

	cfg, err := fac.AWSConfig(t.Context(), "queue")
	require.NoError(t, err)

	_, err = sqs.NewFromConfig(cfg).ListQueues(t.Context(), &sqs.ListQueuesInput{})
	require.NoError(t, err)
	assert.Equal(t, 1, transport.count())
	assert.Equal(t, []observation{{"queue", opList, resOK}}, rec.all())
}

func TestObserver_ConnectionNameIsPerConnection(t *testing.T) {
	t.Parallel()

	transport := newScripted(step{status: 200, body: "a"}, step{status: 200, body: "b"})
	rec := &recorder{}
	fac := connection.New(connection.WithRoundTripper(transport), connection.WithObserver(rec))
	require.NoError(t, fac.Replace(map[string]connection.Spec{connOne: testS3(), connTwo: testS3()}))

	for _, name := range []string{connOne, connTwo} {
		client, err := fac.S3(t.Context(), name)
		require.NoError(t, err)

		_, err = client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
		require.NoError(t, err)
	}

	assert.Equal(t, 2, transport.count())
	assert.Equal(t, []observation{{connOne, opHead, resOK}, {connTwo, opHead, resOK}}, rec.all())
}

func TestObserver_RetryMaxAttemptsIsHonoured(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		maxAttempts int
		wantObs     int
	}{
		{"one attempt", 1, 1},
		{"two attempts", 2, 2},
		{"five attempts", 5, 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			steps := make([]step, 5)
			for i := range steps {
				steps[i] = step{status: 503, body: slowDownXML}
			}

			transport := newScripted(steps...)
			rec := &recorder{}
			fac := connection.New(connection.WithRoundTripper(transport), connection.WithObserver(rec))
			require.NoError(
				t,
				fac.Set(connC, other(func(spec *connection.S3Spec) { spec.Retry.MaxAttempts = tt.maxAttempts })),
			)

			client, err := fac.S3(t.Context(), connC)
			require.NoError(t, err)

			_, err = client.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})
			require.Error(t, err)
			assert.Len(t, rec.all(), tt.wantObs)
			assert.Equal(t, tt.wantObs, transport.count())
		})
	}
}

// dieOnSecondRequest answers every request of the connection with an empty 200, except the second one that the server
// receives (hits counts them all): it dies without a response byte.
func dieOnSecondRequest(conn net.Conn, hits *atomic.Int32) {
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)

	for {
		req, readErr := http.ReadRequest(reader)
		if readErr != nil {
			return
		}

		if hits.Add(1) == 2 {
			return // the second request dies without a response byte
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"))

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = req.Body.Close()
	}
}

// TestObserver_TransportReplayIsNotObserved measures what the observer counts. The server answers the first
// request, then reads the second request on the kept-alive connection and closes it without a single response
// byte. The Go transport replays an idempotent request in that case, on a new connection, and the SDK sees
// one attempt. So an observation is one SDK attempt, not one write on the wire: the wire can carry one more
// request, which the service never answered.
func TestObserver_TransportReplayIsNotObserved(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var (
		hits  atomic.Int32
		conns sync.WaitGroup
		mu    sync.Mutex
		open  []net.Conn
	)

	conns.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			open = append(open, conn)
			mu.Unlock()

			conns.Go(func() { dieOnSecondRequest(conn, &hits) })
		}
	})

	t.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		mu.Lock()
		for _, conn := range open {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
		mu.Unlock()

		conns.Wait()
	})

	rec := &recorder{}
	fac := connection.New(connection.WithObserver(rec))
	require.NoError(t, fac.Set(connC, other(func(spec *connection.S3Spec) {
		spec.Endpoint = "http://" + listener.Addr().String()
	})))

	client, err := fac.S3(t.Context(), connC)
	require.NoError(t, err)

	require.NoError(t, headObject(t, client))
	require.NoError(t, headObject(t, client))

	assert.Equal(t, []observation{{connC, opHead, resOK}, {connC, opHead, resOK}}, rec.all())
	assert.Equal(t, int32(3), hits.Load(), "2 SDK attempts, 3 requests received: the transport replayed one")
}
