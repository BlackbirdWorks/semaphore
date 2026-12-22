//go:build docker

package relaycore_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	acceleratorInterval = time.Second
	acceleratorOn       = "  eventAccelerator: {connection: events, minInterval: 1s}\n"
)

const s3RequestsSeries = "semaphore_s3_requests_total"

var errStoreDown = errors.New("the store is down")

// requestCounter counts the requests of the relay to the store, by kind.
type requestCounter struct {
	next                            http.RoundTripper
	lists, heads, gets, conditional atomic.Int64
}

// outage is a round tripper that can make the emulator unreachable.
type outage struct {
	next http.RoundTripper
	down atomic.Bool
}

// windows is the timer of the accelerator that the test drives: a window of a burst ends when the test says so, and
// the wait after a failed receive is recorded and never ends (the test needs no second try).
type windows struct {
	end      chan struct{}
	backoffs chan time.Duration
	interval time.Duration
}

// acceleratorRig is a core on an S3 bucket that notifies an SQS queue of every object written to it.
type acceleratorRig struct {
	*rig

	srv  *gopherstack.Server
	sqs  *sqs.Client
	win  *windows
	wire *requestCounter
	// docFor is the bootstrap file of the rig with the given eventAccelerator setting.
	docFor func(setting string) string
	queue  string
	bucket string
	opts   bootstrap.LoadOptions
}

func (c *requestCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	switch {
	case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
		c.lists.Add(1)
	case req.Method == http.MethodHead:
		c.heads.Add(1)
	case req.Method == http.MethodGet:
		c.gets.Add(1)

		if req.Header.Get("If-None-Match") != "" {
			c.conditional.Add(1)
		}
	}

	got, err := c.next.RoundTrip(req)
	if err != nil {
		return got, fmt.Errorf("round trip: %w", err)
	}

	return got, nil
}

// The relay on a gopherstack bucket: it finds the flag set files with one list a round, asks the one flag file they
// name with a HEAD, and reads only the objects that changed.
func TestE2E_FlagSourcesS3(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "direct")
	wire := &requestCounter{next: testclient.New(t).Transport}

	doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n" + quietTail("    - {connection: src, prefix: flagsets/}\n", "")

	store := &flagStore{
		env: map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey},
		put: func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
		remove: func(key string) {
			_, err := srv.S3Client(t).DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(key),
			})
			require.NoError(t, err)
		},
		doc: doc,
		tune: func(d *relaycore.Deps) {
			d.Connection = append(d.Connection, connection.WithRoundTripper(wire))
		},
		after: func(t *testing.T, poll func()) {
			t.Helper()

			// an unchanged round: one list of the source and one HEAD of the single flag file the flag set names, and no read
			lists, heads, gets, cond := wire.lists.Load(), wire.heads.Load(), wire.gets.Load(), wire.conditional.Load()

			poll()

			assert.EqualValues(t, 1, wire.lists.Load()-lists, "a list of the source a round")
			assert.EqualValues(t, 1, wire.heads.Load()-heads, "a HEAD of the flag file a round, not a list")
			assert.Zero(t, wire.gets.Load()-gets, "no read: the markers of the listings did not move")
			assert.Zero(t, wire.conditional.Load()-cond, "no conditional read either")
		},
	}

	runFlags(t, store)
}

func (o *outage) RoundTrip(req *http.Request) (*http.Response, error) {
	if o.down.Load() {
		return nil, errStoreDown
	}

	got, err := o.next.RoundTrip(req)
	if err != nil {
		return got, fmt.Errorf("round trip: %w", err)
	}

	return got, nil
}

// A restart with the bucket unreachable serves the state of the last run, and the generation goes on from it.
func TestE2E_FlagSourcesS3Restart(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "restart")
	wire := &outage{next: testclient.New(t).Transport}

	doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n    retry: {maxAttempts: 1}\n" +
		quietTail("    - {connection: src, prefix: flagsets/}\n", t.TempDir())

	runFlagsRestart(t, &flagsRestart{
		store: &flagStore{
			env: map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey},
			put: func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
			doc: doc,
			tune: func(d *relaycore.Deps) {
				d.Connection = append(d.Connection, connection.WithRoundTripper(wire))
			},
		},
		down: func() { wire.down.Store(true) },
		up:   func() { wire.down.Store(false) },
	})
}

// s3Doc is a bootstrap file with one S3 connection to the emulator, named src, and the rest of the file.
func s3Doc(srv *gopherstack.Server, bucket, extra, rest string) string {
	return "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n" + extra + rest
}

// The request limit of a connection on an S3 bucket: a flag set whose request is refused keeps what it served, is
// listed with the reason, and recovers on a later poll; the refusals are counted for the connection. Without a limit
// there is no limiter and nothing is refused.
func TestE2E_FlagSourcesS3RequestLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit string
		// wantRefused tells that polls over the limit refuse requests
		wantRefused bool
	}{
		{name: "a low limit refuses and recovers", limit: "    maxRequestsPerSecond: 5\n", wantRefused: true},
		{name: "no limit is no limiter"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "limit")
			clk := &steppedClock{}
			clk.at.Store(clock.Now().UnixNano())

			env := map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey}

			srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
			srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

			doc := s3Doc(srv, bucket, tt.limit, quietTail("    - {connection: src, prefix: flagsets/}\n", ""))

			opts := secretOptions(env)
			deps, harness := newDeps(t, opts)
			deps.Now = clk.Now
			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)

			got, _ := harness.value("key-one")
			assert.EqualValues(t, 1, got)

			// a flag file that changes: the pass lists, and the reads that follow are over the limit
			srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(7))

			for range 3 {
				harness.poll(t)
			}

			status := harness.core.Status()

			if !tt.wantRefused {
				assert.Empty(t, status.RequestLimits, "no limit, no limiter")
				assert.Empty(t, status.FlagSources.Data.Invalid)
				harness.awaitGeneration(t, 2)

				got, _ = harness.value("key-one")
				assert.EqualValues(t, 7, got)

				return
			}

			require.Len(t, status.RequestLimits, 1)
			assert.Equal(t, relaycore.RequestLimitStatus{
				Connection: "src", MaxPerSecond: 5, Refused: status.RequestLimits[0].Refused,
			}, status.RequestLimits[0])
			assert.Positive(t, status.RequestLimits[0].Refused)
			require.NotEmpty(t, status.FlagSources.Data.Invalid)
			assert.Contains(t, status.FlagSources.Data.Invalid[0].File, "one.yaml")
			assert.Contains(t, status.FlagSources.Data.Invalid[0].Reason, "request rate limit reached")
			assert.True(t, status.FlagSources.Data.Invalid[0].KeptPrevious)

			got, _ = harness.value("key-one")
			assert.EqualValues(t, 1, got, "what was served stays while the requests are refused")

			// a second later the bucket is full again
			clk.Advance(2 * time.Second)
			harness.poll(t)
			harness.awaitGeneration(t, 2)

			got, _ = harness.value("key-one")
			assert.EqualValues(t, 7, got)
			assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid)
		})
	}
}

// A reload that leaves the flag set files unchanged reads no object, whatever starts it: the reload of the bootstrap
// file makes no request at all; the refresh (POST /admin/v1/retriever/refresh) and the scheduled pass make one list
// of the source and one HEAD of the flag file (its marker, size and time), and read no object again.
func TestE2E_FlagSourcesUnchangedPassReadsNothing(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "relaycore-reqs")
	wire := &requestCounter{next: testclient.New(t).Transport}

	doc := s3Doc(srv, bucket, "", quietTail("    - {connection: src, prefix: flagsets/}\n", ""))

	env := map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey}
	opts := secretOptions(env)

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
	srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

	deps, harness := newDeps(t, opts)
	deps.Connection = append(deps.Connection, connection.WithRoundTripper(wire))
	// the wire is counted request by request: the HeadBucket of the startup connection check would add a HEAD at a
	// moment of its own (the check has its own tests)
	deps.NoConnectionChecks = true

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	assert.EqualValues(t, 1, wire.lists.Load(), "the cold start lists the source")
	assert.EqualValues(t, 1, wire.heads.Load(), "and asks the one flag file alone with a HEAD")
	assert.EqualValues(t, 2, wire.gets.Load(), "and reads the flag set file and the flag file once")

	// each trigger leaves the files as they were: the runtime is not replaced and the cost is the want
	trigger := func(run func(), wantLists, wantHeads, wantGets int64) {
		t.Helper()

		before := harness.core.Holder().Load()
		lists, heads, gets := wire.lists.Load(), wire.heads.Load(), wire.gets.Load()

		run()

		assert.Equal(t, wantLists, wire.lists.Load()-lists, "lists")
		assert.Equal(t, wantHeads, wire.heads.Load()-heads, "HEADs")
		assert.Equal(t, wantGets, wire.gets.Load()-gets, "reads")
		assert.Same(t, before, harness.core.Holder().Load(), "no new runtime")
	}

	trigger(func() {
		require.NoError(t, harness.core.Reload(parse(t, doc, opts)))

		select {
		case res := <-harness.rounds:
			assert.Equal(t, flagruntime.OutcomeIgnored, res.Outcome)
		case <-time.After(waitBound):
			require.FailNow(t, "the engine did not decide the reload")
		}
	}, 0, 0, 0)

	trigger(func() {
		res, err := harness.core.Refresh(t.Context())
		require.NoError(t, err)
		assert.Equal(t, uint64(1), res.Running)

		harness.settle(t)
	}, 1, 1, 0)

	trigger(func() { harness.poll(t) }, 1, 1, 0)
}

func newWindows(interval time.Duration) *windows {
	return &windows{end: make(chan struct{}), backoffs: make(chan time.Duration, 64), interval: interval}
}

func (w *windows) wait(ctx context.Context, d time.Duration) error {
	if d != w.interval {
		w.backoffs <- d
	}

	select {
	case <-w.end:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("windows: %w", ctx.Err())
	}
}

// startAccelerated starts a core whose flag set files are a gopherstack bucket and whose event accelerator reads a
// queue that the bucket notifies.
func startAccelerated(t *testing.T, accelerator string) *acceleratorRig {
	t.Helper()

	srv := gopherstack.Connect(t)
	cfg := srv.MustAwsConfig(t)
	queues := sqs.NewFromConfig(cfg)

	created, err := queues.CreateQueue(
		t.Context(),
		&sqs.CreateQueueInput{QueueName: aws.String(gopherstack.UniqueName(t, "events"))},
	)
	require.NoError(t, err)

	attrs, err := queues.GetQueueAttributes(t.Context(), &sqs.GetQueueAttributesInput{
		QueueUrl: created.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	require.NoError(t, err)

	bucket := srv.CreateBucket(t, "accel")

	_, err = s3.NewFromConfig(cfg).
		PutBucketNotificationConfiguration(t.Context(), &s3.PutBucketNotificationConfigurationInput{
			Bucket: aws.String(bucket),
			NotificationConfiguration: &s3types.NotificationConfiguration{
				QueueConfigurations: []s3types.QueueConfiguration{{
					QueueArn: aws.String(attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)]),
					Events:   []s3types.Event{"s3:ObjectCreated:*"},
				}},
			},
		})
	require.NoError(t, err)

	awsDoc := "\n    endpoint: " + srv.Endpoint + "\n    region: " + gopherstack.Region +
		"\n    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n      secretAccessKey: {fromEnv: SK}\n"
	docFor := func(setting string) string {
		return "version: 2\nconnections:\n  src:\n    type: s3" + awsDoc + "    bucket: " + bucket +
			"\n    pathStyle: true\n  events:\n    type: sqs" + awsDoc + "    queueUrl: " + *created.QueueUrl + "\n" +
			"flagSets:\n  jitter: 0\n  sources:\n    - {connection: src, prefix: flagsets/}\n" + setting +
			"exporters:\n  tracked: {kind: log}\n"
	}

	opts := secretOptions(map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey})

	deps, harness := newDeps(t, opts)
	wire := &requestCounter{next: testclient.New(t).Transport}
	win := newWindows(acceleratorInterval)

	deps.Connection = append(deps.Connection, connection.WithRoundTripper(wire))
	deps.TuneAccelerator = func(cfg *eventaccel.Config) {
		cfg.Wait = win.wait
		cfg.Jitter = func() float64 { return 0.5 }
	}

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
	srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

	harness.start(t, parse(t, docFor(accelerator), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	return &acceleratorRig{
		rig: harness, srv: srv, sqs: queues, win: win, wire: wire, docFor: docFor, opts: opts,
		queue: *created.QueueUrl, bucket: bucket,
	}
}

// awaitMessages waits until the accelerator has read n messages of the queue, whatever they said.
func (a *acceleratorRig) awaitMessages(t *testing.T, count uint64) eventaccel.Status {
	t.Helper()

	var status eventaccel.Status

	require.Eventually(t, func() bool {
		status = *a.core.Status().Accelerator

		return status.Messages[eventaccel.ResultMatched]+status.Messages[eventaccel.ResultSkipped]+
			status.Messages[eventaccel.ResultMalformed] >= count
	}, waitBound, time.Millisecond)

	return status
}

// TestE2E_EventAccelerator runs a core on a bucket that notifies a queue, one row for each way the setting can be.
//
//   - on: an S3 notification of a flag set file makes the change source look now, with no tick of its schedule; the
//     notification of a flag file that is not under a source is skipped, and a message that is not a notification is
//     counted and deleted.
//   - queue down: a queue that is gone does not touch the polling: the accelerator says it is unreachable, counts the
//     failed receives, and the relay keeps serving.
//   - off: without the setting nothing runs: no accelerator in the status.
//   - reload: a reload of the bootstrap file that removes the setting leaves the accelerator as it runs: the setting is
//     listed in pendingRestart.
func TestE2E_EventAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		setting   string
		reload    string
		wantState string
		onFlow    bool
		queueDown bool
		reloaded  bool
	}{
		{name: "on: a notification makes the source look now", setting: acceleratorOn, onFlow: true,
			wantState: eventaccel.StateListening},
		{name: "queue down: the relay keeps serving", setting: acceleratorOn, queueDown: true,
			wantState: eventaccel.StateUnreachable},
		{name: "off: no accelerator and no request to a queue"},
		{name: "reload: the accelerator removed", setting: acceleratorOn, reloaded: true,
			wantState: eventaccel.StateListening},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			accel := startAccelerated(t, tt.setting)

			switch {
			case tt.onFlow:
				accel.runOnFlow(t)
			case tt.queueDown:
				accel.awaitMessages(t, 2)

				_, err := accel.sqs.DeleteQueue(t.Context(), &sqs.DeleteQueueInput{QueueUrl: aws.String(accel.queue)})
				require.NoError(t, err)

				// the failed receive ends in a wait: the test does not poll the clock, it waits for that wait
				select {
				case <-accel.win.backoffs:
				case <-time.After(waitBound):
					require.FailNow(t, "the accelerator did not wait after a failed receive")
				}

				value, _ := accel.value("key-one")
				assert.NotNil(t, value, "the relay keeps serving")
			case tt.reloaded:
				require.NoError(t, accel.core.Reload(parse(t, accel.docFor(tt.reload), accel.opts)))

				select {
				case res := <-accel.rounds:
					assert.Equal(t, flagruntime.OutcomeApplied, res.Outcome, "the pending restart is a new status")
				case <-time.After(waitBound):
					require.FailNow(t, "the engine did not decide the reload")
				}

				assert.Contains(t, accel.core.Status().Source.Runtime.PendingRestart, flagruntime.SettingFlagSetsAccel)
			}

			if tt.wantState != "" {
				// the state leaves "starting" with the first answer of the queue, which a reload does not wait for
				assert.Eventually(t, func() bool {
					status := accel.core.Status().Accelerator

					return status != nil && status.State == tt.wantState
				}, waitBound, time.Millisecond)
			}

			status := accel.core.Status().Accelerator
			if tt.wantState == "" {
				assert.Nil(t, status)

				return
			}

			require.NotNil(t, status)
			assert.Equal(t, tt.wantState, status.State)
		})
	}
}

// runOnFlow is the steps of the row of TestE2E_EventAccelerator that has the accelerator on and well.
func (a *acceleratorRig) runOnFlow(t *testing.T) {
	t.Helper()

	// the queue holds the notifications of the two objects written before the start: the flag set file is under a
	// source, the flag file is not
	started := a.awaitMessages(t, 2)
	assert.Equal(t, uint64(1), started.Messages[eventaccel.ResultMatched])
	assert.Equal(t, uint64(1), started.Messages[eventaccel.ResultSkipped])

	// the burst ends: the accelerator asks the change source for a pass, with no tick of the schedule
	a.win.end <- struct{}{}

	require.Eventually(t, func() bool {
		return a.core.Status().Accelerator.Polls[eventaccel.PollRequested] == 1
	}, waitBound, time.Millisecond)
	a.settle(t)

	// a flag set file that changes makes the next generation without a tick of the scheduler
	srvPut := func(key string, data []byte) { a.srv.PutObject(t, a.bucket, key, data) }
	srvPut("flagsets/one.yaml", []byte("name: one\napiKeys: [key-one, key-x]\nflags:\n  - {key: flags/a.yaml}\n"))

	a.awaitMessages(t, 3)

	a.win.end <- struct{}{}

	a.awaitGeneration(t, 2)
	a.settle(t)

	_, route := a.value("key-x")
	assert.Equal(t, flagruntime.RouteFlagSet, route)

	status := a.core.Status().Accelerator
	assert.Equal(t, eventaccel.StateListening, status.State)
	assert.Equal(t, uint64(2), status.Polls[eventaccel.PollRequested])

	// a message that is no notification is read, counted, and the queue is not stuck on it
	_, err := a.sqs.SendMessage(
		t.Context(),
		&sqs.SendMessageInput{QueueUrl: aws.String(a.queue), MessageBody: aws.String("not json")},
	)
	require.NoError(t, err)

	malformed := a.awaitMessages(t, 4)
	assert.Equal(t, uint64(1), malformed.Messages[eventaccel.ResultMalformed])
}

// The `flags` section on an S3 bucket, with no flag set file in it: the flag set `default` is public, a changed flag
// file and a new one below the prefix are served after a pass, and the pass costs one list and no read of an unchanged
// flag file.
func TestE2E_FlagsSectionS3(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "plain")
	wire := &requestCounter{next: testclient.New(t).Transport}

	opts := secretOptions(map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey})

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))

	doc := s3Doc(
		srv,
		bucket,
		"",
		"flagSets:\n  jitter: 0\nflags:\n  sources:\n    - {connection: src, prefix: flags/}\n"+
			"exporters:\n  tracked: {kind: log}\n",
	)

	deps, harness := newDeps(t, opts)
	deps.Connection = append(deps.Connection, connection.WithRoundTripper(wire))

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	got, route := harness.value("")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	// an unchanged pass: one list, no read
	lists, gets := wire.lists.Load(), wire.gets.Load()

	harness.poll(t)

	assert.EqualValues(t, 1, wire.lists.Load()-lists)
	assert.EqualValues(t, 0, wire.gets.Load()-gets, "the marker of the listing did not move: no read")

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(5))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("")
	assert.EqualValues(t, 5, got)
}

// s3Requests scrapes the metrics endpoint and returns the count of one series of the S3 request metric, by its labels
// (for example `connection="src",operation="get",result="ok"`).
func s3Requests(t *testing.T, handler http.Handler, labels string) float64 {
	t.Helper()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)

	prefix := s3RequestsSeries + "{" + labels + "} "

	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if value, found := strings.CutPrefix(line, prefix); found {
			count, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			require.NoError(t, err)

			return count
		}
	}

	return 0
}

// The requests of the S3 clients of the flag sources are counted in semaphore_s3_requests_total{connection,operation,
// result}, one for every attempt, and the series is on the metrics endpoint of the relay.
func TestE2E_FlagSourcesS3RequestsMetric(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "relaycore-metric")

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
	srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

	env := map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey}
	opts := secretOptions(env)
	doc := s3Doc(srv, bucket, "", quietTail("    - {connection: src, prefix: flagsets/}\n", ""))

	deps, harness := newDeps(t, opts)
	registry := prometheus.NewRegistry()
	deps.Registerer = registry

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	handler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})

	const (
		listOK = `connection="src",operation="list",result="ok"`
		getOK  = `connection="src",operation="get",result="ok"`
	)

	// the cold start listed the source and read the flag set file and the flag file
	assert.InDelta(t, 1, s3Requests(t, handler, listOK), 0)
	assert.InDelta(t, 2, s3Requests(t, handler, getOK), 0)

	// a pass over files that did not change lists again and reads nothing
	harness.poll(t)

	assert.InDelta(t, 2, s3Requests(t, handler, listOK), 0)
	assert.InDelta(t, 2, s3Requests(t, handler, getOK), 0)
}

// A pass of the flag sources on a real S3 emulator is one trace: the span of the pass, and the list, the HEAD and the
// reads of the pass as client spans (the ones that the AWS SDK records) under it. The pass is background work: it is
// the root of its trace, not a child of a request.
func TestE2E_FlagSourcesS3Traces(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "traced")

	doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n" + quietTail("    - {connection: src, prefix: flagsets/}\n", "")

	store := &flagStore{
		env: map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey},
		put: func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
		remove: func(key string) {
			_, err := srv.S3Client(t).DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(key),
			})
			require.NoError(t, err)
		},
		doc: doc,
		tune: func(d *relaycore.Deps) {
			d.Tracing = tracing.New(provider, nil, nil)
		},
		after: func(t *testing.T, poll func()) {
			t.Helper()

			poll()

			var (
				passes []sdktrace.ReadOnlySpan
				calls  []sdktrace.ReadOnlySpan
			)

			for _, span := range sink.Ended() {
				switch {
				case span.Name() == "flagsource poll":
					passes = append(passes, span)
				case strings.HasPrefix(span.Name(), "S3."):
					calls = append(calls, span)
				}
			}

			require.NotEmpty(t, passes)
			require.NotEmpty(t, calls)

			ids := map[trace.SpanID]sdktrace.ReadOnlySpan{}
			for _, pass := range passes {
				ids[pass.SpanContext().SpanID()] = pass
			}

			for _, call := range calls {
				if call.Name() == "S3.HeadBucket" {
					// the startup connection check is background work of its own: the root of its trace, not a pass
					assert.False(t, call.Parent().IsValid(), "the connection check is the root of its trace")

					continue
				}

				pass, ok := ids[call.Parent().SpanID()]
				require.True(t, ok, "the request %s is a child of a pass, never an orphan", call.Name())
				assert.Equal(t, pass.SpanContext().TraceID(), call.SpanContext().TraceID())
				assert.Equal(t, trace.SpanKindClient, call.SpanKind())
			}

			for _, pass := range passes {
				assert.False(t, pass.Parent().IsValid(), "a pass is the root of its trace")
			}
		},
	}

	runFlags(t, store)
}
