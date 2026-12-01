//go:build docker

package relaycore_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// windows is the timer of the accelerator that the test drives: a window of a burst ends when the test says so, and
// the wait after a failed receive is recorded and never ends (the test needs no second try).
type windows struct {
	end      chan struct{}
	backoffs chan time.Duration
	interval time.Duration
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
		return ctx.Err()
	}
}

// acceleratorRig is a core on an S3 bucket that notifies an SQS queue of every object written to it.
type acceleratorRig struct {
	*rig

	srv     *gopherstack.Server
	sqs     *sqs.Client
	wire    *countingWire
	win     *windows
	publish *publication
	// docFor is the bootstrap file of the rig with the given eventAccelerator setting of the manifest.
	docFor func(setting string) string
	queue  string
	bucket string
	opts   bootstrap.LoadOptions
}

const acceleratorInterval = time.Second

// startAccelerated starts a core whose control plane is a gopherstack bucket and whose event accelerator reads a queue
// that the bucket notifies. extraConnection is more connections of the file.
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
		return "version: 2\nconnections:\n  " + connName + ":\n    type: s3" + awsDoc + "    bucket: " + bucket +
			"\n    pathStyle: true\n  events:\n    type: sqs" + awsDoc + "    queueUrl: " + *created.QueueUrl + "\n" +
			"controlPlane:\n  connection: " + connName + "\n  manifest: {key: " + manifestKey + ", channel: " +
			channelName + ", jitter: 0" + setting + "}\nexporters:\n  tracked: {kind: log}\nnotifiers:\n" +
			"  hook: {kind: webhook, endpointUrl: {fromEnv: " + hookEnv + "}}\n"
	}

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey, hookEnv: hookURL})

	rdeps, harness := newDeps(t, opts)
	wire := &countingWire{}
	win := newWindows(acceleratorInterval)

	rdeps.Connection = append(rdeps.Connection, connection.WithRoundTripper(wire))
	rdeps.TuneAccelerator = func(cfg *eventaccel.Config) {
		cfg.Wait = win.wait
		cfg.Jitter = func() float64 { return 0.5 }
	}

	pub := twoSets(t, func(key string, data []byte) { srv.PutObject(t, bucket, key, data) })
	pub.publish()

	harness.start(t, parse(t, docFor(accelerator), opts), rdeps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	return &acceleratorRig{
		rig:     harness,
		srv:     srv,
		sqs:     queues,
		wire:    wire,
		win:     win,
		docFor:  docFor,
		opts:    opts,
		queue:   *created.QueueUrl,
		bucket:  bucket,
		publish: pub,
	}
}

// s3Requests are the requests of the S3 connection since the last call: the ones of the queue are left out.
func (a *acceleratorRig) s3Requests() requestCounts {
	var own []string

	for _, req := range a.wire.take() {
		if strings.Contains(req, "/"+a.bucket+"/") {
			own = append(own, req)
		}
	}

	return countRequests(own)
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

const acceleratorOn = ", eventAccelerator: {connection: events, minInterval: 1s}"

// TestE2E_EventAccelerator runs a core on a bucket that notifies a queue, one row for each way the setting can be.
//
//   - on: an S3 notification of the manifest makes the reader poll now, with no tick of its schedule: one conditional
//     GET of the manifest (it answers 200) and one GET for each object that changed. The notifications of the objects
//     are skipped, a duplicate of the notification of the manifest costs no request, and a message that is not a
//     notification is counted and deleted.
//   - queue down: a queue that is gone does not touch the polling: the accelerator says it is unreachable, counts the
//     failed receives, and the scheduled poll costs what it cost.
//   - off: without the setting nothing new runs: no accelerator in the status, no request to a queue.
//   - reload: a reload of the bootstrap file that adds, changes or removes the setting leaves the accelerator as it
//     runs: the setting is listed in pendingRestart, the queue is still read, and no request is made.
func TestE2E_EventAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// setting is the eventAccelerator setting of the manifest at the start; reload the one of the reload.
		setting string
		reload  string
		// wantState is the state of the accelerator at the end, empty for none.
		wantState string
		// wantPoll are the S3 requests of the scheduled poll at the end, zero for a row that does not poll.
		wantPoll         requestCounts
		wantReceiveError uint64
		onFlow           bool
		queueDown        bool
		reloaded         bool
		wantServes       bool
	}{
		{
			name: "on: a notification of the manifest makes the reader poll now", setting: acceleratorOn,
			onFlow: true, wantState: eventaccel.StateListening,
			wantPoll: requestCounts{Total: 1, Manifest: 1, NotModified: 1},
		},
		{
			name: "queue down: the scheduled poll costs what it cost", setting: acceleratorOn, queueDown: true,
			wantState: eventaccel.StateUnreachable, wantReceiveError: 1, wantServes: true,
			wantPoll: requestCounts{Total: 1, Manifest: 1, NotModified: 1},
		},
		{
			name:     "off: no accelerator and no request to a queue",
			wantPoll: requestCounts{Total: 1, Manifest: 1, NotModified: 1},
		},
		{
			name: "reload: the interval changed", setting: acceleratorOn, reloaded: true,
			reload:    ", eventAccelerator: {connection: events, minInterval: 30s}",
			wantState: eventaccel.StateListening,
		},
		{
			name: "reload: the accelerator removed", setting: acceleratorOn, reloaded: true,
			wantState: eventaccel.StateListening,
		},
		{name: "reload: the accelerator added", reloaded: true, reload: acceleratorOn},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			accel := startAccelerated(t, tt.setting)

			switch {
			case tt.onFlow:
				accel.runOnFlow(t)
			case tt.queueDown:
				accel.awaitMessages(t, 4)
				accel.wire.take()

				_, err := accel.sqs.DeleteQueue(t.Context(), &sqs.DeleteQueueInput{QueueUrl: aws.String(accel.queue)})
				require.NoError(t, err)

				// the failed receive ends in a wait: the test does not poll the clock, it waits for that wait
				waitCtx, cancel := context.WithTimeout(t.Context(), waitBound)
				defer cancel()

				select {
				case <-accel.win.backoffs:
				case <-waitCtx.Done():
					require.FailNow(t, "the accelerator did not wait after a failed receive")
				}
			case tt.reloaded:
				accel.s3Requests()

				require.NoError(t, accel.core.Reload(parse(t, accel.docFor(tt.reload), accel.opts)))
				assert.Equal(t, flagruntime.OutcomeApplied, accel.awaitRound(t).Outcome,
					"the pending restart is a new status")
				assert.Contains(
					t,
					accel.core.Status().Source.Runtime.PendingRestart,
					flagruntime.SettingControlPlaneMan,
				)
				assert.Equal(t, requestCounts{}, accel.s3Requests(), "a reload costs no request")
			default:
				accel.wire.take()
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
			} else if assert.NotNil(t, status) {
				assert.Equal(t, tt.wantState, status.State)
				assert.GreaterOrEqual(t, status.ReceiveErrors, tt.wantReceiveError)
			}

			if tt.wantServes {
				value, _ := accel.value("key-one")
				assert.NotNil(t, value, "the relay keeps serving")
			}

			if tt.wantPoll.Total > 0 {
				// the scheduled poll is one conditional GET answered 304, whatever the queue does
				accel.poll(t)
				assert.Equal(t, tt.wantPoll, accel.s3Requests())
			}
		})
	}
}

// runOnFlow is the steps of the row of TestE2E_EventAccelerator that has the accelerator on and well.
func (a *acceleratorRig) runOnFlow(t *testing.T) {
	t.Helper()

	cold := a.s3Requests()
	assert.Equal(
		t,
		requestCounts{Total: 4, Manifest: 1, Objects: 3},
		cold,
		"the cold start: the manifest and three objects",
	)

	// the queue holds the notifications of the objects and the manifest of generation 1: the accelerator read them
	// while the relay started, and the manifest was read already, so nothing is polled for them
	started := a.awaitMessages(t, 4)
	assert.Equal(t, uint64(1), started.Messages[eventaccel.ResultMatched])
	assert.Equal(t, uint64(3), started.Messages[eventaccel.ResultSkipped])

	a.win.end <- struct{}{}

	assert.Eventually(t, func() bool { return a.core.Status().Accelerator.Polls[eventaccel.PollUnneeded] == 1 },
		waitBound, time.Millisecond)
	assert.Equal(t, requestCounts{}, a.s3Requests(), "a notification of a manifest that was read costs nothing")

	// generation 2 changes one flags object: S3 notifies the new object and the manifest
	a.publish.flags[objA] = flagsYAML(7)
	a.publish.publish()

	a.awaitMessages(t, 4+4)

	a.win.end <- struct{}{}

	a.awaitGeneration(t, 2)
	a.settle(t)

	// the reader polled once and fetched the object that changed: no tick of the scheduler was needed
	assert.Equal(t, requestCounts{Total: 2, Manifest: 1, Objects: 1}, a.s3Requests(),
		"one manifest GET (200) and the flags object that changed")

	status := a.core.Status().Accelerator
	assert.Equal(t, eventaccel.StateListening, status.State)
	assert.Equal(t, uint64(1), status.Polls[eventaccel.PollRequested])

	// a message that is no notification is read, counted, and the queue is not stuck on it
	_, err := a.sqs.SendMessage(
		t.Context(),
		&sqs.SendMessageInput{QueueUrl: aws.String(a.queue), MessageBody: aws.String("not json")},
	)
	require.NoError(t, err)

	malformed := a.awaitMessages(t, 4+4+1)
	assert.Equal(t, uint64(1), malformed.Messages[eventaccel.ResultMalformed])
	assert.Equal(t, requestCounts{}, a.s3Requests())
}
