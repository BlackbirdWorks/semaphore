//go:build docker

package fleet_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	// readDeadline bounds the whole read of a queue back, and callTimeout one call of the emulator: a failure bound,
	// never a pause.
	readDeadline = 30 * time.Minute
	callTimeout  = 30 * time.Second
	// queueVisibility is the visibility timeout of the queue in seconds. A message that a receive handed out is
	// deleted at once. When the answer of a receive is lost (the SDK sends the request again after a connection error,
	// under load) its messages are invisible until the timeout, and they come back to a later receive: so it is short.
	queueVisibility = "2"
	// receiveBatch is the most messages one receive takes, and getRecordsLimit the most records one read takes.
	receiveBatch    = 10
	getRecordsLimit = 1000
)

// awsEnv is the secrets of the connections that point at the emulator, as the bootstrap file names them.
func awsEnv() map[string]string {
	return map[string]string{"FLEET_AK": gopherstack.AccessKey, "FLEET_SK": gopherstack.SecretKey}
}

// awsConnection is the connection entry that points a queue exporter at the emulator, as one YAML flow line.
func awsConnection(srv *gopherstack.Server, name, typ, extra string) string {
	return "  " + name + ": {type: " + typ + ", endpoint: " + srv.Endpoint + ", region: " + gopherstack.Region + extra +
		", credentials: {type: static, accessKeyId: {fromEnv: FLEET_AK}, secretAccessKey: {fromEnv: FLEET_SK}}}\n"
}

// sqsSink is the SQS exporter on a queue of the emulator. The events are read back with receives; a message is told
// apart by its identifier, so a message that the queue delivers twice is one, and a message that the relay sent twice
// is two.
func sqsSink(t *testing.T) *eventSink {
	t.Helper()

	srv := gopherstack.Connect(t)
	transport := &http.Transport{}
	cfg := srv.MustAwsConfig(t)
	cfg.HTTPClient = &http.Client{Transport: transport}
	client := sqs.NewFromConfig(cfg)

	created, err := client.CreateQueue(t.Context(), &sqs.CreateQueueInput{
		QueueName:  aws.String(gopherstack.UniqueName(t, "fleet")),
		Attributes: map[string]string{string(sqstypes.QueueAttributeNameVisibilityTimeout): queueVisibility},
	})
	require.NoError(t, err)

	queueURL := aws.ToString(created.QueueUrl)
	sink := &eventSink{
		connections: awsConnection(srv, "ev", "sqs", ", queueUrl: \""+queueURL+"\""),
		env:         awsEnv(),
		section:     "{kind: sqs, connection: ev, flushInterval: 1h, maxEventInMemory: 64}",
		release:     transport.CloseIdleConnections,
		maxQueued:   sqsBacklog,
	}

	sink.read = func(t *testing.T) []string {
		t.Helper()

		return readSQS(t, client, queueURL, sink.want)
	}

	return sink
}

const (
	// sqsBacklog is the most events that the SQS exporter may hold while the traffic runs. It sends a message for each
	// event, one after the other, and at the full size the relay hands it events faster than the emulator takes them:
	// past the limit of its queue (50000 events) it drops, as a slow exporter does. The driver waits below that.
	sqsBacklog = 10000
	// kinesisRetained is the records that the emulator keeps in a shard.
	kinesisRetained = 10000
	// receivers is the number of goroutines that receive from the queue at once: the full size holds 120000 messages,
	// ten at a time.
	receivers = 8
	// maxEmptyReceives is the empty answers in a row after which a receiver gives up on a queue that holds fewer
	// messages than it must: a failure bound.
	maxEmptyReceives = 10
)

// inbox is the messages that the receivers took, by identifier, and the errors they met: a receiver only records, the
// test goroutine asserts.
type inbox struct {
	bodies map[string]string
	errs   []error
	// received counts the messages that the receives returned, repeats of an identifier included.
	received int
	mu       sync.Mutex
}

// add keeps the messages and says how many distinct ones the inbox holds.
func (in *inbox) add(messages []sqstypes.Message) int {
	in.mu.Lock()
	defer in.mu.Unlock()

	for _, msg := range messages {
		in.bodies[aws.ToString(msg.MessageId)] = aws.ToString(msg.Body)
		in.received++
	}

	return len(in.bodies)
}

// fail records the error of a receiver.
func (in *inbox) fail(err error) {
	in.mu.Lock()
	defer in.mu.Unlock()

	in.errs = append(in.errs, err)
}

// deleteBatch deletes the messages that a receive returned.
func deleteBatch(ctx context.Context, client *sqs.Client, queueURL string, messages []sqstypes.Message) error {
	entries := make([]sqstypes.DeleteMessageBatchRequestEntry, len(messages))
	for i, msg := range messages {
		entries[i] = sqstypes.DeleteMessageBatchRequestEntry{
			Id: aws.String(strconv.Itoa(i)), ReceiptHandle: msg.ReceiptHandle,
		}
	}

	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()

	out, err := client.DeleteMessageBatch(callCtx, &sqs.DeleteMessageBatchInput{
		QueueUrl: aws.String(queueURL), Entries: entries,
	})
	if err != nil {
		return fmt.Errorf("delete the messages: %w", err)
	}

	if len(out.Failed) > 0 {
		return fmt.Errorf("%w: %d of %d", errNotDeleted, len(out.Failed), len(messages))
	}

	return nil
}

// errNotDeleted is the error of messages that a batch delete refused.
var errNotDeleted = errors.New("messages were not deleted")

// receiveUntilEnough is one receiver of readSQS: it receives and deletes until the inbox holds want messages or
// the empty answers say that no more come. A failure stops the others (cancel).
func receiveUntilEnough(
	ctx context.Context, cancel context.CancelFunc, client *sqs.Client, queueURL string, box *inbox, want int,
) {
	empty := 0

	for {
		// a receive that follows an empty answer is a long poll: the queue may answer a short poll with
		// nothing while messages are there
		callCtx, cancelCall := context.WithTimeout(ctx, callTimeout)
		got, err := client.ReceiveMessage(callCtx, &sqs.ReceiveMessageInput{
			QueueUrl: aws.String(queueURL), MaxNumberOfMessages: receiveBatch,
			WaitTimeSeconds: min(int32(empty), 1),
		})

		cancelCall()

		if err != nil {
			box.fail(err)
			cancel() // the others stop too

			return
		}

		held := box.add(got.Messages)
		if len(got.Messages) > 0 {
			empty = 0

			// a message that is not deleted stays in flight, and a queue takes 120000 of them: the full size
			// holds more
			deleteErr := deleteBatch(ctx, client, queueURL, got.Messages)
			if deleteErr != nil {
				box.fail(deleteErr)
				cancel()

				return
			}

			continue
		}

		// an empty answer ends the read once every event is there; a queue that is still short of events after
		// as many empty answers as maxEmptyReceives is missing them, and the comparison says which
		empty++
		if held >= want || empty >= maxEmptyReceives {
			return
		}
	}
}

// readSQS receives from the queue until it holds want distinct messages and a receive answers with none: a message that
// was sent in excess shows up before that. A message is told apart by its identifier, so one that the queue delivers
// twice is one, and one that the relay sent twice is two.
func readSQS(t *testing.T, client *sqs.Client, queueURL string, want int) []string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), readDeadline)
	defer cancel()

	box := &inbox{bodies: map[string]string{}}

	var wg sync.WaitGroup

	for range receivers {
		wg.Go(func() { receiveUntilEnough(ctx, cancel, client, queueURL, box, want) })
	}

	wg.Wait()
	require.Empty(t, box.errs, "receive failed")
	t.Logf("sqs: %d messages received, %d distinct identifiers", box.received, len(box.bodies))

	out := make([]string, 0, len(box.bodies))
	for _, body := range box.bodies {
		out = append(out, eventIDs(t, strings.NewReader(body))...)
	}

	return out
}

// drainPace is the pause between two reads of the stream while the relay runs.
const drainPace = 10 * time.Millisecond

// kinesisDrain reads a stream while the relay writes to it, and keeps what it read. The emulator keeps only the newest
// 10000 records of a shard and an iterator of it returns 10000 records at most (issue 2565 of its repository), and the
// exporter sends every event to one shard, so a read at the end of a run of 120000 events would find 10000 of them. A
// goroutine that reads as the records come, with a new iterator after the last sequence number it saw each time, keeps
// them all. It only records: the test goroutine asserts.
type kinesisDrain struct {
	client *kinesis.Client
	bodies map[string]string
	// last is the sequence number of the last record read, nil before the first.
	last   *string
	shard  *string
	stream string
	stop   chan struct{}
	done   chan struct{}
	errs   []error
	mu     sync.Mutex
}

// take reads the stream from the last record that it saw to its end and keeps the records, told apart by their
// sequence number.
func (d *kinesisDrain) take(ctx context.Context) {
	input := &kinesis.GetShardIteratorInput{
		StreamName: aws.String(
			d.stream,
		),
		ShardId:           d.shard,
		ShardIteratorType: kinesistypes.ShardIteratorTypeTrimHorizon,
	}
	if d.last != nil {
		input.ShardIteratorType = kinesistypes.ShardIteratorTypeAfterSequenceNumber
		input.StartingSequenceNumber = d.last
	}

	first, err := d.client.GetShardIterator(ctx, input)
	if err != nil {
		d.fail(err)

		return
	}

	iterator := first.ShardIterator

	for {
		out, getErr := d.client.GetRecords(ctx, &kinesis.GetRecordsInput{
			ShardIterator: iterator, Limit: aws.Int32(getRecordsLimit),
		})
		if getErr != nil {
			d.fail(getErr)

			return
		}

		iterator = out.NextShardIterator

		d.mu.Lock()
		for _, rec := range out.Records {
			d.bodies[aws.ToString(rec.SequenceNumber)] = string(rec.Data)
			d.last = rec.SequenceNumber
		}
		d.mu.Unlock()

		if len(out.Records) == 0 {
			return
		}
	}
}

// fail records an error of the drain.
func (d *kinesisDrain) fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.errs = append(d.errs, err)
}

// run reads every pace until it is told to stop, and once more after that.
func (d *kinesisDrain) run(ctx context.Context) {
	defer close(d.done)

	ticker := time.NewTicker(drainPace)
	defer ticker.Stop()

	for {
		d.take(ctx)

		select {
		case <-d.stop:
			d.take(ctx)

			return
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// finish stops the drain, waits for it and returns the events it read.
func (d *kinesisDrain) finish(t *testing.T) []string {
	t.Helper()

	close(d.stop)
	<-d.done

	require.Empty(t, d.errs, "read of the stream failed")

	seen := make(map[string]struct{}, len(d.bodies))
	out := make([]string, 0, len(d.bodies))
	repeated := 0

	for _, body := range d.bodies {
		for _, event := range eventIDs(t, strings.NewReader(body)) {
			// PutRecords is at-least-once: the SDK sends a request again when its answer is lost, and the emulator
			// has stored its records already. Two records with the same event are one event of the relay: the stream
			// does not tell a request that was sent twice from an event that was sent twice, and the status of the
			// relay (every event handed was exported once) says the relay sent each one once.
			if _, dup := seen[event]; dup {
				repeated++

				continue
			}

			seen[event] = struct{}{}

			out = append(out, event)
		}
	}

	t.Logf("kinesis: %d records, %d of them repeat an event (PutRecords retries)", len(d.bodies), repeated)

	return out
}

// emulatorAttempts is the number of attempts of a request of the test to the emulator, the first one included. The
// default of the SDK is 3. TODO: remove the raise (the default is enough) when BlackbirdWorks/gopherstack issue 2567
// is fixed.
const emulatorAttempts = 10

// kinesisSink is the Kinesis exporter on a stream of the emulator, read by a drain that starts with the sink.
func kinesisSink(t *testing.T) *eventSink {
	t.Helper()

	srv := gopherstack.Connect(t)
	transport := &http.Transport{}
	cfg := srv.MustAwsConfig(t)
	cfg.HTTPClient = &http.Client{Transport: transport}
	// the GetRecords of the emulator now and then ends with an unexpected EOF under load, and the SDK retries it
	client := kinesis.NewFromConfig(cfg, func(o *kinesis.Options) { o.RetryMaxAttempts = emulatorAttempts })
	stream := gopherstack.UniqueName(t, "fleet")

	_, err := client.CreateStream(t.Context(), &kinesis.CreateStreamInput{
		StreamName: aws.String(stream), ShardCount: aws.Int32(1),
	})
	require.NoError(t, err)

	var shard *string

	active := gopherstack.Poll(t.Context(), callTimeout, 100*time.Millisecond, func(calls *gopherstack.Calls) bool {
		ready := false

		describeErr := calls.Do("DescribeStream", func(ctx context.Context) error {
			out, describe := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: aws.String(stream)})
			if describe != nil {
				return fmt.Errorf("describe stream: %w", describe)
			}

			ready = out.StreamDescription.StreamStatus == kinesistypes.StreamStatusActive
			if ready {
				shard = out.StreamDescription.Shards[0].ShardId
			}

			return nil
		})

		return describeErr == nil && ready
	})
	require.True(t, active.Done, "stream %s not active %s", stream, active)

	drain := &kinesisDrain{
		client: client, shard: shard, stream: stream, bodies: map[string]string{},
		stop: make(chan struct{}), done: make(chan struct{}),
	}

	ctx, cancel := context.WithCancel(t.Context())
	go drain.run(ctx)

	t.Cleanup(func() {
		cancel()
		<-drain.done
	})

	sink := &eventSink{
		connections: awsConnection(srv, "ev", "kinesis", ", stream: "+stream),
		env:         awsEnv(),
		section:     "{kind: kinesis, connection: ev, flushInterval: 1h, maxEventInMemory: 64}",
		release:     transport.CloseIdleConnections,
		read: func(t *testing.T) []string {
			t.Helper()

			return drain.finish(t)
		},
	}

	// The emulator keeps the newest 10000 records of a shard and returns no more than that from an iterator (issue 2565
	// of its repository, BlackbirdWorks/gopherstack), and the exporter writes every event to one shard: the full size
	// holds 120000 events, so the stream gives back a part of them. At the full size this test proves that at least
	// 10000 events are in the stream, that each was sent by the relay, and that none is twice in it. It does not prove
	// that every event reached the stream: a loss inside the exporter (a partial PutRecords failure counted as
	// exported, say) is not visible there; only the accounting of the relay (handed, exported, dropped) vouches for it.
	// The small size, below the limit of the emulator, compares the exact set.
	if sizeFromEnv(t).Name == fleet.NameFull {
		sink.retained = kinesisRetained
	}

	return sink
}

// TestE2E_FleetEvents_SQSExporter runs the accounting on the SQS exporter, on a queue of the emulator.
func TestE2E_FleetEvents_SQSExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, sqsSink(t))
}

// TestE2E_FleetEvents_KinesisExporter runs the accounting on the Kinesis exporter, on a stream of the emulator.
func TestE2E_FleetEvents_KinesisExporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, kinesisSink(t))
}
