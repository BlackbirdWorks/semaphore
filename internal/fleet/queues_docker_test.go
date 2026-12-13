//go:build docker

package fleet_test

import (
	"bytes"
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

// readStream reads the shard of the stream from its oldest record to its end and returns the events of the records, an
// event once however many records hold it: a retried PutRecords may leave a record twice, and the status of the relay
// (every event handed was exported once) vouches that the relay sent each event once.
func readStream(t *testing.T, client *kinesis.Client, stream string, shard *string) []string {
	t.Helper()

	first, err := client.GetShardIterator(t.Context(), &kinesis.GetShardIteratorInput{
		StreamName: aws.String(stream), ShardId: shard, ShardIteratorType: kinesistypes.ShardIteratorTypeTrimHorizon,
	})
	require.NoError(t, err)

	seen := map[string]struct{}{}
	out := []string{}
	records, repeated := 0, 0
	iterator := first.ShardIterator

	for {
		got, getErr := client.GetRecords(t.Context(), &kinesis.GetRecordsInput{
			ShardIterator: iterator, Limit: aws.Int32(getRecordsLimit),
		})
		require.NoError(t, getErr, "read of the stream failed")

		iterator = got.NextShardIterator

		for _, rec := range got.Records {
			records++

			for _, event := range eventIDs(t, bytes.NewReader(rec.Data)) {
				if _, dup := seen[event]; dup {
					repeated++

					continue
				}

				seen[event] = struct{}{}

				out = append(out, event)
			}
		}

		if len(got.Records) == 0 {
			break
		}
	}

	t.Logf("kinesis: %d records, %d repeat an event (PutRecords retries)", records, repeated)

	return out
}

// kinesisSink is the Kinesis exporter on a stream of the emulator, read in full once the relay stopped.
func kinesisSink(t *testing.T) *eventSink {
	t.Helper()

	srv := gopherstack.Connect(t)
	transport := &http.Transport{}
	cfg := srv.MustAwsConfig(t)
	cfg.HTTPClient = &http.Client{Transport: transport}
	client := kinesis.NewFromConfig(cfg)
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

	sink := &eventSink{
		connections: awsConnection(srv, "ev", "kinesis", ", stream: "+stream),
		env:         awsEnv(),
		section:     "{kind: kinesis, connection: ev, flushInterval: 1h, maxEventInMemory: 64}",
		release:     transport.CloseIdleConnections,
		read: func(t *testing.T) []string {
			t.Helper()

			return readStream(t, client, stream, shard)
		},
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
