//go:build docker

package sqsexporter_test

import (
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	// receiveDeadline is the deadline of the whole wait, and callTimeout bounds one call of the emulator (the long poll
	// of a receive is one second): a call that hangs is stopped and reported, and no call runs past the deadline.
	receiveDeadline = 30 * time.Second
	callTimeout     = 10 * time.Second
)

// errDelete is the error of a message that could not be deleted. It carries the code of the API error and not its
// text, which can repeat the receipt handle.
var errDelete = errors.New("the message could not be deleted")

type received struct {
	event   *exporter.FeatureEvent
	emitter string
}

func createQueue(t *testing.T, client *sqs.Client) string {
	t.Helper()
	// A message that a receive hands out stays invisible for the visibility timeout (30 s by default, as long as the
	// deadline of receiveAll). When the response of a receive is lost (the SDK retries a request after a connection
	// error, under load) the messages of the lost response come back only after that timeout, so it is short here:
	// they are received by a later poll, as a consumer of a real queue would.
	out, err := client.CreateQueue(
		t.Context(),
		&sqs.CreateQueueInput{
			QueueName:  aws.String(gopherstack.UniqueName(t, "queue")),
			Attributes: map[string]string{string(types.QueueAttributeNameVisibilityTimeout): "2"},
		},
	)
	require.NoError(t, err)

	return aws.ToString(out.QueueUrl)
}

// receiveAll polls the queue until want messages were received and deleted. When the deadline passes it fails with
// what the polling saw: the polls and the last error of the API.
func receiveAll(t *testing.T, client *sqs.Client, queueURL string, want int) []received {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), receiveDeadline)
	defer cancel()

	var (
		got       []received
		deleteErr error
	)

	rep := gopherstack.Poll(ctx, callTimeout, 50*time.Millisecond, func(calls *gopherstack.Calls) bool {
		out, err := receiveOnce(calls, client, queueURL)
		if err != nil {
			return false
		}

		for _, msg := range out.Messages {
			r := parseReceived(t, &msg)

			// A failed delete fails the test: the polling stops after this step and the test reports the delete
			// error, whatever the receives would have done afterwards.
			deleteErr = deleteOne(calls, client, queueURL, &msg)
			if deleteErr != nil {
				calls.Stop()

				return false
			}

			got = append(got, r)
		}

		return len(got) >= want
	})

	// The messages are built here, after the polling. A delete that failed fails the test with its own error, whatever
	// the receives did afterwards.
	require.NoError(t, deleteErr, "a message could not be deleted: %s", rep)
	require.Len(t, got, want, "%s", rep)

	return got
}

// receiveOnce does one ReceiveMessage call of the poll.
func receiveOnce(calls *gopherstack.Calls, client *sqs.Client, queueURL string) (*sqs.ReceiveMessageOutput, error) {
	var out *sqs.ReceiveMessageOutput

	err := calls.Do("ReceiveMessage", func(ctx context.Context) error {
		var receiveErr error

		out, receiveErr = client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl: aws.String(queueURL), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
			MessageAttributeNames: []string{"All"},
		})
		if receiveErr != nil {
			return fmt.Errorf("receive message: %w", receiveErr)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("receive once: %w", err)
	}

	return out, nil
}

// parseReceived decodes the event and the emitter attribute of a message.
func parseReceived(t *testing.T, msg *types.Message) received {
	t.Helper()

	var e *exporter.FeatureEvent
	require.NoError(t, jsonv2.Unmarshal([]byte(aws.ToString(msg.Body)), &e, jsonkit.Lenient()))

	r := received{event: e}
	if a, ok := msg.MessageAttributes["emitter"]; ok {
		r.emitter = aws.ToString(a.StringValue)
	}

	return r
}

// deleteOne deletes a message. An error carries the code of the API error and not its text.
func deleteOne(calls *gopherstack.Calls, client *sqs.Client, queueURL string, msg *types.Message) error {
	err := calls.Do("DeleteMessage", func(ctx context.Context) error {
		_, delErr := client.DeleteMessage(
			ctx,
			&sqs.DeleteMessageInput{QueueUrl: aws.String(queueURL), ReceiptHandle: msg.ReceiptHandle},
		)
		if delErr == nil {
			return nil
		}

		code := "no API code"
		if apiErr, ok := errors.AsType[smithy.APIError](delErr); ok {
			code = apiErr.ErrorCode()
		}

		return fmt.Errorf("%w (%s)", errDelete, code)
	})
	if err != nil {
		return fmt.Errorf("delete message: %w", err)
	}

	return nil
}

func events(n int) []exporter.ExportableEvent {
	res := make([]exporter.ExportableEvent, 0, n)
	for i := range n {
		res = append(res, &exporter.FeatureEvent{
			Kind:         "feature",
			ContextKind:  "user",
			UserKey:      fmt.Sprintf("user-%04d", i),
			CreationDate: int64(1617970547 + i),
			Key:          "my-flag",
			Variation:    "enabled",
			Value:        fmt.Sprintf("value-%d", i),
			Source:       "SERVER",
			Default:      false,
			Version:      "",
			Metadata:     nil,
		})
	}

	return res
}

func TestE2E_Export(t *testing.T) {
	t.Parallel()
	srv := gopherstack.Connect(t)

	tests := []struct {
		name         string
		nbEvents     int
		nbCalls      int
		wantReceived int
	}{
		{name: "one event", nbEvents: 1, nbCalls: 1, wantReceived: 1},
		{name: "25 events in one call (more than one receive)", nbEvents: 25, nbCalls: 1, wantReceived: 25},
		{name: "25 events in five calls", nbEvents: 25, nbCalls: 5, wantReceived: 25},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := srv.MustAwsConfig(t)
			client := sqs.NewFromConfig(cfg)
			queueURL := createQueue(t, client)
			exp := &sqsexporter.Exporter{QueueURL: queueURL, AwsConfig: &cfg}

			all := events(tt.nbEvents)

			per := (len(all) + tt.nbCalls - 1) / tt.nbCalls
			for i := 0; i < len(all); i += per {
				require.NoError(
					t,
					exp.Export(
						logctx.With(context.Background(), slog.New(slog.DiscardHandler)),
						all[i:min(i+per, len(all))],
					),
				)
			}

			got := receiveAll(t, client, queueURL, tt.nbEvents)
			require.Len(t, got, tt.wantReceived)
			slices.SortFunc(got, func(a, b received) int { return cmp.Compare(a.event.UserKey, b.event.UserKey) })

			for i, g := range got {
				assert.Equal(t, fmt.Sprintf("user-%04d", i), g.event.UserKey)
				assert.Equal(t, "my-flag", g.event.Key)
				assert.Equal(t, fmt.Sprintf("value-%d", i), g.event.Value)
				assert.Equal(t, "enabled", g.event.Variation)
				assert.Equal(t, "GO Feature Flag", g.emitter)
			}
		})
	}
}

func TestE2E_Export_Errors(t *testing.T) {
	t.Parallel()
	srv := gopherstack.Connect(t)

	tests := []struct {
		name     string
		queueURL func(t *testing.T) string
		wantErr  string
	}{
		{
			name:     "empty queue url",
			queueURL: func(*testing.T) string { return "" },
			wantErr:  "impossible to init SQS exporter: QueueURL is a mandatory parameter",
		},
		{
			name: "unknown queue",
			queueURL: func(t *testing.T) string {
				t.Helper()

				return srv.Endpoint + "/000000000000/" + gopherstack.UniqueName(t, "noqueue")
			},
			wantErr: "AWS.SimpleQueueService.NonExistentQueue: The specified queue does not exist.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := srv.MustAwsConfig(t)
			e := &sqsexporter.Exporter{QueueURL: tt.queueURL(t), AwsConfig: &cfg}
			require.ErrorContains(
				t,
				e.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), events(1)),
				tt.wantErr,
			)
		})
	}
}

func TestE2E_Export_FifoQueue(t *testing.T) {
	t.Parallel()
	srv := gopherstack.Connect(t)
	cfg := srv.MustAwsConfig(t)
	client := sqs.NewFromConfig(cfg)
	out, err := client.CreateQueue(t.Context(), &sqs.CreateQueueInput{
		QueueName:  aws.String(gopherstack.UniqueName(t, "fifo") + ".fifo"),
		Attributes: map[string]string{string(types.QueueAttributeNameFifoQueue): "true"},
	})
	require.NoError(t, err)
	// The exporter sets neither MessageGroupId nor deduplication id: AWS rejects such messages on a
	// FIFO queue, so FIFO queues are not supported by this exporter. The batch call reports it for the entry, with the
	// code of the service, as a sender fault: the exporter gives up at once and the error keeps code and message.
	e := &sqsexporter.Exporter{QueueURL: aws.ToString(out.QueueUrl), AwsConfig: &cfg}
	require.ErrorContains(t, e.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), events(1)),
		"refused: InvalidParameterValue.MissingMessageGroupID: The request must contain the parameter MessageGroupId.")
}
