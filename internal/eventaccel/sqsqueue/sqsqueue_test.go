package sqsqueue_test

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/eventaccel/sqsqueue"
)

var errQueueDown = errors.New("the queue is down")

const queueURL = "http://queue.example/000000000000/flagset-events"

// fakeSQS answers a receive with its messages and records the calls.
type fakeSQS struct {
	err      error
	failed   []types.BatchResultErrorEntry
	received []*sqs.ReceiveMessageInput
	deleted  []*sqs.DeleteMessageBatchInput
	messages []types.Message
}

func (f *fakeSQS) ReceiveMessage(
	_ context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options),
) (*sqs.ReceiveMessageOutput, error) {
	f.received = append(f.received, in)

	return &sqs.ReceiveMessageOutput{Messages: f.messages}, f.err
}

func (f *fakeSQS) DeleteMessageBatch(
	_ context.Context, in *sqs.DeleteMessageBatchInput, _ ...func(*sqs.Options),
) (*sqs.DeleteMessageBatchOutput, error) {
	f.deleted = append(f.deleted, in)

	return &sqs.DeleteMessageBatchOutput{Failed: f.failed}, f.err
}

func TestQueue_Receive(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		client       *fakeSQS
		name         string
		wantMessages []eventaccel.Message
	}{
		{
			name: "long polls for up to ten messages and returns them",
			client: &fakeSQS{messages: []types.Message{
				{Body: aws.String("a"), ReceiptHandle: aws.String("1")},
				{Body: aws.String("b"), ReceiptHandle: aws.String("2")},
			}},
			wantMessages: []eventaccel.Message{{Body: "a", Handle: "1"}, {Body: "b", Handle: "2"}},
		},
		{name: "an empty queue", client: &fakeSQS{}, wantMessages: []eventaccel.Message{}},
		{name: "an error of the queue", client: &fakeSQS{err: errQueueDown}, wantErr: errQueueDown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			messages, err := sqsqueue.New(tt.client, queueURL).Receive(t.Context())

			require.Len(t, tt.client.received, 1)
			assert.Equal(t, queueURL, aws.ToString(tt.client.received[0].QueueUrl))
			assert.Equal(t, int32(10), tt.client.received[0].MaxNumberOfMessages)
			assert.Equal(t, int32(20), tt.client.received[0].WaitTimeSeconds)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantMessages, messages)
		})
	}
}

func TestQueue_Delete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		client      *fakeSQS
		name        string
		wantHandles []string
	}{
		{name: "deletes the messages in one batch", client: &fakeSQS{}, wantHandles: []string{"1", "2"}},
		{
			name:        "an error of the queue",
			client:      &fakeSQS{err: errQueueDown},
			wantHandles: []string{"1", "2"},
			wantErr:     errQueueDown,
		},
		{
			name:        "a batch that the queue answered but did not delete is an error",
			client:      &fakeSQS{failed: []types.BatchResultErrorEntry{{Id: aws.String("1")}}},
			wantHandles: []string{"1", "2"},
			wantErr:     sqsqueue.ErrDeleteFailed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := sqsqueue.New(tt.client, queueURL).Delete(t.Context(),
				[]eventaccel.Message{{Body: "a", Handle: "1"}, {Body: "b", Handle: "2"}})

			require.Len(t, tt.client.deleted, 1)
			assert.Equal(t, queueURL, aws.ToString(tt.client.deleted[0].QueueUrl))

			handles := make([]string, 0, 2)
			ids := make([]string, 0, 2)

			for _, entry := range tt.client.deleted[0].Entries {
				handles = append(handles, aws.ToString(entry.ReceiptHandle))
				ids = append(ids, aws.ToString(entry.Id))
			}

			assert.Equal(t, tt.wantHandles, handles)
			assert.Equal(t, []string{"0", "1"}, ids)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}
