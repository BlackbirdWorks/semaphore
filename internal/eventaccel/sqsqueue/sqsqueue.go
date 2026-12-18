// Package sqsqueue is the adapter of the event accelerator for an AWS SQS queue: it reads the notifications of the
// queue and deletes them once the accelerator has handled them.
package sqsqueue

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
)

const (
	// longPollSeconds is the wait of a receive: the queue answers when a message arrives or when it is over, so a
	// quiet queue costs about three requests a minute.
	longPollSeconds = 20
	// batchSize is the most messages of a receive, and of a delete (the limit of both calls).
	batchSize = 10
)

// ErrDeleteFailed is the error of a delete that the queue answered but did not do for some of the messages.
var ErrDeleteFailed = errors.New("sqsqueue: the queue did not delete some messages")

// Client is the part of the SQS client that the queue uses; the client of the SDK is one.
type Client interface {
	ReceiveMessage(
		ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options),
	) (*sqs.ReceiveMessageOutput, error)
	DeleteMessageBatch(
		ctx context.Context, in *sqs.DeleteMessageBatchInput, opts ...func(*sqs.Options),
	) (*sqs.DeleteMessageBatchOutput, error)
}

// Queue is a [eventaccel.Queue] on an SQS queue.
type Queue struct {
	client Client
	url    string
}

var _ eventaccel.Queue = (*Queue)(nil)

// New returns the queue at queueURL, read with client.
func New(client Client, queueURL string) *Queue {
	return &Queue{client: client, url: queueURL}
}

// Receive long polls the queue for up to ten messages.
func (q *Queue) Receive(ctx context.Context) ([]eventaccel.Message, error) {
	out, err := q.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(q.url), MaxNumberOfMessages: batchSize, WaitTimeSeconds: longPollSeconds,
	})
	if err != nil {
		return nil, fmt.Errorf("receive from the queue: %w", err)
	}

	messages := make([]eventaccel.Message, 0, len(out.Messages))
	for i := range out.Messages {
		messages = append(messages, eventaccel.Message{
			Body: aws.ToString(out.Messages[i].Body), Handle: aws.ToString(out.Messages[i].ReceiptHandle),
		})
	}

	return messages, nil
}

// Delete removes the messages from the queue.
func (q *Queue) Delete(ctx context.Context, messages []eventaccel.Message) error {
	entries := make([]types.DeleteMessageBatchRequestEntry, 0, len(messages))
	for i := range messages {
		entries = append(entries, types.DeleteMessageBatchRequestEntry{
			Id: aws.String(strconv.Itoa(i)), ReceiptHandle: aws.String(messages[i].Handle),
		})
	}

	out, err := q.client.DeleteMessageBatch(
		ctx,
		&sqs.DeleteMessageBatchInput{QueueUrl: aws.String(q.url), Entries: entries},
	)
	if err != nil {
		return fmt.Errorf("delete from the queue: %w", err)
	}

	if out != nil && len(out.Failed) > 0 {
		return fmt.Errorf("%w: %d of %d messages", ErrDeleteFailed, len(out.Failed), len(messages))
	}

	return nil
}
