package sqsexporter

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

var (
	errMessageRefused      = errors.New("send SQS message: refused")
	errImpossibleToInitSQS = errors.New(
		"impossible to init SQS exporter: QueueURL is a mandatory parameter",
	)
)

var _ exporter.Exporter = &Exporter{}

// Exporter sends evaluation events to Amazon SQS.
type Exporter struct {
	sqsService       *sqs.Client
	AwsConfig        *aws.Config
	emitterAttrs     map[string]types.MessageAttributeValue
	QueueURL         string
	SQSClientOptions []func(*sqs.Options)
	// BaseBackoff is the pause before the first new try of the entries that SQS refused without a fault of the
	// sender; it doubles with each try up to MaxBackoff, spread by jitter. Default: 100ms.
	BaseBackoff time.Duration
	// MaxBackoff caps the pause between two tries. Default: 2s.
	MaxBackoff time.Duration
	initMu     sync.Mutex
	initDone   bool
}

const (
	// maxEntriesPerBatch is the number of messages of one SendMessageBatch call of SQS.
	maxEntriesPerBatch = 10
	// maxBytes is the size of one message and the total size of the messages of one SendMessageBatch call: 1 MiB,
	// 1,048,576 bytes, as the documentation of api_op_SendMessageBatch.go and api_op_SendMessage.go of
	// github.com/aws/aws-sdk-go-v2/service/sqs says. SQS counts the body and the names, types and values of the
	// message attributes.
	maxBytes = 1024 * 1024
	// maxBatchAttempts is the number of times the entries of one call that SQS refused are sent again, as long as the
	// refusal is no fault of the sender.
	maxBatchAttempts = 3

	defaultBaseBackoff = 100 * time.Millisecond
	defaultMaxBackoff  = 2 * time.Second
	// backoffFloor is the share of the pause that the jitter never takes away.
	backoffFloor = 0.5
)

// attributesSize is the size that the one attribute of a message counts for in the limit of a call: its name, its type
// and its value.
const attributesSize = len("emitter") + len("String") + len("GO Feature Flag")

// Export sends the events as SQS messages, up to 10 messages and 1 MiB (body and attributes) to a call. An Export
// cannot report a partial success: when it returns an error the caller sends the whole batch again. So the entries
// that SQS refuses for a reason that is not theirs are sent again here (alone), and the ones that succeeded are not
// sent again by this call.
func (f *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	if f.QueueURL == "" {
		return errImpossibleToInitSQS
	}

	initErr := f.initialize(ctx)
	if initErr != nil {
		return initErr
	}

	entries := make([]types.SendMessageBatchRequestEntry, 0, min(len(events), maxEntriesPerBatch))
	size := 0

	var skipped skippedEvents

	for position, event := range events {
		messageBody, err := jsonv2.Marshal(event, jsonkit.Wire())
		if err != nil {
			skipped.encodeFailed(position, err)

			continue
		}

		messageSize := len(messageBody) + attributesSize
		if messageSize > maxBytes {
			skipped.tooBig(position, messageSize)

			continue
		}

		if len(entries) > 0 &&
			(len(entries) >= maxEntriesPerBatch || size+messageSize > maxBytes) {
			sendErr := f.sendBatch(ctx, entries)
			if sendErr != nil {
				return sendErr
			}

			entries, size = entries[:0], 0
		}

		entries = append(entries, types.SendMessageBatchRequestEntry{
			Id:                aws.String(strconv.Itoa(len(entries))),
			MessageBody:       aws.String(string(messageBody)),
			MessageAttributes: f.emitterAttrs,
		})
		size += messageSize
	}

	if len(entries) > 0 {
		sendErr := f.sendBatch(ctx, entries)
		if sendErr != nil {
			return sendErr
		}
	}

	return skipped.err()
}

// oversizeEvent is an event that is too big for any SQS message: its place in the flush and its size.
type oversizeEvent struct {
	position int
	size     int
}

// skippedEvents are the events that no request can carry. Export sends the others, then reports these: the place of
// each, never its content.
type skippedEvents struct {
	encodeErr  error
	oversize   []oversizeEvent
	encodePos  int
	encodeSeen bool
}

// encodeFailed keeps the first event that could not be encoded.
func (s *skippedEvents) encodeFailed(position int, err error) {
	if !s.encodeSeen {
		s.encodeErr, s.encodePos, s.encodeSeen = err, position, true
	}
}

// tooBig keeps an event over the limit of a message.
func (s *skippedEvents) tooBig(position, size int) {
	s.oversize = append(s.oversize, oversizeEvent{position: position, size: size})
}

// err is the error that names the skipped events, or nil.
func (s *skippedEvents) err() error {
	var failures []error

	if s.encodeSeen {
		failures = append(failures, fmt.Errorf(
			"marshal SQS event: event %d of the flush cannot be encoded, the other events were sent: %w",
			s.encodePos, s.encodeErr,
		))
	}

	if len(s.oversize) > 0 {
		failures = append(failures, fmt.Errorf(
			"%w: %d events are over the %d bytes of a message, the first is event %d of the flush with %d bytes; "+
				"the other events were sent",
			errMessageRefused, len(s.oversize), maxBytes, s.oversize[0].position, s.oversize[0].size,
		))
	}

	return errors.Join(failures...)
}

// IsBulk returns false: this exporter sends each event on its own as a SQS message, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
}

// sendBatch sends the entries in one call and sends the ones that SQS refused again, up to maxBatchAttempts calls.
func (f *Exporter) sendBatch(
	ctx context.Context,
	entries []types.SendMessageBatchRequestEntry,
) error {
	pending := entries

	for attempt := 1; ; attempt++ {
		out, err := f.sqsService.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
			QueueUrl: aws.String(f.QueueURL),
			Entries:  pending,
		})
		if err != nil {
			return fmt.Errorf("send SQS message: %w", err)
		}

		if len(out.Failed) == 0 {
			return nil
		}

		retry := make([]types.SendMessageBatchRequestEntry, 0, len(out.Failed))

		for _, failed := range out.Failed {
			if failed.SenderFault {
				return fmt.Errorf(
					"%w: %s: %s",
					errMessageRefused,
					aws.ToString(failed.Code),
					aws.ToString(failed.Message),
				)
			}

			index := slices.IndexFunc(pending, func(entry types.SendMessageBatchRequestEntry) bool {
				return aws.ToString(entry.Id) == aws.ToString(failed.Id)
			})
			if index < 0 {
				return fmt.Errorf(
					"%w: SQS refused an entry that was not sent: %s",
					errMessageRefused,
					aws.ToString(failed.Id),
				)
			}

			retry = append(retry, pending[index])
		}

		if attempt >= maxBatchAttempts {
			return fmt.Errorf(
				"%w: %d messages failed after %d attempts",
				errMessageRefused,
				len(retry),
				attempt,
			)
		}

		pending = retry

		waitErr := ctxwait.Sleep(ctx, f.backoff(attempt))
		if waitErr != nil {
			return fmt.Errorf("%w: %d messages failed, retry interrupted: %w", errMessageRefused, len(retry), waitErr)
		}
	}
}

// backoff is the pause after the given number of tries (1 is the first).
func (f *Exporter) backoff(attempt int) time.Duration {
	base, ceiling := f.BaseBackoff, f.MaxBackoff
	if base <= 0 {
		base = defaultBaseBackoff
	}

	if ceiling <= 0 {
		ceiling = defaultMaxBackoff
	}

	return poller.Backoff{Base: base, Max: max(base, ceiling), Floor: backoffFloor, Rand: jitter.Fraction}.Wait(attempt)
}

// initialize loads the configuration when none was given and builds the SQS service; it is retried by the next call
// until it has succeeded.
func (f *Exporter) initialize(ctx context.Context) error {
	f.initMu.Lock()
	defer f.initMu.Unlock()

	if f.initDone {
		return nil
	}

	if f.AwsConfig == nil {
		cfg, err := loadDefaultConfig(ctx)
		if err != nil {
			return fmt.Errorf("impossible to init SQS exporter: %w", err)
		}

		f.AwsConfig = &cfg
	}

	if f.sqsService == nil {
		f.sqsService = sqs.NewFromConfig(awsbody.Config(f.AwsConfig), f.SQSClientOptions...)
	}

	f.emitterAttrs = map[string]types.MessageAttributeValue{
		"emitter": {
			DataType:    aws.String("String"),
			StringValue: aws.String("GO Feature Flag"),
		},
	}
	f.initDone = true

	return nil
}

// loadDefaultConfig loads the configuration of the default AWS chain; it is only reached by an exporter that is used
// as a library and has no AwsConfig.
func loadDefaultConfig(ctx context.Context) (aws.Config, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load the default AWS configuration: %w", err)
	}

	return cfg, nil
}
