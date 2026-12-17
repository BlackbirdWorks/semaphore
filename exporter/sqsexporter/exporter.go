package sqsexporter

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/awsbody"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

var (
	errMessageRefused      = errors.New("send SQS message: refused")
	errImpossibleToInitSQS = errors.New("impossible to init SQS exporter: QueueURL is a mandatory parameter")
)

var _ exporter.Exporter = &Exporter{}

// Exporter sends evaluation events to Amazon SQS.
type Exporter struct {
	sqsService *sqs.Client
	// AwsConfig is the AWS SDK configuration object we will use to
	// upload your exported data files.
	AwsConfig *aws.Config
	// QueueURL is the URL of your SQS queue
	// (mandatory)
	QueueURL string
	// SQSClientOptions is a list of functional options to configure the SQS client (for example its tracer
	// provider).
	SQSClientOptions []func(*sqs.Options)
	// initMu guards the initialisation, which is retried by the next call until it has succeeded.
	initMu   sync.Mutex
	initDone bool
}

const (
	// maxEntriesPerBatch and maxBytesPerBatch are the limits of one SendMessageBatch call of SQS.
	maxEntriesPerBatch = 10
	maxBytesPerBatch   = 256 * 1024
	// maxBatchAttempts is the number of times the entries of one call that SQS refused are sent again, as long as the
	// refusal is no fault of the sender.
	maxBatchAttempts = 3
)

// emitterAttrs is the attribute that every message carries; it is never written to, so the messages share it.
var emitterAttrs = map[string]types.MessageAttributeValue{
	"emitter": {
		DataType:    aws.String("String"),
		StringValue: aws.String("GO Feature Flag"),
	},
}

// attributesSize is the size that the attributes of a message count for in the limit of a call: names, types and
// values.
func attributesSize() int {
	size := 0

	for name, value := range emitterAttrs {
		size += len(name) + len(aws.ToString(value.DataType)) + len(aws.ToString(value.StringValue))
	}

	return size
}

// Export sends the events as SQS messages, up to 10 messages and 256 KiB to a call. An Export cannot report a partial
// success: when it returns an error the caller sends the whole batch again. So the entries that SQS refuses for a
// reason that is not theirs are sent again here (alone), and the ones that succeeded are not sent again by this call.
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
	attrSize := attributesSize()

	for _, event := range events {
		messageBody, err := jsonv2.Marshal(event, jsonkit.Wire())
		if err != nil {
			return fmt.Errorf("marshal SQS event: %w", err)
		}

		messageSize := len(messageBody) + attrSize
		if len(entries) > 0 && (len(entries) >= maxEntriesPerBatch || size+messageSize > maxBytesPerBatch) {
			sendErr := f.sendBatch(ctx, entries)
			if sendErr != nil {
				return sendErr
			}

			entries, size = entries[:0], 0
		}

		entries = append(entries, types.SendMessageBatchRequestEntry{
			Id:                aws.String(strconv.Itoa(len(entries))),
			MessageBody:       aws.String(string(messageBody)),
			MessageAttributes: emitterAttrs,
		})
		size += messageSize
	}

	if len(entries) == 0 {
		return nil
	}

	return f.sendBatch(ctx, entries)
}

// sendBatch sends the entries in one call and sends the ones that SQS refused again, up to maxBatchAttempts calls.
func (f *Exporter) sendBatch(ctx context.Context, entries []types.SendMessageBatchRequestEntry) error {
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
				return fmt.Errorf("%w: %s: %s", errMessageRefused, aws.ToString(failed.Code), aws.ToString(failed.Message))
			}

			index := slices.IndexFunc(pending, func(entry types.SendMessageBatchRequestEntry) bool {
				return aws.ToString(entry.Id) == aws.ToString(failed.Id)
			})
			if index < 0 {
				return fmt.Errorf("%w: SQS refused an entry that was not sent: %s", errMessageRefused, aws.ToString(failed.Id))
			}

			retry = append(retry, pending[index])
		}

		if attempt >= maxBatchAttempts {
			return fmt.Errorf("%w: %d messages failed after %d attempts", errMessageRefused, len(retry), attempt)
		}

		pending = retry
	}
}

// IsBulk returns false: this exporter sends each event on its own as a SQS message, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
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
