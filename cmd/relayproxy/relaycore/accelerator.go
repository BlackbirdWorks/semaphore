package relaycore

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
)

// pathMetrics is the setting that a metric that can not be registered is reported against.
const pathMetrics = "observability.metrics"

// assembleAccelerator builds the event accelerator of the manifest reader when the file asks for it: it reads the queue
// of an sqs connection (the connection is built once, by the factory, like every other), and asks the reader to poll
// when an S3 notification names the manifest. Without the setting it builds nothing and no request is ever made. The
// file is validated before: the connections it names exist and have the types it needs.
func (c *Core) assembleAccelerator(ctx context.Context, cfg *bootstrap.Config, deps *Deps) error {
	accel := cfg.ControlPlane.Manifest.Accelerator
	if accel == nil || cfg.FlagSets != nil {
		return nil
	}

	const path = "controlPlane.manifest.eventAccelerator"

	queueConn, ok := cfg.Connections[accel.Connection]
	if !ok || queueConn.SQS == nil {
		return &BuildError{Path: path + ".connection", Err: ErrUnknownConnection}
	}

	planeConn := cfg.Connections[cfg.ControlPlane.Connection]
	if planeConn.S3 == nil {
		return &BuildError{Path: path, Err: ErrAcceleratorNeedsS3}
	}

	awsCfg, err := c.factory.AWSConfig(ctx, accel.Connection)
	if err != nil {
		return &BuildError{Path: path + ".connection", Err: err}
	}

	accelCfg := &eventaccel.Config{
		Queue:  eventaccel.NewSQSQueue(sqs.NewFromConfig(awsCfg), queueConn.SQS.QueueURL),
		Poller: c.reader, Logger: c.log, Jitter: c.jitter,
		Bucket: planeConn.S3.Bucket, Key: cfg.ControlPlane.Manifest.Key,
	}

	if accel.MinInterval != nil {
		accelCfg.MinInterval = time.Duration(*accel.MinInterval)
	}

	if deps.TuneAccelerator != nil {
		deps.TuneAccelerator(accelCfg)
	}

	c.accel, err = eventaccel.New(accelCfg)
	if err != nil {
		return &BuildError{Path: path, Err: err}
	}

	return nil
}

// registerAcceleratorMetrics registers the series of the accelerator, when there is one.
func (c *Core) registerAcceleratorMetrics(cfg *bootstrap.Config) error {
	if c.accel == nil {
		return nil
	}

	var err error

	c.accelMetrics, err = metric.NewEventAccelerator(c.registry, cfg.ControlPlane.Connection, c.accel.Status)
	if err != nil {
		return &BuildError{Path: pathMetrics, Err: fmt.Errorf("register the accelerator metrics: %w", err)}
	}

	return nil
}

// acceleratorStatus is the status of the accelerator, nil when there is none.
func (c *Core) acceleratorStatus() *eventaccel.Status {
	if c.accel == nil {
		return nil
	}

	status := c.accel.Status()

	return &status
}
