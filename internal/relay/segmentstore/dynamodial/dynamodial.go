// Package dynamodial is the DynamoDB adapter of the segment store port: the [segmentstore.Kind] of the connections of
// type dynamodb. The segments live in the table of the connection, next to the flags, under their own partition keys.
// It builds no client: the connection factory owns the DynamoDB client of each connection (with its credentials, its
// retry rule, its limit of requests and its OpenTelemetry client spans), so the flag source and the segments of one
// connection use one client.
package dynamodial

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

// Provider gives the DynamoDB client of a named connection. The connection factory (internal/connection) implements
// it.
// DAX gives the client of the DAX cluster of the connection (asked only for a connection that sets daxEndpoint). Its
// type is a parameter of the provider, so that the factory can return its own concrete type.
type Provider[C dynamosegment.Client] interface {
	DynamoDB(ctx context.Context, name string) (*dynamodb.Client, error)
	DAX(ctx context.Context, name string) (C, error)
}

// Kind is the [segmentstore.Kind] of the connections of type dynamodb.
type Kind[C dynamosegment.Client] struct {
	clients Provider[C]
}

var _ segmentstore.Kind = Kind[*dynamodb.Client]{}

// New returns the Kind of the dynamodb connections, with the clients of the factory: the line that registers it in
// the relay.
func New[C dynamosegment.Client](clients Provider[C]) Kind[C] { return Kind[C]{clients: clients} }

// Type implements [segmentstore.Kind].
func (Kind[C]) Type() string { return bootstrap.TypeDynamoDB }

// Capabilities implements [segmentstore.Kind].
func (Kind[C]) Capabilities() segment.StoreCapabilities { return dynamosegment.Capabilities() }

// Plan implements [segmentstore.Kind]: the dialer takes the client of the connection from the factory. The client is
// made without a connection to the service, so the dial cannot fail for an outage; the relay runs the Init of the
// provider once the connection is up (off the request path): it warms the client and reports a missing table or a
// denied read once.
func (k Kind[C]) Plan(conn *bootstrap.Connection, env *segmentstore.Env) segmentstore.Plan {
	cfg := conn.Cloud.DynamoDB()
	if cfg == nil || k.clients == nil {
		return segmentstore.Plan{}
	}

	handle := &handle{
		table:       cfg.Table,
		consistent:  cfg.ConsistentRead,
		lookup:      dialkit.LookupTimeout(cfg.LookupTimeout),
		accelerated: cfg.DAXEndpoint != "",
		itemTTL:     bootstrap.DefaultDAXItemTTL,
	}
	if cfg.DAXItemTTL != nil {
		handle.itemTTL = time.Duration(*cfg.DAXItemTTL)
	}

	if cfg.Timeouts != nil && cfg.Timeouts.Request != nil {
		handle.timeout = time.Duration(*cfg.Timeouts.Request)
	}

	name := env.Connection

	plan := segmentstore.Plan{
		LookupBound: handle.lookup,
		Accelerator: func() segment.AcceleratorStatus { return segment.AcceleratorStatus{} },
	}

	if handle.accelerated {
		// one for the connection: its counts outlive the providers of the generations
		handle.stats = dynamosegment.NewAccelerator()
		plan.Accelerator = handle.stats.Status
		plan.MetaForUncached = true
	}

	plan.Dial = func(ctx context.Context) (segmentstore.Handle, error) {
		client, err := k.clients.DynamoDB(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("dynamodb: %w", err)
		}

		out := *handle
		out.client = client

		if handle.accelerated {
			accel, accelErr := k.clients.DAX(ctx, name)
			if accelErr != nil {
				return nil, fmt.Errorf("dynamodb: dax: %w", accelErr)
			}

			out.accel = accel
		}

		return &out, nil
	}

	return plan
}

// handle is the client of a connection, shared by every generation.
type handle struct {
	// accel is the client of the DAX cluster, nil when the connection has no daxEndpoint.
	accel dynamosegment.Client
	// stats are the counters and the state of the DAX client, shared by the providers of every generation.
	stats       *dynamosegment.Accelerator
	client      *dynamodb.Client
	table       string
	itemTTL     time.Duration
	timeout     time.Duration
	lookup      time.Duration
	accelerated bool
	consistent  bool
}

// layoutOf is the layout of a definition: the one it names, else keys for a lookup segment (one item for each member,
// read by its primary key) and set for a snapshot segment (the whole set in a few items).
func layoutOf(def *segmentruntime.BoundDefinition) dynamosegment.Layout {
	switch {
	case def.Layout != "":
		return dynamosegment.Layout(def.Layout)
	case def.Mode.Effective() == segment.ModeSnapshot:
		return dynamosegment.LayoutSet
	}

	return dynamosegment.LayoutKeys
}

// Bind implements [segmentstore.Handle].
func (h *handle) Bind(
	missing segment.MissingKey, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	segs := make(map[string]dynamosegment.SegmentOptions, len(defs))
	for i := range defs {
		// with DAX every segment that declares no version follows the metadata of its writer, with a relay cache or not:
		// its changes open the window in which the lookups bypass the cluster
		segs[defs[i].Name] = dynamosegment.SegmentOptions{
			Layout: layoutOf(&defs[i]), VersionKey: defs[i].VersionKey,
			MetaVersion: defs[i].MetaVersion || h.accelerated && defs[i].NoVersion,
		}
	}

	table := h.table
	if table == "" {
		table = dynamokey.DefaultTable
	}

	prov, err := dynamosegment.New(h.client, &dynamosegment.Options{
		Segments:           segs,
		Table:              table,
		MissingKey:         dynamosegment.MissingKey(missing),
		Timeout:            h.timeout,
		LookupTimeout:      h.lookup,
		ConsistentRead:     h.consistent,
		Accelerated:        h.accel,
		AcceleratedItemTTL: h.itemTTL,
		AcceleratorStats:   h.stats,
		MetaInterval:       segmentruntime.DefaultVersionInterval,
	})
	if err != nil {
		return nil, fmt.Errorf("dynamodb provider: %w", err)
	}

	return &segmentruntime.Binding{
		Provider: prov, Versioner: prov, Source: prov, Sizer: prov, Meta: prov, LookupLayout: segment.LayoutKeys,
	}, nil
}

// Close implements [segmentstore.Handle]: the client belongs to the connection factory, which closes it.
func (*handle) Close() error { return nil }
