//go:build docker

package dynamosegment_test

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	daxConn         = "ddb"
	daxStartBound   = 2 * time.Minute
	daxEmulatorTTL  = 1500 * time.Millisecond
	daxEmulatorMeta = time.Second
	// daxStalePool bounds the lookups that meet a connection of the library that an outage closed.
	daxStalePool = 8
	// daxExpiryMargin is added to the wait for the item TTL of the emulator, for the granularity of its clock.
	daxExpiryMargin = 100 * time.Millisecond
)

// daxEmulator is an emulator with a DAX data plane, the table of the segments on it, and a provider whose lookups go
// through the DAX client of the product (connection.DAXClient, on the aws-dax-go-v2 library) while the metadata, the
// version and the writes go to the DynamoDB endpoint.
type daxEmulator struct {
	*emulatorTable

	srv   *gopherstack.Server
	fac   *connection.Factory
	clock *windowClock
	prov  *dynamosegment.Provider
}

// withoutProjection is the DAX client of the product with one change, because of the emulator: the lookups ask for
// the keys only (a ProjectionExpression), and the DAX data plane of gopherstack 1.10.2 fails such a BatchGetItem
// (https://github.com/BlackbirdWorks/gopherstack/issues/2584). The wire format, the client of the library, the cluster
// discovery, the routing and the item cache are the real ones; only the request carries no projection, so the items
// come back whole. Drop this wrapper when that issue is fixed.
type withoutProjection struct{ dynamosegment.Client }

func (w withoutProjection) BatchGetItem(
	ctx context.Context, in *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	whole := *in
	whole.RequestItems = maps.Clone(in.RequestItems)

	for table, keys := range whole.RequestItems {
		keys.ProjectionExpression = nil
		keys.ExpressionAttributeNames = nil
		whole.RequestItems[table] = keys
	}

	out, err := w.Client.BatchGetItem(ctx, &whole, opts...)
	if err != nil {
		return nil, fmt.Errorf("batch get item through DAX: %w", err)
	}

	return out, nil
}

// newDAXEmulator starts the emulator with an item cache of the given TTL (none for zero), makes the table through the
// DynamoDB endpoint and a provider with the segments, whose lookups are read through the DAX endpoint of the emulator.
// The clock of the provider is injected; the item cache of the emulator runs on real time.
func newDAXEmulator(
	t *testing.T, itemTTL time.Duration, segs map[string]dynamosegment.SegmentOptions, missing dynamosegment.MissingKey,
) *daxEmulator {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), daxStartBound)
	defer cancel()

	srv, err := gopherstack.StartDAX(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Terminate() })

	if itemTTL > 0 {
		require.NoError(t, srv.EnableDAXItemCache(ctx, itemTTL))
	}

	tbl := newEmulatorTableOn(t, srv)

	common := connection.Common{
		Endpoint: srv.Endpoint,
		Region:   gopherstack.Region,
		Credentials: connection.Credentials{
			Type:            connection.CredentialsStatic,
			AccessKeyID:     connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}

	fac := connection.New()
	require.NoError(t, fac.Set(daxConn, &connection.AWSSpec{
		Type: connection.KindDynamoDB, Common: common, DAXEndpoint: "dax://" + srv.DAXEndpoint,
	}))
	t.Cleanup(func() { _ = fac.Replace(map[string]connection.Spec{}) }) // stops the background work of the DAX client

	cluster, err := fac.DAX(ctx, daxConn)
	require.NoError(t, err)

	clock := &windowClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}

	prov, err := dynamosegment.New(tbl.client, &dynamosegment.Options{
		Table: tbl.name, Segments: segs, Now: clock.Now, LookupTimeout: 10 * time.Second,
		Accelerated: withoutProjection{cluster}, MissingKey: missing,
		AcceleratedItemTTL: itemTTL, MetaInterval: daxEmulatorMeta,
	})
	require.NoError(t, err)

	return &daxEmulator{emulatorTable: tbl, srv: srv, fac: fac, clock: clock, prov: prov}
}

// putMemberOf writes the member item of the keys layout of any segment.
func (d *daxEmulator) putMemberOf(t *testing.T, segName, id string) {
	t.Helper()

	partition, err := dynamoproto.MemberPK(segName, id)
	require.NoError(t, err)

	_, err = d.client.PutItem(t.Context(), &dynamodb.PutItemInput{
		TableName: aws.String(d.name), Item: itemKey(partition, dynamoproto.SKMember),
	})
	require.NoError(t, err)
}

// ask looks the id up in each segment, in one call.
func (d *daxEmulator) ask(t *testing.T, id string, names ...string) []segment.State {
	t.Helper()

	lookups := make([]segment.Lookup, len(names))
	for i, name := range names {
		lookups[i] = segment.Lookup{Segment: name, ID: id}
	}

	require.NoError(t, d.prov.Contains(t.Context(), lookups))

	return states(lookups)
}

// settle reads the metadata and moves the clock of the provider past every consistent window that this opened.
func (d *daxEmulator) settle(t *testing.T) {
	t.Helper()

	require.NoError(t, d.prov.RefreshMeta(t.Context()))
	d.clock.advance(dynamosegment.AcceleratedWindow(daxEmulatorMeta, daxEmulatorTTL))
}

// viaDAX returns the requests sent to the DAX endpoint and the lookups that bypassed it since the start.
func (d *daxEmulator) viaDAX() (uint64, uint64) {
	status := d.prov.AcceleratorStatus()

	return status.Requests, status.Bypassed
}

func TestEmulatorDAX_Lookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		layout  dynamosegment.Layout
		missing dynamosegment.MissingKey
		seed    func(t *testing.T, d *daxEmulator)
		want    []segment.State
	}{
		{
			name: "keys: a member and a non member", layout: dynamosegment.LayoutKeys,
			seed: func(t *testing.T, d *daxEmulator) {
				t.Helper()
				d.putMember(t, memAlice)
			},
			want: []segment.State{segment.Member, segment.NotMember},
		},
		{
			name: "set: a member and a non member", layout: dynamosegment.LayoutSet,
			seed: func(t *testing.T, d *daxEmulator) {
				t.Helper()
				d.addToSet(t, memAlice, "carol")
			},
			want: []segment.State{segment.Member, segment.NotMember},
		},
		{
			name: "set: no item, the missing key is not a member", layout: dynamosegment.LayoutSet,
			missing: dynamosegment.MissingNotMember, seed: func(*testing.T, *daxEmulator) {},
			want: []segment.State{segment.NotMember, segment.NotMember},
		},
		{
			name: "set: no item, the missing key is unknown", layout: dynamosegment.LayoutSet,
			missing: dynamosegment.MissingUnknown, seed: func(*testing.T, *daxEmulator) {},
			want: []segment.State{segment.Unknown, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newDAXEmulator(
				t,
				0,
				map[string]dynamosegment.SegmentOptions{segVIP: {Layout: tt.layout}},
				tt.missing,
			)
			tt.seed(t, env)

			lookups := []segment.Lookup{look(memAlice), look(memBob)}

			require.NoError(t, env.prov.Contains(t.Context(), lookups))
			assert.Equal(t, tt.want, states(lookups))

			requests, bypassed := env.viaDAX()
			assert.Equal(t, segment.AcceleratorOK, env.prov.AcceleratorStatus().State)
			assert.Equal(t, uint64(1), requests, "one BatchGetItem through the DAX endpoint, none to the table")
			assert.Zero(t, bypassed)
		})
	}
}

// One call that asks two segments: the one whose version changed lately (inside its consistent window) is read from
// the table, the other through the DAX endpoint, in the same call.
func TestEmulatorDAX_MixedCall(t *testing.T) {
	t.Parallel()

	env := newDAXEmulator(t, daxEmulatorTTL, map[string]dynamosegment.SegmentOptions{
		segVIP:  {MetaVersion: true},
		segHand: {},
	}, "")
	env.putMember(t, memAlice)
	env.putMemberOf(t, segHand, memBob)
	env.raiseVersion(t, 1_796_000_000_001)
	env.settle(t) // the first version is seen and its window has ended: both segments are read through DAX

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, env.ask(t, memAlice, segVIP, segHand))

	requests, bypassed := env.viaDAX()
	assert.Equal(t, uint64(1), requests, "one request for both segments")
	assert.Zero(t, bypassed)

	env.raiseVersion(t, 1_796_000_000_002)
	require.NoError(t, env.prov.RefreshMeta(t.Context())) // the new version opens the window of segVIP

	assert.Equal(t, []segment.State{segment.NotMember, segment.Member}, env.ask(t, memBob, segVIP, segHand))

	requests, bypassed = env.viaDAX()
	assert.Equal(t, uint64(2), requests, "the segment out of its window went through DAX")
	assert.Equal(t, uint64(1), bypassed, "the segment in its window read the table")
}

// A cluster that is down: the lookups sent to it are Unknown (the table is not read in its place), the state of the
// accelerator is failing with the class of the failure, and the lookups work again when the cluster answers.
func TestEmulatorDAX_ClusterDownAndRecovery(t *testing.T) {
	t.Parallel()

	env := newDAXEmulator(t, 0, keysOnly(segHand), "")
	env.putMemberOf(t, segHand, memAlice)

	assert.Equal(t, []segment.State{segment.Member}, env.ask(t, memAlice, segHand))
	assert.Equal(t, segment.AcceleratorOK, env.prov.AcceleratorStatus().State)

	env.srv.StopDAX()

	lookups := []segment.Lookup{{Segment: segHand, ID: memAlice}}
	err := env.prov.Contains(t.Context(), lookups)

	require.Error(t, err, "the cluster does not answer")
	assert.Equal(
		t,
		[]segment.State{segment.Unknown},
		states(lookups),
		"no fallback to the table, which holds the member",
	)

	// The library reports a connection that the cluster closed as an API error of code Unknown ("EOF"), which the
	// provider counts with the errors the cluster answered (class server), not with an unreachable cluster. The class
	// is not pinned here: the state and the count are.
	status := env.prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorFailing, status.State)
	assert.NotEmpty(t, status.LastFailure)
	assert.Equal(t, uint64(1), sumOf(status.Failures))

	require.NoError(t, env.srv.StartDAXAgain(t.Context()))

	// The library keeps pooled connections and finds one that the outage closed only when it uses it, and it does not
	// retry that error: a lookup meets at most one such connection for each one in the pool (the library opens a
	// handful), and each of those answers Unknown, never a wrong state. The bound is the pool, not time.
	var recovered []segment.State

	for range daxStalePool {
		again := []segment.Lookup{{Segment: segHand, ID: memAlice}}
		if env.prov.Contains(t.Context(), again) == nil {
			recovered = states(again)

			break
		}

		assert.Equal(t, []segment.State{segment.Unknown}, states(again), "a connection of the outage: no state")
	}

	assert.Equal(t, []segment.State{segment.Member}, recovered, "the cluster answers again")
	assert.Equal(t, segment.AcceleratorOK, env.prov.AcceleratorStatus().State)
}

// The case the design exists for, with the item cache of the emulator on. DAX holds the absence of an id; the writer
// adds it and raises the version. A segment with a version signal answers the new membership at once (its lookups read
// the table for one window); a segment with no signal answers with the cached absence until the item TTL (the
// documented limit); after the window the segment with the signal is back on DAX and gets the fresh item, because the
// window is longer than the item TTL.
//
// The item cache of the emulator runs on real time, and the emulator has no way to advance or flush it: the test waits
// once for the item TTL to pass (daxEmulatorTTL, minus the time that went by since the item was cached). The clock of
// the provider, and with it the window, is injected.
func TestEmulatorDAX_ItemCacheAndTheWindow(t *testing.T) {
	t.Parallel()

	env := newDAXEmulator(t, daxEmulatorTTL, map[string]dynamosegment.SegmentOptions{
		segVIP:  {MetaVersion: true},
		segHand: {},
	}, "")
	env.raiseVersion(t, 1_796_000_000_001)
	env.settle(t)

	// the cluster caches the absence of alice in both segments
	assert.Equal(t, []segment.State{segment.NotMember, segment.NotMember}, env.ask(t, memAlice, segVIP, segHand))

	cached := time.Now()

	// the writer: the member items first, then the version
	env.putMember(t, memAlice)
	env.putMemberOf(t, segHand, memAlice)
	env.raiseVersion(t, 1_796_000_000_002)
	require.NoError(t, env.prov.RefreshMeta(t.Context()))

	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, env.ask(t, memAlice, segVIP, segHand),
		"the segment with a version reads the table in its window; the segment with none still has the cached absence")
	assert.Less(t, time.Since(cached), daxEmulatorTTL, "the premise: the cached entries have not expired yet")

	// the window of segVIP ends on the clock of the provider; the entries of the cluster end with real time
	env.clock.advance(dynamosegment.AcceleratedWindow(daxEmulatorMeta, daxEmulatorTTL))

	require.NoError(t, ctxwait.Sleep(t.Context(), daxEmulatorTTL-time.Since(cached)+daxExpiryMargin))

	requestsBefore, _ := env.viaDAX()

	assert.Equal(t, []segment.State{segment.Member, segment.Member}, env.ask(t, memAlice, segVIP, segHand),
		"after the window both are read through DAX, and the cached absence has expired")

	requestsAfter, _ := env.viaDAX()
	assert.Equal(t, requestsBefore+1, requestsAfter, "through DAX, not the table")
}

// sumOf adds the counts of a map.
func sumOf(counts map[string]uint64) uint64 {
	var total uint64
	for _, n := range counts {
		total += n
	}

	return total
}
