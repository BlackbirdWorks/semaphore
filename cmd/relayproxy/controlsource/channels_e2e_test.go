//go:build docker

package controlsource_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/controlsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	chStable   = "stable"
	chCanary   = "canary"
	chKeyStab  = "manifests/stable.yaml"
	chKeyCan   = "manifests/canary.yaml"
	chAPIKey   = "key-channels"
	chFlagsObj = "flags-a"
)

// channelPlane is a bucket with a publisher per channel: the way a control plane writes channels.
type channelPlane struct {
	t      *testing.T
	srv    *gopherstack.Server
	stable *s3publish.Publisher
	canary *s3publish.Publisher
	bucket string
}

func newChannelPlane(t *testing.T) *channelPlane {
	t.Helper()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "channels")
	client := srv.S3Client(t)

	newPub := func(channel string) *s3publish.Publisher {
		pub, err := s3publish.New(client, &s3publish.Config{Bucket: bucket, Channel: channel, Connection: e2eConn})
		require.NoError(t, err)

		return pub
	}

	return &channelPlane{t: t, srv: srv, bucket: bucket, stable: newPub(chStable), canary: newPub(chCanary)}
}

// objects is the content of one generation: the flag has the value, one flag set serves it for chAPIKey.
func (p *channelPlane) objects(value int) []s3publish.Object {
	p.t.Helper()

	sets, err := controlplane.MarshalFlagSet(&controlplane.FlagSetDocument{FlagSets: []controlplane.FlagSet{
		{Name: setOne, Sources: []string{chFlagsObj}, APIKeys: []string{chAPIKey}},
	}})
	require.NoError(p.t, err)

	return []s3publish.Object{
		{
			Name:   chFlagsObj,
			Kind:   controlplane.KindFlags,
			Format: controlplane.FormatYAML,
			Body:   flagsYAML(value, e2eFlag),
		},
		{Name: "sets", Kind: controlplane.KindFlagSets, Format: controlplane.FormatYAML, Body: sets},
	}
}

func (p *channelPlane) publish(pub *s3publish.Publisher, value int) *s3publish.Result {
	p.t.Helper()

	res, err := pub.Publish(p.t.Context(), s3publish.Request{Objects: p.objects(value)})
	require.NoError(p.t, err)
	require.True(p.t, res.Written)

	return res
}

// channelReplica is a replica group member: a reader that expects one channel at one manifest key, the source and
// the engine behind it.
type channelReplica struct {
	reader *manifestreader.Reader
	sched  *tickScheduler
	holder *flagruntime.Holder
	eval   *flagruntime.Evaluator
	rounds chan flagruntime.RoundResult
}

func startChannelReplica(t *testing.T, plane *channelPlane, channel, key string) *channelReplica {
	t.Helper()

	fac := connection.New()
	require.NoError(t, fac.Set(e2eConn, &connection.S3Spec{
		Endpoint: plane.srv.Endpoint, Region: gopherstack.Region, Bucket: plane.bucket, PathStyle: true,
		Credentials: connection.Credentials{
			Type: connection.CredentialsStatic, AccessKeyID: connection.NewSecret(gopherstack.AccessKey),
			SecretAccessKey: connection.NewSecret(gopherstack.SecretKey),
		},
	}))

	rep := &channelReplica{
		sched:  &tickScheduler{entered: make(chan struct{}, 16), release: make(chan struct{})},
		holder: flagruntime.NewHolder(),
		rounds: make(chan flagruntime.RoundResult, 64),
	}

	reader, err := manifestreader.New(
		manifestreader.NewS3Store(fac, e2eConn, plane.bucket),
		&manifestreader.Config{
			ManifestKey: key, Connection: e2eConn, Channel: channel, DisableJitter: true,
			FetchConcurrency: 1, DisableFetchSpread: true,
		},
		manifestreader.WithScheduler(rep.sched), manifestreader.WithJitter(func() float64 { return 0 }))
	require.NoError(t, err)

	rep.reader = reader

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	engine := flagruntime.NewEngine(nil, svc, rep.holder, flagruntime.WithHooks(flagruntime.Hooks{
		AfterRound: func(res flagruntime.RoundResult) { rep.rounds <- res },
	}))
	source := controlsource.New(reader, engine, rep.holder, nil)
	rep.eval = flagruntime.NewEvaluator(svc, nil)

	ctx, cancel := context.WithCancel(t.Context())

	var wg sync.WaitGroup

	wg.Go(func() { assert.NoError(t, reader.Run(ctx)) })
	wg.Go(func() { engine.Run(ctx) })
	wg.Go(func() { source.Run(ctx) })

	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	rep.settle(t)

	return rep
}

// settle waits until the reader ended a round and waits for its next tick.
func (r *channelReplica) settle(t *testing.T) {
	t.Helper()

	select {
	case <-r.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(t, "the reader did not end its round")
	}
}

// poll ticks the reader once and waits for its round to end.
func (r *channelReplica) poll(t *testing.T) {
	t.Helper()

	select {
	case r.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(t, "the reader is not waiting for a tick")
	}

	r.settle(t)
}

// applied waits for the engine to end the round of the snapshot of the last poll.
func (r *channelReplica) applied(t *testing.T) flagruntime.RoundResult {
	t.Helper()

	select {
	case res := <-r.rounds:
		require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)

		return res
	case <-time.After(waitBound):
		require.FailNow(t, "the engine ended no round")
	}

	return flagruntime.RoundResult{}
}

// served is the value the replica serves for the key and the route of the key.
func (r *channelReplica) served(t *testing.T) (any, flagruntime.Route) {
	t.Helper()

	set, route := r.holder.Load().Route(chAPIKey)
	if set == nil {
		return nil, route
	}

	res, err := r.eval.RawVariation(t.Context(), set, e2eFlag, ffcontext.NewEvaluationContext("user"), nil)
	require.NoError(t, err)

	return res.Value, route
}

// A canary replica group runs a newer generation than the stable one; promote makes the stable group converge on it
// with a higher generation of its own; a manifest of another channel under the key of a group is rejected whole.
func TestE2E_ChannelsCanaryThenPromote(t *testing.T) {
	t.Parallel()

	plane := newChannelPlane(t)
	plane.publish(plane.stable, 1)
	plane.publish(plane.canary, 1)

	stable := startChannelReplica(t, plane, chStable, chKeyStab)
	canary := startChannelReplica(t, plane, chCanary, chKeyCan)

	assert.Equal(t, uint64(1), stable.applied(t).Generation)
	assert.Equal(t, uint64(1), canary.applied(t).Generation)

	// 1. two newer generations on canary: only the canary group serves them
	plane.publish(plane.canary, 2)
	third := plane.publish(plane.canary, 3)
	require.Equal(t, uint64(3), third.Generation)

	canary.poll(t)
	assert.Equal(t, uint64(3), canary.applied(t).Generation)

	value, route := canary.served(t)
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 3, value)

	stable.poll(t)

	status := stable.reader.Status().Manifest
	assert.Equal(t, uint64(1), status.Generation, "the stable group did not move")
	assert.Equal(t, chStable, status.Channel)

	value, _ = stable.served(t)
	assert.EqualValues(t, 1, value)

	// 2. promote: stable gets generation 2 (its own plus one, not the 3 of canary) with the content of canary
	res, err := plane.stable.Promote(t.Context(), s3publish.PromoteRequest{From: chCanary})
	require.NoError(t, err)
	assert.True(t, res.Written)
	assert.Equal(t, uint64(2), res.Generation)
	assert.Equal(t, uint64(3), res.SourceGeneration)

	stable.poll(t)
	assert.Equal(t, uint64(2), stable.applied(t).Generation)

	value, route = stable.served(t)
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 3, value, "the stable group converged on the canary content")

	// 3. a second promote has nothing to write and the replicas do not move
	res, err = plane.stable.Promote(t.Context(), s3publish.PromoteRequest{From: chCanary})
	require.NoError(t, err)
	assert.False(t, res.Changed)
	assert.Equal(t, uint64(2), res.Generation)

	stable.poll(t)
	assert.Equal(t, uint64(2), stable.reader.Status().Manifest.Generation, "the stable group did not move")

	value, _ = stable.served(t)
	assert.EqualValues(t, 3, value)

	// 4. history is per channel
	assert.Equal(t, plane.srv.GetObject(t, plane.bucket, chKeyStab),
		plane.srv.GetObject(t, plane.bucket, "manifests/history/stable/2.yaml"))
	assert.NotEmpty(t, plane.srv.GetObject(t, plane.bucket, "manifests/history/canary/3.yaml"))
}

// A group configured for a channel rejects a manifest of another channel as a whole: the last known good content is
// kept and the status says why. A group that never held content stays empty.
func TestE2E_ChannelMismatchKeepsLastKnownGood(t *testing.T) {
	t.Parallel()

	plane := newChannelPlane(t)
	plane.publish(plane.stable, 1)
	plane.publish(plane.canary, 7)

	stable := startChannelReplica(t, plane, chStable, chKeyStab)
	assert.Equal(t, uint64(1), stable.applied(t).Generation)

	// the manifest of canary is copied over the key of stable behind the back of the publisher
	canaryBody := plane.srv.GetObject(t, plane.bucket, chKeyCan)
	plane.srv.PutObject(t, plane.bucket, chKeyStab, canaryBody)

	stable.poll(t)

	status := stable.reader.Status().Manifest
	assert.Equal(t, manifestreader.OutcomeChannelMismatch, status.Outcome)
	assert.Equal(t, "channel", status.Reason)
	assert.Equal(t, uint64(1), status.Generation, "the held manifest is the last known good")
	assert.Equal(t, chStable, status.Channel)

	value, route := stable.served(t)
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, value, "the last known good content is still served")

	// a cold group for stable that is pointed at the canary key holds nothing
	cold := startChannelReplica(t, plane, chStable, chKeyCan)

	coldStatus := cold.reader.Status().Manifest
	assert.Equal(t, manifestreader.OutcomeChannelMismatch, coldStatus.Outcome)
	assert.Zero(t, coldStatus.Generation)

	_, route = cold.served(t)
	assert.NotEqual(t, flagruntime.RouteFlagSet, route)

	// the publisher refuses to write stable over a key that holds another channel
	_, err := plane.stable.Publish(t.Context(), s3publish.Request{Objects: plane.objects(9)})
	require.ErrorIs(t, err, s3publish.ErrChannelMismatch)

	_, err = plane.stable.Promote(t.Context(), s3publish.PromoteRequest{From: chCanary})
	require.ErrorIs(t, err, s3publish.ErrChannelMismatch)
}
