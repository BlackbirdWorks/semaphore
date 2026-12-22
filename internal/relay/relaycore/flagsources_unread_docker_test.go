//go:build docker

package relaycore_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testcontainerredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// gate is a TCP forwarder to a store that can be shut: while it is down every connection is closed at once, as for a
// store that is not there yet.
type gate struct {
	listener net.Listener
	target   string
	up       atomic.Bool
	wg       sync.WaitGroup
}

// unreadStatus is the flag data status once the first pass of every source ended.
func unreadStatus(t *testing.T, harness *rig) flagdata.Status {
	t.Helper()

	harness.settle(t)
	harness.refresh(t)

	require.NotEmpty(t, harness.core.Status().FlagSources.Data.Incomplete, "a source that could not be listed is told")

	return harness.core.Status().FlagSources.Data
}

// dumpUnreadRun tells, for a failed run, what the relay logged and what the test saw: every log line in order, the
// full flag data status, and what settle and refresh found.
func dumpUnreadRun(t *testing.T, harness *rig, logs *slogutil.ObservedLogs) {
	t.Helper()

	status, err := jsonkit.Marshal(harness.core.Status().FlagSources.Data)
	if err != nil {
		status = []byte(err.Error())
	}

	t.Logf("relay log lines of the run, in order:\n%s", logs.Dump())
	t.Logf("flag data status: %s", status)
	t.Logf("what settle and refresh found:\n%s", harness.observed())
}

// A bucket that does not exist (the first read fails) keeps the relay not ready, and names the source as a problem;
// when the bucket and its objects appear, the next poll reads them: the relay is ready and serves the flag set.
func TestE2E_FlagSourceS3FirstReadFailsThenReads(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := gopherstack.UniqueName(t, "late")

	opts := secretOptions(map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey})
	deps, harness := newDeps(t, opts)

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	deps.Logger = logger

	doc := s3Doc(srv, bucket, "", quietTail("    - {connection: src, prefix: flagsets/}\n", ""))

	harness.start(t, parse(t, doc, opts), deps)

	t.Cleanup(func() {
		if t.Failed() {
			dumpUnreadRun(t, harness, logs)
		}
	})

	status := unreadStatus(t, harness)
	assert.False(t, status.Ready, "a source whose first read failed keeps the relay not ready")
	assert.Empty(t, status.Waiting, "the source has reported: it failed, it is not waited for")
	require.NotEmpty(t, status.Incomplete)
	assert.Contains(t, status.Incomplete[0].Source, "src")
	assert.NotContains(t, status.Incomplete[0].Detail, gopherstack.SecretKey)

	// the bucket appears, with the flag set
	_, err := srv.S3Client(t).CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
	srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

	harness.poll(t)
	harness.awaitFirstPull(t)

	status = harness.core.Status().FlagSources.Data
	assert.True(t, status.Ready)
	assert.Empty(t, status.Incomplete)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)
}

// An empty bucket lists fine: it was read, the relay is ready with zero flag sets (an operator may start the relay
// before the first file is uploaded).
func TestE2E_FlagSourceS3EmptyBucketIsRead(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "empty")

	opts := secretOptions(map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey})
	deps, harness := newDeps(t, opts)

	doc := s3Doc(srv, bucket, "", quietTail("    - {connection: src, prefix: flagsets/}\n", ""))

	harness.start(t, parse(t, doc, opts), deps)

	harness.settle(t)

	harness.refresh(t)
	require.True(t, harness.core.Status().FlagSources.Data.Ready, "every source reported once")
	assert.Empty(t, harness.core.Status().FlagSources.Data.Incomplete)
}

// A bucket that never appears ends the start at the start timeout: Run returns the start error that names the source
// and never a secret.
func TestE2E_FlagSourceS3NeverReadFailsTheStart(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := gopherstack.UniqueName(t, "never")

	opts := secretOptions(map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey})
	deps, harness := newDeps(t, opts)

	doc := strings.Replace(
		s3Doc(srv, bucket, "", quietTail("    - {connection: src, prefix: flagsets/}\n", "")),
		"version: 2\n", "version: 2\nstartTimeout: 3s\n", 1,
	)

	harness.start(t, parse(t, doc, opts), deps)

	runErr := awaitStartFailure(t, harness)

	assert.Contains(t, runErr.Error(), "src")
	assert.NotContains(t, runErr.Error(), gopherstack.SecretKey)
	assert.False(t, harness.core.Status().FlagSources.Data.Ready)
}

func awaitStartFailure(t *testing.T, harness *rig) error {
	t.Helper()

	select {
	case runErr := <-harness.runDone:
		var startErr *flagdata.StartError

		require.ErrorAs(t, runErr, &startErr)

		return runErr
	case <-time.After(waitBound * 2):
		require.FailNow(t, "the start did not fail at the start timeout")
	}

	return nil
}

func newGate(t *testing.T, target string) *gate {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gat := &gate{listener: listener, target: target}

	gat.wg.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			gat.wg.Go(func() { gat.serve(t.Context(), conn) })
		}
	})

	t.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		gat.wg.Wait()
	})

	return gat
}

func (g *gate) serve(ctx context.Context, conn net.Conn) {
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }()

	if !g.up.Load() {
		return
	}

	back, err := (&net.Dialer{}).DialContext(ctx, "tcp", g.target)
	if err != nil {
		return
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = back.Close() }()

	done := make(chan struct{}, 2)

	//nolint:errcheck // best-effort proxy copy in test helper
	go func() { _, _ = io.Copy(back, conn); done <- struct{}{} }()
	//nolint:errcheck // best-effort proxy copy in test helper
	go func() { _, _ = io.Copy(conn, back); done <- struct{}{} }()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

// A Valkey that is not reachable at the start keeps the relay not ready; when it is reachable, the next poll reads it.
func TestE2E_FlagSourceValkeyUnreachableAtStart(t *testing.T) {
	t.Parallel()

	container, err := testcontainerredis.Run(t.Context(), "docker.io/valkey/valkey:8-alpine")
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.Endpoint(t.Context(), "")
	require.NoError(t, err)

	admin := redis.NewClient(&redis.Options{Addr: address, DisableIdentity: true})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = admin.Close() })

	require.NoError(t, admin.Set(t.Context(), "flags/a.yaml", flagsYAML(1), 0).Err())
	require.NoError(t, admin.Set(t.Context(), "flagsets/one.yaml", setFileOne, 0).Err())

	front := newGate(t, address)

	opts := secretOptions(nil)
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  src:\n    type: valkey\n    addresses: [\"" + front.listener.Addr().String() +
		"\"]\n" + quietTail("    - {connection: src, prefix: flagsets/}\n", "")

	harness.start(t, parse(t, doc, opts), deps)

	status := unreadStatus(t, harness)
	assert.False(t, status.Ready)
	assert.NotEmpty(t, status.Incomplete)

	front.up.Store(true)

	harness.poll(t)
	harness.awaitFirstPull(t)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)
	assert.Empty(t, harness.core.Status().FlagSources.Data.Incomplete)
}

// observed is what settle and refresh found so far, one line each.
func (r *rig) observed() string { return strings.Join(r.seen, "\n") }
