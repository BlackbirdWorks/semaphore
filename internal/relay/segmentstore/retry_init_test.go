package segmentstore_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	connWaiting  = "waiting"
	connSkipping = "skipping"
)

const retryDoc = `version: 2
connections:
  waiting: {type: valkey, addresses: ["127.0.0.1:1"], startup: wait}
  skipping: {type: valkey, addresses: ["127.0.0.1:1"]}
`

var errLoading = errors.New("LOADING the dataset is being loaded in memory")

// errNoPerm is the failure of an Init whose ACL forbids a command of the start probes of a snapshot segment.
var (
	errNoPermReply = errors.New("NOPERM this user has no permissions to run the 'sscan' command")
	errNoPerm      = connectcheck.FailBecause(connectcheck.ClassPermission, errNoPermReply)
)

// scriptedProvider answers each Init with the next error of its script (nil passes).
type scriptedProvider struct {
	*segmenttest.MemorySource

	script []error
	mu     sync.Mutex
}

// scriptedHandle binds the scripted provider.
type scriptedHandle struct {
	prov *scriptedProvider
}

func (p *scriptedProvider) Capabilities() segment.Capabilities {
	return segment.Capabilities{Initializer: p}
}

func (p *scriptedProvider) Init(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	err := p.script[0]
	p.script = p.script[1:]

	return err
}

func (*scriptedHandle) Close() error { return nil }

func (h *scriptedHandle) Bind([]segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: h.prov}, nil
}

// retryStore connects one connection of retryDoc to a store whose Init follows script, and returns the Init of its
// binding and the start check of the connection.
func retryStore(t *testing.T, conn string, script []error) (func() error, *connectcheck.Target) {
	t.Helper()

	cfg, err := bootstrap.Parse(
		[]byte(retryDoc),
		nil,
		bootstrap.LoadOptions{LookupEnv: secretEnv, ReadFile: nil, AllowInlineSecrets: false, SkipRelayChecks: false},
	)
	require.NoError(t, err)

	source := segmenttest.NewMemorySource(map[string][]string{segAudience: {memberAlice}})
	handle := &scriptedHandle{prov: &scriptedProvider{MemorySource: source, script: script}}

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{
		Kinds: testKinds(t), RetryInterval: tick,
		Dialers: map[string]segmentstore.Dialer{
			conn: func(context.Context) (segmentstore.Handle, error) { return handle, nil },
		},
	})

	binding, err := conns.Bind(conn, []segmentruntime.BoundDefinition{{Name: segAudience}})
	require.NoError(t, err)

	var target *connectcheck.Target

	targets := conns.CheckTargets()
	for i := range targets {
		if targets[i].Name == conn {
			target = &targets[i]
		}
	}

	require.NotNil(t, target)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		conns.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
		assert.NoError(t, conns.Shutdown(context.Background()))
	})

	require.Eventually(t, func() bool { return stateOf(conns, conn) == stateConnected }, waitFor, tick)

	init := binding.Provider.Capabilities().Initializer
	require.NotNil(t, init)

	return func() error { return init.Init(t.Context()) }, target
}

// The start check reads the outcome of each attempt of the Init of the store, not the first one: a startup: wait
// connection whose store answers LOADING a few times and then passes ends its check with a pass. A refused login is
// final, and a connection that does not wait keeps its first outcome.
func TestConnections_CheckFollowsTheLaterAttemptsOfInit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		conn      string
		script    []error
		wantFails []bool
	}{
		{
			name: "wait: loading three times, then a pass", conn: connWaiting,
			script:    []error{errLoading, errLoading, errLoading, nil},
			wantFails: []bool{true, true, true, false},
		},
		{
			name: "wait: a refused login stays refused", conn: connWaiting,
			script:    []error{dialkit.ErrCredentials, nil},
			wantFails: []bool{true, true},
		},
		{
			name: "wait: a missing permission stays failed: waiting does not cure it", conn: connWaiting,
			script:    []error{errNoPerm, nil},
			wantFails: []bool{true, true},
		},
		{
			name: "skip: a missing permission is the first outcome", conn: connSkipping,
			script:    []error{errNoPerm, nil},
			wantFails: []bool{true, true},
		},
		{
			name: "skip: the first outcome stays", conn: connSkipping,
			script:    []error{errLoading, nil},
			wantFails: []bool{true, true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			init, target := retryStore(t, tt.conn, tt.script)

			got := make([]bool, 0, len(tt.script))

			for range tt.script {
				testhelpers.LogError(t, init()) // one attempt of the poll of the relay

				got = append(got, target.Check(t.Context()) != nil)
			}

			assert.Equal(t, tt.wantFails, got)
		})
	}
}

// A check whose bound ends after a failed attempt and before a later one reports that failure, never a pass.
func TestConnections_CheckReportsTheLastFailedInitAtTheBound(t *testing.T) {
	t.Parallel()

	init, target := retryStore(t, connWaiting, []error{errLoading})

	require.Error(t, init())
	require.Error(t, target.Check(t.Context())) // taken: the check now waits for a new attempt

	bound, stop := context.WithCancel(t.Context())
	stop()

	err := target.Check(bound)
	require.Error(t, err)
	assert.NotErrorIs(t, err, connectcheck.ErrNotUsed)
}

// A startup: wait connection whose ACL forbids a command of the start probes ends its check at once, with the class
// permission and the command in the error: waiting does not cure a missing permission. The check of a connection that
// does not wait says the same, and only logs it.
func TestConnections_CheckEndsAtOnceOnAMissingPermission(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		conn string
	}{
		{name: "wait", conn: connWaiting},
		{name: "skip", conn: connSkipping},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			init, target := retryStore(t, tt.conn, []error{errNoPerm, nil})

			require.Error(t, init())

			err := target.Check(t.Context())
			require.Error(t, err)
			assert.Equal(t, connectcheck.ClassPermission, connectcheck.ClassOf(err))
			assert.NotContains(t, err.Error(), "sscan", "the check keeps the class, never the text of the store")
			require.NotErrorIs(t, err, connectcheck.ErrNotUsed)

			// the later pass of the Init does not replace the failure: the check had ended
			require.NoError(t, init())
			require.Error(t, target.Check(t.Context()))
		})
	}
}
