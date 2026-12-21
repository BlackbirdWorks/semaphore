package valkeysegment_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const msgInitFailed = "init failed"

// nodeCounts are the commands that one node of the cluster stub served.
type nodeCounts struct {
	multi, exec, exists, smismember int
}

// faultClient answers a batch that names failKey with a transport error, and counts the batches in flight. A batch
// waits for the context of the call when hold is set.
type faultClient struct {
	valkey.Client

	hold     chan struct{} // receives one value for each batch that waits
	failKey  string
	inflight atomic.Int32
}

func countsOf(srv *stubServer) nodeCounts {
	return nodeCounts{
		multi: srv.count("multi"), exec: srv.count("exec"),
		exists: srv.count("exists"), smismember: srv.count("smismember"),
	}
}

// TestTransactionGoesToThePrimaryAsAWhole runs the provider through the real valkey-go cluster client against a
// primary and a replica that record what reached them: a call that is a transaction runs on the primary in full,
// also when the client reads from replicas and Atomic is true; the calls that are not a transaction read from the
// replica.
func TestTransactionGoesToThePrimaryAsAWhole(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic      *bool
		name        string
		lookups     []segment.Lookup
		wantStates  []segment.State
		wantPrimary nodeCounts
		wantReplica nodeCounts
	}{
		{
			name: "atomic and replica reads: the set transaction runs on the primary", atomic: new(true),
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Member, segment.NotMember},
			wantPrimary: nodeCounts{multi: 1, exec: 1, exists: 1, smismember: 1},
		},
		{
			name: "atomic and replica reads: the member key is plain and reads from the replica", atomic: new(true),
			lookups:     []segment.Lookup{lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Member},
			wantReplica: nodeCounts{exists: 1},
		},
		{
			name:        "atomic and replica reads: the set stays on the primary, the key goes to the replica",
			atomic:      new(true),
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Member, segment.Member},
			wantPrimary: nodeCounts{multi: 1, exec: 1, exists: 1, smismember: 1},
			wantReplica: nodeCounts{exists: 1},
		},
		{
			name: "not atomic and replica reads: every command reads from the replica", atomic: new(false),
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segFlags, idAlice)},
			wantStates:  []segment.State{segment.Member, segment.Member},
			wantReplica: nodeCounts{exists: 2, smismember: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			primary, replica := loaded(t), loaded(t)
			serveCluster(t, primary, replica)

			opt := primary.clientOption()
			opt.SendToReplicas = func(cmd valkey.Completed) bool { return cmd.IsReadOnly() }

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic

			prov, err := valkeysegment.Dial(opt, opts)
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = prov.Shutdown(context.Background()) })

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantPrimary, countsOf(primary), "commands that reached the primary")
			assert.Equal(t, tt.wantReplica, countsOf(replica), "commands that reached the replica")
		})
	}
}

// TestInitProbesTheTransaction is Init with a store whose user is denied one command, or whose node answers an
// error that says nothing of permissions.
func TestInitProbesTheTransaction(t *testing.T) {
	t.Parallel()

	const (
		noperm    = "-NOPERM User probe has no permissions to run the command\r\n"
		execAbort = "-EXECABORT Transaction discarded because of: NOPERM User probe has no permissions " +
			"to run the 'exec' command\r\n"
		prevErrs = "-EXECABORT Transaction discarded because of previous errors.\r\n"
		loading  = "-LOADING Valkey is loading the dataset in memory\r\n"
		tryAgn   = "-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
	)

	tests := []struct {
		atomic          *bool
		name            string
		denied          string
		raw             string
		wantErrContains string
		cutAfter        int
		wantWarnings    int
		wantTransaction bool
	}{
		{name: "all commands allowed, default", wantTransaction: true},
		{name: "all commands allowed, explicit", atomic: new(true), wantTransaction: true},
		{name: "MULTI unknown, default: falls back with one warning", denied: cmdMULTI, wantWarnings: 1},
		{name: "MULTI NOPERM, default: falls back with one warning", denied: cmdMULTI, raw: noperm, wantWarnings: 1},
		{name: "EXEC NOPERM, default: falls back with one warning", denied: cmdEXEC, raw: noperm, wantWarnings: 1},
		{name: "EXEC unknown, default: falls back with one warning", denied: cmdEXEC, wantWarnings: 1},
		{
			name:            "MULTI NOPERM, explicit: Init fails",
			atomic:          new(true),
			denied:          cmdMULTI,
			raw:             noperm,
			wantErrContains: "MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
			wantTransaction: true,
		},
		{
			name:            "EXEC unknown, explicit: Init fails",
			atomic:          new(true),
			denied:          cmdEXEC,
			wantErrContains: "MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
			wantTransaction: true,
		},
		{
			name: "SMISMEMBER NOPERM, default: Init fails naming the command", denied: "SMISMEMBER", raw: noperm,
			wantErrContains: "the command SMISMEMBER is not available", wantTransaction: true,
		},
		{
			name:            "SMISMEMBER unknown, explicit: Init fails naming the command",
			atomic:          new(true),
			denied:          "SMISMEMBER",
			wantErrContains: "the command SMISMEMBER is not available",
			wantTransaction: true,
		},
		{
			name: "MULTI LOADING, default: Init fails, the mode stays", denied: cmdMULTI, raw: loading,
			wantErrContains: msgInitFailed, wantTransaction: true,
		},
		{
			name: "EXEC TRYAGAIN, default: Init fails, the mode stays", denied: cmdEXEC, raw: tryAgn,
			wantErrContains: msgInitFailed, wantTransaction: true,
		},
		{
			name: "connection cut in the transaction probe, default: Init fails, the mode stays", cutAfter: 6,
			wantErrContains: msgInitFailed, wantTransaction: true,
		},
		{name: "MULTI unknown, atomic false: nothing to probe", atomic: new(false), denied: cmdMULTI},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)

			if tt.denied != "" {
				srv.refuseWith(tt.denied, tt.raw)
			}

			if tt.cutAfter > 0 {
				srv.CutAfter(tt.cutAfter)
			}

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic

			var logs bytes.Buffer

			ctx := logctx.With(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)))
			prov := newProvider(t, srv, opts)

			err := prov.Init(ctx)

			if tt.wantErrContains != "" {
				require.ErrorIs(t, err, valkeysegment.ErrInit)
				assert.Contains(t, err.Error(), tt.wantErrContains)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantTransaction, prov.Status().Transaction, "the mode of the connection")
			assert.Equal(t, tt.wantWarnings, strings.Count(logs.String(), "level=WARN"), "warnings")

			if tt.wantWarnings > 0 {
				assert.Contains(t, logs.String(), "+multi +exec")
				assert.NotContains(t, logs.String(), idAlice)
				assert.NotContains(t, logs.String(), keyBeta)
			}
		})
	}
}

// TestLookupsAfterTheFallbackNeverFail is a call after Init found the transaction denied: it runs plain and answers
// as before, and so does the same call on a provider that was never Init-ed with the transaction allowed.
func TestLookupsAfterTheFallbackNeverFail(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	srv.refuse(cmdMULTI)

	prov := newProvider(t, srv, atomicOptions(nil))
	require.NoError(t, prov.Init(context.Background()))

	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed"), lk(segGhost, idAlice), lk(segFlags, idAlice)}

	for range 2 { // every call, not only the first
		require.NoError(t, prov.Contains(context.Background(), lookups))
		assert.Equal(t,
			[]segment.State{segment.Member, segment.NotMember, segment.Unknown, segment.Member}, states(lookups))
	}

	assert.False(t, prov.AtomicExistence(), "the existence check is no longer one instant")
}

// TestContainsWithoutInitFallsBack is a call on a provider that was never Init-ed, against a user that may not run
// MULTI: with Atomic unset the call runs again without a transaction, answers as usual and the warning is logged
// once; with Atomic true the call fails with the error of the store.
func TestContainsWithoutInitFallsBack(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic          *bool
		name            string
		wantStates      []segment.State
		wantWarnings    int
		wantErr         bool
		wantTransaction bool
	}{
		{
			name: "default: the plain call answers",
			wantStates: []segment.State{
				segment.Member,
				segment.NotMember,
				segment.Unknown,
				segment.Member,
			},
			wantWarnings: 1,
		},
		{
			name:    "explicit: the call fails and the mode stays",
			atomic:  new(true),
			wantErr: true,
			wantStates: []segment.State{
				segment.Unknown,
				segment.Unknown,
				segment.Unknown,
				segment.Unknown,
			},
			wantTransaction: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			srv.refuse(cmdMULTI)

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic
			prov := newProvider(t, srv, opts)

			var logs bytes.Buffer

			ctx := logctx.With(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)))

			for range 2 { // every call, the warning once
				lookups := []segment.Lookup{
					lk(segBeta, idAlice), lk(segBeta, "zed"), lk(segGhost, idAlice), lk(segFlags, idAlice),
				}
				err := prov.Contains(ctx, lookups)

				if tt.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}

				assert.Equal(t, tt.wantStates, states(lookups))
			}

			assert.Equal(t, tt.wantWarnings, strings.Count(logs.String(), "level=WARN"), "warnings")
			assert.Equal(t, tt.wantTransaction, prov.Status().Transaction)
		})
	}
}

func (*faultClient) Mode() valkey.ClientMode { return valkey.ClientModeCluster }

func (f *faultClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	f.inflight.Add(1)
	defer f.inflight.Add(-1)

	fail := func(err error) []valkey.ValkeyResult {
		out := make([]valkey.ValkeyResult, len(multi))
		for i := range out {
			out[i] = valkey.NewErrorResult(err)
		}

		return out
	}

	if f.hold != nil {
		f.hold <- struct{}{}

		<-ctx.Done()

		return fail(ctx.Err())
	}

	for i := range multi {
		if slices.Contains(multi[i].Commands()[1:], f.failKey) {
			return fail(io.ErrUnexpectedEOF)
		}
	}

	return f.Client.DoMulti(ctx, multi...)
}

// TestClusterGroupsFailApart is the failure paths of the slot groups: a group that fails leaves the lookups of the
// other groups answered, and a call that is cancelled in flight ends every group and returns the context error.
func TestClusterGroupsFailApart(t *testing.T) {
	t.Parallel()

	t.Run("one slot group fails, the others answer", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		client, err := valkey.NewClient(*srv.clientOption())
		require.NoError(t, err)
		t.Cleanup(client.Close)

		prov, err := valkeysegment.New(&faultClient{Client: client, failKey: keyGhost}, atomicOptions(nil))
		require.NoError(t, err)

		lookups := []segment.Lookup{
			lk(segBeta, idAlice),
			lk(segGhost, idAlice),
			lk(segFlags, idAlice),
			lk(segBeta, "zed"),
		}
		err = prov.Contains(context.Background(), lookups)

		var lookupErr *valkeysegment.LookupError

		require.ErrorAs(t, err, &lookupErr)
		assert.Equal(t, 1, lookupErr.Failed, "only the lookup of the failed group")
		assert.Equal(t, 4, lookupErr.Total)
		assert.Equal(t,
			[]segment.State{segment.Member, segment.Unknown, segment.Member, segment.NotMember}, states(lookups))
	})

	t.Run("a cancel in flight ends every group", func(t *testing.T) {
		t.Parallel()

		srv := loaded(t)
		client, err := valkey.NewClient(*srv.clientOption())
		require.NoError(t, err)
		t.Cleanup(client.Close)

		fault := &faultClient{Client: client, hold: make(chan struct{})}
		prov, err := valkeysegment.New(fault, atomicOptions(nil))
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segGhost, idAlice), lk(segFlags, idAlice)}
		done := make(chan error, 1)

		go func() { done <- prov.Contains(ctx, lookups) }()

		for range 3 { // two set groups and the plain keys: all in flight
			<-fault.hold
		}

		cancel()

		err = <-done
		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, fault.inflight.Load(), "no group is left in flight")
		assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown, segment.Unknown}, states(lookups))
	})
}
