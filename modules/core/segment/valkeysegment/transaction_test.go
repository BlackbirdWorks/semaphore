package valkeysegment_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// nodeCounts are the commands that one node of the cluster stub served.
type nodeCounts struct {
	multi, exec, exists, smismember int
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
			t.Cleanup(func() { _ = prov.Shutdown(context.Background()) })

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantPrimary, countsOf(primary), "commands that reached the primary")
			assert.Equal(t, tt.wantReplica, countsOf(replica), "commands that reached the replica")
		})
	}
}

// TestInitProbesTheTransaction is Init with a store whose user is denied one command.
func TestInitProbesTheTransaction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic          *bool
		name            string
		denied          string
		wantErrContains string
		wantWarnings    int
		wantTransaction bool
	}{
		{name: "all commands allowed, default", wantTransaction: true},
		{name: "all commands allowed, explicit", atomic: new(true), wantTransaction: true},
		{name: "MULTI denied, default: falls back with one warning", denied: cmdMULTI, wantWarnings: 1},
		{name: "EXEC denied, default: falls back with one warning", denied: "EXEC", wantWarnings: 1},
		{
			name:            "MULTI denied, explicit: Init fails",
			atomic:          new(true),
			denied:          cmdMULTI,
			wantErrContains: "MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
			wantTransaction: true,
		},
		{
			name: "SMISMEMBER denied, default: Init fails naming the command", denied: "SMISMEMBER",
			wantErrContains: "the command SMISMEMBER is not available", wantTransaction: true,
		},
		{
			name: "SMISMEMBER denied, explicit: Init fails naming the command", atomic: new(true), denied: "SMISMEMBER",
			wantErrContains: "the command SMISMEMBER is not available", wantTransaction: true,
		},
		{name: "MULTI denied, atomic false: nothing to probe", atomic: new(false), denied: cmdMULTI},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			if tt.denied != "" {
				srv.refuse(tt.denied)
			}

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic

			var logs bytes.Buffer

			ctx := logctx.With(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)))
			prov := newProvider(t, srv, opts)

			err := prov.Init(ctx)

			if tt.wantErrContains != "" {
				require.ErrorIs(t, err, valkeysegment.ErrInit)
				require.ErrorIs(t, err, valkeysegment.ErrServer)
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
