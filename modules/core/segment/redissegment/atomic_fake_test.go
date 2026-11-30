package redissegment_test

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

const (
	modeScript     = "script"
	existsGhostKey = "exists semaphore:segment:{ghost}"
)

// pipelineOnly is a client without transactions: only the Pipeline method.
type pipelineOnly struct{ redissegment.Client }

// clusterStore is a fake store that reports the options of a cluster client.
type clusterStore struct{ *fakeStore }

func (clusterStore) Options() *redis.ClusterOptions {
	return &redis.ClusterOptions{ContextTimeoutEnabled: true}
}

var errClientPanic = errors.New("client panic")

func atomicData() *fakeStore {
	return &fakeStore{
		sets: map[string]map[string]bool{
			keyBeta:    {idAlice: true},
			keyChurned: {carolID: true},
		},
		keys: map[string]bool{keyFlagAlice: true},
	}
}

func TestProviderAtomicExistence(t *testing.T) {
	t.Parallel()

	unknown := redissegment.MissingUnknown

	tests := []struct {
		client     func(store *fakeStore) redissegment.Client
		name       string
		opts       redissegment.Options
		wantAtomic bool
	}{
		{
			name: "missingKey unknown, default", opts: redissegment.Options{MissingKey: unknown}, wantAtomic: true,
		},
		{
			name: "atomic true", opts: redissegment.Options{MissingKey: unknown, Atomic: new(true)}, wantAtomic: true,
		},
		{
			name: "atomic false", opts: redissegment.Options{MissingKey: unknown, Atomic: new(false)},
		},
		{
			name: modeScript, opts: redissegment.Options{MissingKey: unknown, Script: true}, wantAtomic: true,
		},
		{
			name: "script with atomic false", opts: redissegment.Options{
				MissingKey: unknown, Atomic: new(false), Script: true,
			},
		},
		{
			name: "missingKey notMember has no existence check",
			opts: redissegment.Options{MissingKey: redissegment.MissingNotMember},
		},
		{
			name: "missingKey unset is notMember", opts: redissegment.Options{},
		},
		{
			name: "script with missingKey notMember sends no existence check",
			opts: redissegment.Options{MissingKey: redissegment.MissingNotMember, Script: true},
		},
		{
			name:   "a client without transactions cannot do it",
			opts:   redissegment.Options{MissingKey: unknown},
			client: func(store *fakeStore) redissegment.Client { return pipelineOnly{Client: store} },
		},
		{
			name:       "a client without transactions can run the script",
			opts:       redissegment.Options{MissingKey: unknown, Script: true},
			client:     func(store *fakeStore) redissegment.Client { return pipelineOnly{Client: store} },
			wantAtomic: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var client redissegment.Client = atomicData()
			if tt.client != nil {
				client = tt.client(atomicData())
			}

			prov, err := redissegment.New(client, &tt.opts)
			require.NoError(t, err)

			assert.Equal(t, tt.wantAtomic, prov.AtomicExistence())
			assert.Equal(t, tt.wantAtomic, segment.HasAtomicExistence(prov))
		})
	}
}

func TestContainsAtomicCheck(t *testing.T) {
	t.Parallel()

	unknown := redissegment.MissingUnknown
	alice := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, carolID), lk(segGhost, idAlice)}

	tests := []struct {
		store         *fakeStore
		wrap          func(store *fakeStore) redissegment.Client
		name          string
		lookups       []segment.Lookup
		wantStates    []segment.State
		wantPipelines [][]string
		opts          redissegment.Options
		wantTx        int
	}{
		{
			name: "default: one transaction for the whole call", store: atomicData(),
			opts:       redissegment.Options{MissingKey: unknown, Segments: twoSegments()},
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID), lk(segBeta, carolID)},
			wantStates: []segment.State{segment.Member, segment.Member, segment.NotMember},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice carol", "exists " + keyBeta,
				"smismember " + keyChurned + " carol", "exists " + keyChurned,
			}},
			wantTx: 1,
		},
		{
			name: "atomic false: no transaction", store: atomicData(),
			opts:       redissegment.Options{MissingKey: unknown, Atomic: new(false), Segments: twoSegments()},
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice", "exists " + keyBeta,
			}},
		},
		{
			name: "a client without transactions gets the two commands in one pipeline", store: atomicData(),
			wrap:       func(store *fakeStore) redissegment.Client { return pipelineOnly{Client: store} },
			opts:       redissegment.Options{MissingKey: unknown, Segments: twoSegments()},
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice", "exists " + keyBeta,
			}},
		},
		{
			name:  "a set that is missing is unknown",
			store: atomicData(),
			opts: redissegment.Options{
				MissingKey: unknown,
				Segments:   map[string]redissegment.SegmentOptions{segGhost: {}},
			},
			lookups:    alice[2:],
			wantStates: []segment.State{segment.Unknown},
			wantPipelines: [][]string{{
				"smismember semaphore:segment:{ghost} alice", existsGhostKey,
			}},
			wantTx: 1,
		},
		{
			name: "missingKey notMember sends no transaction", store: atomicData(),
			opts:       redissegment.Options{MissingKey: redissegment.MissingNotMember, Segments: twoSegments()},
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice",
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var client redissegment.Client = tt.store
			if tt.wrap != nil {
				client = tt.wrap(tt.store)
			}

			prov, err := redissegment.New(client, &tt.opts)
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantPipelines, tt.store.commands())
			assert.Equal(t, tt.wantTx, tt.store.txCount(), "transactions")
		})
	}
}

// TestContainsAtomicCheckOnACluster: a transaction is one key on a cluster (go-redis refuses one that spans slots), so
// each set segment is a transaction of its own, and the lookups of the keys layout stay in the plain pipeline.
func TestContainsAtomicCheckOnACluster(t *testing.T) {
	t.Parallel()

	segs := map[string]redissegment.SegmentOptions{
		segBeta: {}, segChurned: {}, "flags": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
	}

	tests := []struct {
		store         *fakeStore
		name          string
		lookups       []segment.Lookup
		wantStates    []segment.State
		wantPipelines [][]string
		opts          redissegment.Options
		wantTx        int
	}{
		{
			name: "default: a transaction for each set, the keys in the plain pipeline", store: atomicData(),
			opts:    redissegment.Options{MissingKey: redissegment.MissingUnknown, Segments: segs},
			lookups: []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID), lk("flags", idAlice)},
			wantStates: []segment.State{
				segment.Member, segment.Member, segment.Member,
			},
			wantPipelines: [][]string{
				{"exists " + keyFlagAlice},
				{"smismember " + keyBeta + " alice", "exists " + keyBeta},
				{"smismember " + keyChurned + " carol", "exists " + keyChurned},
			},
			wantTx: 2,
		},
		{
			name: "atomic false: one pipeline", store: atomicData(),
			opts: redissegment.Options{
				MissingKey: redissegment.MissingUnknown, Atomic: new(false), Segments: segs,
			},
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk("flags", idAlice)},
			wantStates: []segment.State{segment.Member, segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice", "exists " + keyBeta, "exists " + keyFlagAlice,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := redissegment.New(clusterStore{fakeStore: tt.store}, &tt.opts)
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.ElementsMatch(t, tt.wantPipelines, tt.store.commands())
			assert.Equal(t, tt.wantTx, tt.store.txCount(), "transactions")
		})
	}
}

func TestContainsAtomicCheckFailures(t *testing.T) {
	t.Parallel()

	segs := map[string]redissegment.SegmentOptions{segBeta: {}, segChurned: {}}
	errBoom := errClientPanic

	tests := []struct {
		wantSentry error
		store      *fakeStore
		wrap       func(store *fakeStore) redissegment.Client
		name       string
		wantStates []segment.State
		wantClass  redissegment.Class
	}{
		{
			name: "a store that refuses MULTI fails the lookups of the call", store: &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}}, noTx: true,
			},
			wantSentry: redissegment.ErrServer, wantClass: redissegment.ClassServer,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
		{
			name: "a store that refuses MULTI on a cluster fails the lookups of the call", store: &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}}, noTx: true,
			},
			wrap:       func(store *fakeStore) redissegment.Client { return clusterStore{fakeStore: store} },
			wantSentry: redissegment.ErrServer, wantClass: redissegment.ClassServer,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
		{
			name: "a panic of a transaction on a cluster is every lookup unknown", store: &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
				exec: func(context.Context) error { panic(errBoom) },
			},
			wrap:       func(store *fakeStore) redissegment.Client { return clusterStore{fakeStore: store} },
			wantSentry: redissegment.ErrUnavailable, wantClass: redissegment.ClassUnavailable,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var client redissegment.Client = tt.store
			if tt.wrap != nil {
				client = tt.wrap(tt.store)
			}

			prov, err := redissegment.New(
				client, &redissegment.Options{MissingKey: redissegment.MissingUnknown, Segments: segs},
			)
			require.NoError(t, err)

			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID)}

			err = prov.Contains(context.Background(), lookups)

			require.ErrorIs(t, err, tt.wantSentry)
			assert.Equal(t, tt.wantStates, states(lookups))
			assert.Equal(t, tt.wantClass, prov.Status().LastFailure)
		})
	}
}

func TestInitProbesTheTransaction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store         *fakeStore
		name          string
		wantMsg       string
		wantPipelines [][]string
		opts          redissegment.Options
		wantTx        int
	}{
		{
			name: "the default probes MULTI and EXEC on the key of each namespace", store: &fakeStore{},
			opts: redissegment.Options{MissingKey: redissegment.MissingUnknown, Segments: twoSegments()},
			wantPipelines: [][]string{
				{cmdPing, "smismember " + keyBeta + " init-probe", "exists " + keyBeta},
				{"smismember " + keyBeta + " init-probe", "exists " + keyBeta},
			},
			wantTx: 1,
		},
		{
			name: "atomic false probes no transaction", store: &fakeStore{},
			opts: redissegment.Options{
				MissingKey: redissegment.MissingUnknown, Atomic: new(false), Segments: twoSegments(),
			},
			wantPipelines: [][]string{{cmdPing, "smismember " + keyBeta + " init-probe", "exists " + keyBeta}},
		},
		{
			name: "a store that refuses MULTI fails Init and names the command", store: &fakeStore{noTx: true},
			opts: redissegment.Options{MissingKey: redissegment.MissingUnknown, Segments: twoSegments()},
			wantMsg: msgInit + "the command MULTI/EXEC is not available: " +
				msgServer,
			wantPipelines: [][]string{
				{cmdPing, "smismember " + keyBeta + " init-probe", "exists " + keyBeta},
				{"smismember " + keyBeta + " init-probe", "exists " + keyBeta},
			},
			wantTx: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := redissegment.New(tt.store, &tt.opts)
			require.NoError(t, err)

			err = prov.Init(context.Background())

			if tt.wantMsg != "" {
				require.ErrorIs(t, err, redissegment.ErrServer)
				assert.Equal(t, tt.wantMsg, err.Error())
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantPipelines, tt.store.commands())
			assert.Equal(t, tt.wantTx, tt.store.txCount(), "transactions")
		})
	}
}

// The provider states the behaviour of its store: it starts, stops, reports on and checks the existence of it.
func TestProvider_CapabilitiesStateTheLifecycle(t *testing.T) {
	t.Parallel()

	prov, err := redissegment.New(atomicData(), &redissegment.Options{})
	require.NoError(t, err)

	caps := prov.Capabilities()

	assert.Same(t, prov, caps.Initializer)
	assert.Same(t, prov, caps.Shutdowner)
	assert.Same(t, prov, caps.Existencer)
	assert.Same(t, prov, caps.Health)
	assert.Same(t, prov, caps.Atomic)
	assert.Nil(t, caps.Stale)
	assert.False(t, caps.AnswersFromMemory)
}
