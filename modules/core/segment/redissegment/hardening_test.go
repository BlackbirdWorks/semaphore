package redissegment_test

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	unreachableAddr  = "127.0.0.1:1"
	nameStoreDown    = "the store is down"
	msgInit          = "redis segment: init failed: "
	msgServer        = "redis segment: store returned an error"
	classUnavailable = "unavailable"
	cmdPing          = "ping"
)

// initFixture holds the keys, commands and options that the rows of TestInit share.
type initFixture struct {
	setSegs, keySegs, bothSegs           map[string]redissegment.SegmentOptions
	atomicOpts                           *redissegment.Options
	setKey, keyID, setID, pingCmd        string
	smis, exists, existsKey, script, sha string
	roPipe, plainPipe                    []string
}

type initCase struct {
	wantErr       error
	store         *fakeStore
	opts          *redissegment.Options
	name          string
	wantMsg       string
	wantScriptCmd string
	wantPipelines [][]string
	wantClass     redissegment.Class
}

func TestScriptSHAIsTheSHAOfTheScript(t *testing.T) {
	t.Parallel()

	sum := sha1.Sum([]byte(redissegment.Script))

	assert.Equal(t, redissegment.ScriptSHA, hex.EncodeToString(sum[:]))
}

func TestScriptIsLoadedOnceAndThenCalledBySHA(t *testing.T) {
	t.Parallel()

	store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Script:     true,
			Segments:   twoSegments(),
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
		},
	)
	bySHA := "evalsha " + redissegment.ScriptSHA + " 1 " + keyBeta + " alice"
	full := "eval " + redissegment.Script + " 1 " + keyBeta + " alice"

	for range 3 {
		lookups := []segment.Lookup{lk(segBeta, idAlice)}

		require.NoError(t, prov.Contains(context.Background(), lookups))
		assert.Equal(t, []segment.State{segment.Member}, states(lookups))
	}

	assert.Equal(t, [][]string{{bySHA}, {full}, {bySHA}, {bySHA}}, store.commands(),
		"the first call loads the script, the next ones name it")
}

// denying is a store that refuses the commands with a permission error, as an ACL does.
func denying(names ...string) *fakeStore { return denyingWith("", names...) }

// denyingWith is [denying] for a server that puts a prefix before the code word of the reply: KVRocks answers
// "ERR NOPERM ...", which go-redis reads as NOPERM too.
func denyingWith(prefix string, names ...string) *fakeStore {
	return &fakeStore{reply: func(args []any) *fakeReply {
		name, _ := args[0].(string)

		if slices.Contains(names, name) {
			msg := prefix + "NOPERM this user has no permissions to run the '" + name + "' command"

			return &fakeReply{err: serverError{msg: msg}}
		}

		return nil
	}}
}

// wrongTyping is a store whose key holds a value of another type: the commands named answer WRONGTYPE.
func wrongTyping(names ...string) *fakeStore {
	return &fakeStore{reply: func(args []any) *fakeReply {
		name, _ := args[0].(string)

		if slices.Contains(names, name) {
			wrong := msgWrongType + " Operation against a key holding the wrong kind of value"

			return &fakeReply{err: serverError{msg: wrong}}
		}

		return nil
	}}
}

// A key that holds a value of another type is told as that, not as a command that is missing; the reply code stays in
// the error.
func TestInit_KeyOfAnotherType(t *testing.T) {
	t.Parallel()

	store := wrongTyping("smismember")
	prov := newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Atomic:     new(false),
		Segments:   map[string]redissegment.SegmentOptions{segBeta: {}},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Timeout:    0,
		Script:     false,
	})

	err := prov.Init(context.Background())

	require.ErrorIs(t, err, redissegment.ErrServer)
	require.ErrorIs(t, err, redissegment.ErrInit)
	assert.Equal(t, msgInit+"the key holds a value of another type: "+msgServer, err.Error())
	assert.Equal(t, redissegment.ClassServer, prov.Status().LastFailure)
}

func newInitFixture() initFixture {
	const (
		setKey  = "semaphore:segment:{beta}"
		keyID   = "flag:init-probe"
		setID   = "init-probe"
		pingCmd = cmdPing
	)

	setSegs := map[string]redissegment.SegmentOptions{segBeta: {}}
	keySegs := map[string]redissegment.SegmentOptions{"f": {Layout: redissegment.LayoutKeys, Key: flagPrefix}}
	bothSegs := map[string]redissegment.SegmentOptions{segBeta: {}, "f": keySegs["f"]}
	smis := "smismember " + setKey + " " + setID
	exists := "exists " + setKey
	existsKey := "exists " + keyID
	script := " " + redissegment.Script + " 1 " + setKey + " " + setID
	sha := " " + redissegment.ScriptSHA + " 1 " + setKey + " " + setID
	roPipe := []string{pingCmd, "eval_ro" + script, "evalsha_ro" + sha}
	plainPipe := []string{"eval" + script, "evalsha" + sha}
	atomicOpts := &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Segments:   setSegs,
		Script:     true,
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Timeout:    0,
	}

	return initFixture{
		setSegs: setSegs, keySegs: keySegs, bothSegs: bothSegs, atomicOpts: atomicOpts,
		roPipe: roPipe, plainPipe: plainPipe,
		setKey: setKey, keyID: keyID, setID: setID, pingCmd: pingCmd,
		smis: smis, exists: exists, existsKey: existsKey, script: script, sha: sha,
	}
}

func initCasesA(fixture *initFixture) []initCase {
	return []initCase{
		{
			name:  "set layout probes SMISMEMBER and EXISTS of its own key",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.setSegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis, fixture.exists}},
		},
		{
			name:  "set layout without the key check probes SMISMEMBER only",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   fixture.setSegs,
				MissingKey: redissegment.MissingNotMember,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis}},
		},
		{
			name:  "keys layout probes EXISTS under its prefix",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.keySegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{fixture.pingCmd, fixture.existsKey}},
		},
		{
			name:  "both layouts probe both",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.bothSegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis, fixture.exists, fixture.existsKey}},
		},
		{
			name:  "the probe is in the configured namespace",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Atomic: new(false),
				Segments:   fixture.setSegs,
				KeyPrefix:  "audience:",
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{
				fixture.pingCmd, "smismember audience:{beta} " + fixture.setID, "exists audience:{beta}",
			}},
		},
		{
			name: "atomic probes the script it runs, read-only", store: &fakeStore{}, opts: fixture.atomicOpts,
			wantPipelines: [][]string{fixture.roPipe}, wantScriptCmd: "evalsha_ro",
		},
		{
			name:          "atomic falls back to the plain script commands",
			store:         &fakeStore{unknown: map[string]bool{cmdEvalRO: true}},
			opts:          fixture.atomicOpts,
			wantPipelines: [][]string{fixture.roPipe, fixture.plainPipe},
			wantScriptCmd: cmdEvalSHA,
		},
		{
			name:          "atomic falls back when only EVALSHA_RO is refused",
			store:         denying("evalsha_ro"),
			opts:          fixture.atomicOpts,
			wantPipelines: [][]string{fixture.roPipe, fixture.plainPipe},
			wantScriptCmd: cmdEvalSHA,
		},
		{
			name:  "atomic without the key check uses SMISMEMBER, so it probes that",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   fixture.setSegs,
				Script:     true,
				MissingKey: redissegment.MissingNotMember,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis}},
		},
		{
			name:  "no segment, nothing to probe but the store",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{fixture.pingCmd}},
		},
	}
}

func initCasesB(fixture *initFixture) []initCase {
	return []initCase{
		{
			name:  "set layout without SMISMEMBER",
			store: denying("smismember"),
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.setSegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantErr:       redissegment.ErrServer,
			wantClass:     redissegment.ClassServer,
			wantMsg:       msgInit + "the command SMISMEMBER is not available: " + msgServer,
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis, fixture.exists}},
		},
		{
			name:  "set layout without EXISTS",
			store: denying("exists"),
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.setSegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantErr:       redissegment.ErrServer,
			wantClass:     redissegment.ClassServer,
			wantMsg:       msgInit + "the command EXISTS is not available: " + msgServer,
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis, fixture.exists}},
		},
		{
			name:  "keys layout without EXISTS",
			store: denying("exists"),
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.keySegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantErr:       redissegment.ErrServer,
			wantClass:     redissegment.ClassServer,
			wantMsg:       msgInit + "the command EXISTS is not available: " + msgServer,
			wantPipelines: [][]string{{fixture.pingCmd, fixture.existsKey}},
		},
		{
			name: "atomic without any script command", store: denying("eval_ro", "eval"),
			opts: fixture.atomicOpts, wantErr: redissegment.ErrServer, wantClass: redissegment.ClassServer,
			wantMsg:       msgInit + "the command EVAL is not available: " + msgServer,
			wantPipelines: [][]string{fixture.roPipe, fixture.plainPipe},
		},
		{
			name: "atomic without EVALSHA", store: denying("eval_ro", "evalsha"),
			opts: fixture.atomicOpts, wantErr: redissegment.ErrServer, wantClass: redissegment.ClassServer,
			wantMsg:       msgInit + "the command EVALSHA is not available: " + msgServer,
			wantPipelines: [][]string{fixture.roPipe, fixture.plainPipe},
		},
		{
			name:  "PING refused by the ACL: the other probes tell that the store answers",
			store: denying("ping"),
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.setSegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis, fixture.exists}},
		},
		{
			name:  nameStoreDown,
			store: &fakeStore{exec: func(context.Context) error { return errDial }},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   fixture.setSegs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantErr:       redissegment.ErrUnavailable,
			wantClass:     redissegment.ClassUnavailable,
			wantMsg:       "redis segment: init failed: redis segment: store unavailable",
			wantPipelines: [][]string{{fixture.pingCmd, fixture.smis, fixture.exists}},
		},
	}
}

func TestInit(t *testing.T) {
	t.Parallel()

	fixture := newInitFixture()

	tests := slices.Concat(initCasesA(&fixture), initCasesB(&fixture))

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := newProvider(t, tt.store, tt.opts)

			err := prov.Init(context.Background())

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, redissegment.ErrInit)
				assert.Equal(t, tt.wantMsg, err.Error())
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantClass, prov.Status().LastFailure)
			assert.Equal(t, tt.wantPipelines, tt.store.commands())

			if tt.wantScriptCmd == "" {
				return
			}

			// the next call uses the command that Init chose
			require.NoError(t, prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))

			cmds := tt.store.commands()
			assert.True(t, strings.HasPrefix(cmds[len(cmds)-1][0], tt.wantScriptCmd+" "), cmds[len(cmds)-1][0])
		})
	}
}

// A server that puts ERR before the code word of the refusal (KVRocks answers "ERR NOPERM ...") refuses PING for the
// ACL just the same: Init goes on with the other probes.
func TestInit_PingRefusedAfterERR(t *testing.T) {
	t.Parallel()

	store := denyingWith("ERR ", cmdPing)
	prov := newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Atomic:     new(false),
		Segments:   map[string]redissegment.SegmentOptions{segBeta: {}},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Timeout:    0,
		Script:     false,
	})

	require.NoError(t, prov.Init(context.Background()))
	assert.Equal(t, [][]string{{
		cmdPing, "smismember semaphore:segment:{beta} init-probe", "exists semaphore:segment:{beta}",
	}}, store.commands())
}

func TestInitScriptFallbackSharesTheTimeoutOfInit(t *testing.T) {
	t.Parallel()

	var (
		mu        sync.Mutex
		deadlines []time.Time
	)

	store := &fakeStore{
		unknown: map[string]bool{cmdEvalRO: true},
		exec: func(ctx context.Context) error {
			deadline, _ := ctx.Deadline()

			mu.Lock()
			defer mu.Unlock()

			deadlines = append(deadlines, deadline)

			return nil
		},
	}
	prov := newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Segments:   map[string]redissegment.SegmentOptions{segBeta: {}}, Script: true,
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Timeout:    0,
	})

	require.NoError(t, prov.Init(boundedCtx(t)))
	require.Len(t, store.commands(), 2, "the read-only probe was refused, so the plain one ran")

	mu.Lock()
	defer mu.Unlock()

	require.Len(t, deadlines, 2)
	assert.False(t, deadlines[0].IsZero())
	assert.Equal(t, deadlines[0], deadlines[1], "one timeout for the whole of Init")
}

// The plain script probe that follows a refused read-only one is sent for the sets that say unknown only.
func TestInitScriptFallbackProbesTheSetsThatSayUnknown(t *testing.T) {
	t.Parallel()

	store := &fakeStore{unknown: map[string]bool{cmdEvalRO: true}}
	prov := newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		Script:     true,
		Segments: map[string]redissegment.SegmentOptions{
			"a": {Key: keyAud, MissingKey: redissegment.MissingNotMember},
			"s": {Key: keyRes, MissingKey: redissegment.MissingUnknown},
		},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MissingKey: "",
		MaxIDBytes: 0,
		Timeout:    0,
	})

	require.NoError(t, prov.Init(boundedCtx(t)))

	want := [][]string{
		{
			cmdPing, smisAud,
			"eval_ro " + redissegment.Script + " 1 " + keyRes + " init-probe",
			"evalsha_ro " + redissegment.ScriptSHA + " 1 " + keyRes + " init-probe",
		},
		{
			"eval " + redissegment.Script + " 1 " + keyRes + " init-probe",
			"evalsha " + redissegment.ScriptSHA + " 1 " + keyRes + " init-probe",
		},
	}
	assert.Equal(t, want, store.commands())
}

func TestOversizedIDsAreNeverSent(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", redissegment.DefaultMaxIDBytes+1)
	exact := strings.Repeat("b", redissegment.DefaultMaxIDBytes)

	tests := []struct {
		opts         *redissegment.Options
		name         string
		lookups      []segment.Lookup
		wantStates   []segment.State
		wantSent     []string
		wantObserved int
	}{
		{
			name: "one byte over the default",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   twoSegments(),
				MissingKey: redissegment.MissingNotMember,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:      []segment.Lookup{lk(segBeta, long), lk(segBeta, idAlice)},
			wantStates:   []segment.State{segment.Unknown, segment.Member},
			wantObserved: 1,
			wantSent:     []string{cmdBeta + " alice"},
		},
		{
			name: "exactly the default is looked up",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   twoSegments(),
				MissingKey: redissegment.MissingNotMember,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:      []segment.Lookup{lk(segBeta, exact)},
			wantStates:   []segment.State{segment.NotMember},
			wantObserved: 0,
			wantSent:     []string{cmdBeta + " " + exact},
		},
		{
			name: "a custom limit",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   twoSegments(), MissingKey: redissegment.MissingNotMember, MaxIDBytes: 4,
				Primaries: nil,
				Sockets:   nil,
				Observer:  nil,
				Atomic:    nil,
				KeyPrefix: "",
				Timeout:   0,
				Script:    false,
			},
			lookups:      []segment.Lookup{lk(segBeta, "alice"), lk(segBeta, "bob")},
			wantStates:   []segment.State{segment.Unknown, segment.NotMember},
			wantObserved: 1,
			wantSent:     []string{cmdBeta + " bob"},
		},
		{
			name: "the keys layout too",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments: map[string]redissegment.SegmentOptions{
					"f": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
				},
				MaxIDBytes: 3,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				Timeout:    0,
				Script:     false,
			},
			lookups:      []segment.Lookup{lk("f", "alice"), lk("f", "bob")},
			wantStates:   []segment.State{segment.Unknown, segment.Member},
			wantObserved: 1,
			wantSent:     []string{"exists flag:bob"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
				keys: map[string]bool{"flag:bob": true},
			}
			rec := &recorder{}
			opts := *tt.opts
			opts.Observer = rec
			prov := newProvider(t, store, &opts)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))

			got := rec.all()
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantObserved, got[0].Oversized)
			assert.Equal(t, [][]string{tt.wantSent}, store.commands())
		})
	}

	_, err := redissegment.New(
		&fakeStore{},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			MaxIDBytes: -1,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			Timeout:    0,
			Script:     false,
		},
	)
	require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
}

func TestCloseAndShutdownAreIdempotent(t *testing.T) {
	t.Parallel()

	prov, err := redissegment.Dial(
		&redis.UniversalOptions{Addrs: []string{unreachableAddr}},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)
	require.NoError(t, err)

	require.NoError(t, prov.Close())
	require.NoError(t, prov.Close())
	require.NoError(t, prov.Shutdown(boundedCtx(t)))
	require.NoError(t, prov.Shutdown(boundedCtx(t)))
	assert.True(t, prov.Health().Closed)
}

func TestAStateLeftInTheSliceNeverSurvivesAFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store *fakeStore
		opts  *redissegment.Options
		name  string
		id    string
		seg   string
	}{
		{
			name:  nameStoreDown,
			store: &fakeStore{exec: func(context.Context) error { return errDial }},
			id:    idAlice,
			seg:   segBeta,
		},
		{
			name:  "an oversized id",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				MaxIDBytes: 2,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				Timeout:    0,
				Script:     false,
			},
			id:  idAlice,
			seg: segBeta,
		},
		{name: "a segment that is not configured", store: &fakeStore{}, id: idAlice, seg: segOther},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			}
			if tt.opts != nil {
				opts = *tt.opts
			}

			opts.Segments = twoSegments()
			prov := newProvider(t, tt.store, &opts)
			lookups := []segment.Lookup{
				{
					Segment: tt.seg,
					ID:      tt.id,
					State:   segment.Member,
				},
				{Segment: tt.seg, ID: tt.id, State: segment.NotMember},
			}

			testhelpers.LogError(t, prov.Contains(context.Background(), lookups))

			assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups))
		})
	}
}

func TestALargeSegmentIsSeveralCommandsInOnePipeline(t *testing.T) {
	t.Parallel()

	const total = 2500

	members := map[string]bool{}
	lookups := make([]segment.Lookup, total)
	want := make([]segment.State, total)

	for i := range total {
		id := "id" + strconv.Itoa(i)
		lookups[i] = lk(segBeta, id)
		want[i] = segment.NotMember

		if i%7 == 0 {
			members[id] = true
			want[i] = segment.Member
		}
	}

	store := &fakeStore{sets: map[string]map[string]bool{keyBeta: members}}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			Segments:   twoSegments(),
			MissingKey: redissegment.MissingNotMember,
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)

	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, want, states(lookups))

	pipelines := store.commands()
	require.Len(t, pipelines, 1, "one pipeline")

	sizes := make([]int, len(pipelines[0]))
	for i, cmd := range pipelines[0] {
		sizes[i] = len(strings.Fields(cmd)) - 2 // the command and the key
	}

	assert.Equal(
		t,
		[]int{redissegment.MaxIDsPerCommand, redissegment.MaxIDsPerCommand, total - 2*redissegment.MaxIDsPerCommand},
		sizes,
	)
}

func TestHealth(t *testing.T) {
	t.Parallel()

	down := true
	store := &fakeStore{
		sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
		exec: func(context.Context) error {
			if down {
				return errDial
			}

			return nil
		},
	}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)

	var reporter segment.HealthReporter = prov

	assert.Equal(t, segment.Health{}, reporter.Health())

	require.Error(t, prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	assert.Equal(t, segment.Health{Failure: classUnavailable}, reporter.Health())

	down = false

	require.NoError(t, prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	assert.Equal(t, segment.Health{Ready: true}, reporter.Health())
}

// denyingKey is a store that refuses every command on a key with the prefix, as an ACL on a namespace does.
func denyingKey(prefix string) *fakeStore {
	return &fakeStore{reply: func(args []any) *fakeReply {
		for _, arg := range args[1:] {
			if key, _ := arg.(string); strings.HasPrefix(key, prefix) {
				return &fakeReply{err: serverError{msg: "NOPERM no permissions to access the key"}}
			}
		}

		return nil
	}}
}

func TestInitProbesEveryNamespace(t *testing.T) {
	t.Parallel()

	const (
		probe     = "init-probe"
		existsAud = "exists " + keyAud
		existsRes = "exists " + keyRes
	)

	two := map[string]redissegment.SegmentOptions{
		"a": {Key: keyAud}, "s": {Key: keyRes},
	}
	sameNamespace := map[string]redissegment.SegmentOptions{
		"a": {Key: keyAud}, "b": {Key: "audience:{b}"},
	}
	smis := func(key string) string { return "smismember " + key + " " + probe }
	script := " " + redissegment.Script + " 1 %s " + probe
	sha := " " + redissegment.ScriptSHA + " 1 %s " + probe

	// more namespaces than the bound: the first ones by name are probed
	many := map[string]redissegment.SegmentOptions{}
	wantMany := []string{cmdPing}

	for i := range redissegment.MaxInitProbes + 4 {
		key := fmt.Sprintf("ns%02d:{s%02d}", i, i)
		many[fmt.Sprintf("s%02d", i)] = redissegment.SegmentOptions{Key: key}

		if i < redissegment.MaxInitProbes {
			wantMany = append(wantMany, smis(key), "exists "+key)
		}
	}

	// both layouts: the cap is shared, and the first namespaces by name are probed
	mixed := map[string]redissegment.SegmentOptions{}
	wantMixed := make([]string, 1, 23)
	wantMixed[0] = cmdPing

	for i := range 10 {
		mixed[fmt.Sprintf("k%02d", i)] = redissegment.SegmentOptions{
			Layout: redissegment.LayoutKeys, Key: fmt.Sprintf("kp%02d:", i),
		}
		mixed[fmt.Sprintf("s%02d", i)] = redissegment.SegmentOptions{Key: fmt.Sprintf("sp%02d:{s%02d}", i, i)}
	}

	// by name: k00 to k09 first, then s00 to s05; the sets are sent before the keys
	for i := range 6 {
		key := fmt.Sprintf("sp%02d:{s%02d}", i, i)
		wantMixed = append(wantMixed, smis(key), "exists "+key)
	}

	for i := range 10 {
		wantMixed = append(wantMixed, fmt.Sprintf("exists kp%02d:%s", i, probe))
	}

	tests := []struct {
		store         *fakeStore
		opts          *redissegment.Options
		name          string
		wantMsg       string
		wantPipelines [][]string
	}{
		{
			name:  "two namespaces are both probed",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   two,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{
				cmdPing, smis(keyAud), existsAud, smis(keyRes), existsRes,
			}},
		},
		{
			name:  "segments of one namespace are probed once",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   sameNamespace,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{cmdPing, smis(keyAud), existsAud}},
		},
		{
			name:  "atomic probes the script on each namespace",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   two,
				Script:     true,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			wantPipelines: [][]string{{
				cmdPing,
				"eval_ro" + fmt.Sprintf(script, keyAud), "evalsha_ro" + fmt.Sprintf(sha, keyAud),
				"eval_ro" + fmt.Sprintf(script, keyRes), "evalsha_ro" + fmt.Sprintf(sha, keyRes),
			}},
		},
		{
			name:  "a namespace the client cannot read fails Init",
			store: denyingKey("restricted:"),
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Segments:   two,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantMsg: msgInit + "the command SMISMEMBER is not available: " + msgServer,
			wantPipelines: [][]string{{
				cmdPing, smis(keyAud), existsAud, smis(keyRes), existsRes,
			}},
		},
		{
			name:  "the cap is shared by the two layouts",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Atomic: new(false),
				Segments:   mixed,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{wantMixed},
		},
		{
			name:  "at most MaxInitProbes namespaces are probed",
			store: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Atomic: new(false),
				Segments:   many,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{wantMany},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := newProvider(t, tt.store, tt.opts)

			err := prov.Init(boundedCtx(t))

			if tt.wantMsg != "" {
				require.ErrorIs(t, err, redissegment.ErrServer)
				assert.Equal(t, tt.wantMsg, err.Error())
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantPipelines, tt.store.commands())
		})
	}
}

func TestInitChecksTheShapeOfTheReplies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		opts  *redissegment.Options
		reply func(args []any) *fakeReply
		name  string
	}{
		{
			name: "SMISMEMBER answers a string",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			reply: func(args []any) *fakeReply {
				if args[0] == cmdSMIsMember {
					return &fakeReply{value: "OK"}
				}

				return nil
			},
		},
		{
			name: "SMISMEMBER answers a list of the wrong length",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			reply: func(args []any) *fakeReply {
				if args[0] == cmdSMIsMember {
					return &fakeReply{value: []any{int64(0), int64(0)}}
				}

				return nil
			},
		},
		{
			name: "EXISTS answers a string",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			reply: func(args []any) *fakeReply {
				if args[0] == cmdExists {
					return &fakeReply{value: "yes"}
				}

				return nil
			},
		},
		{
			name: "the script answers a string",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Script:     true,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			reply: func(args []any) *fakeReply {
				if name, _ := args[0].(string); strings.HasPrefix(name, "eval") {
					return &fakeReply{value: "OK"}
				}

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := newProvider(t, &fakeStore{reply: tt.reply}, tt.opts)

			err := prov.Init(boundedCtx(t))

			require.ErrorIs(t, err, redissegment.ErrInit)
			require.ErrorIs(t, err, redissegment.ErrProtocol)
			assert.Equal(t, redissegment.Status{LastFailure: redissegment.ClassProtocol}, prov.Status())
		})
	}
}

func TestAnAtomicSetIsOneScriptWhateverItsSize(t *testing.T) {
	t.Parallel()

	const total = redissegment.MaxIDsPerCommand + 1

	lookups := make([]segment.Lookup, total)
	want := make([]segment.State, total)
	members := map[string]bool{}

	for i := range total {
		id := fmt.Sprintf("id%d", i)
		lookups[i] = lk(segBeta, id)
		members[id] = true
		want[i] = segment.Member
	}

	store := &fakeStore{sets: map[string]map[string]bool{keyBeta: members}}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Script:     true,
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
		},
	)

	require.NoError(t, prov.Contains(boundedCtx(t), lookups))
	assert.Equal(t, want, states(lookups))

	// the first call loads the script: one command by SHA, then one with the text
	pipelines := store.commands()
	require.Len(t, pipelines, 2)
	assert.Len(t, pipelines[0], 1, "one script for the set, not one per MaxIDsPerCommand ids")
	assert.Len(t, pipelines[1], 1)
}

func TestHealthFollowsTheStoreOperationsOnly(t *testing.T) {
	t.Parallel()

	down := false
	store := &fakeStore{
		sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
		exec: func(context.Context) error {
			if down {
				return errDial
			}

			return nil
		},
	}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)

	// a call that reaches no store operation neither makes the provider ready nor clears a failure
	require.NoError(t, prov.Contains(boundedCtx(t), []segment.Lookup{lk(segOther, idAlice)}))
	assert.Equal(t, redissegment.Status{}, prov.Status())

	down = true

	require.Error(t, prov.Contains(boundedCtx(t), []segment.Lookup{lk(segBeta, idAlice)}))

	failed := redissegment.Status{LastFailure: redissegment.ClassUnavailable}

	assert.Equal(t, failed, prov.Status())

	require.NoError(t, prov.Contains(boundedCtx(t), []segment.Lookup{lk(segOther, idAlice)}))
	assert.Equal(t, failed, prov.Status(), "a no-op call keeps the failure")

	// a successful Exists is a successful store operation
	down = false

	_, err := prov.Exists(boundedCtx(t), []string{segBeta})

	require.NoError(t, err)
	assert.Equal(t, redissegment.Status{Ready: true}, prov.Status())
}

func TestNegativeMaxIDBytesIsNamed(t *testing.T) {
	t.Parallel()

	_, err := redissegment.New(
		&fakeStore{},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			MaxIDBytes: -1,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			Timeout:    0,
			Script:     false,
		},
	)

	require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
	assert.Equal(t, "redis segment: invalid options: max id bytes must not be negative", err.Error())
}

func TestAParseErrorOfTheScriptRetryTrustsNothing(t *testing.T) {
	t.Parallel()

	var execs atomic.Int32

	store := &fakeStore{
		sets: failureSetBeta(),
		exec: func(context.Context) error {
			if execs.Add(1) == 2 { // the pipeline that sends the script again
				return errParse()
			}

			return nil
		},
		reply: func(args []any) *fakeReply {
			// the store has the script for the first set only
			if name, _ := args[0].(string); name == cmdEvalSHA && args[3] == keyChurned {
				return &fakeReply{err: serverError{msg: "NOSCRIPT No matching script"}}
			}

			return nil
		},
	}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Script:     true,
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
		},
	)
	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID)}

	err := prov.Contains(boundedCtx(t), lookups)

	require.ErrorIs(t, err, redissegment.ErrUnavailable)
	assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups))
	assert.Len(t, store.commands(), 2, "the script was sent again")
}

// slotOf is the cluster slot of a key: CRC16 (XMODEM) of the hash tag when the key has one, modulo 16384.
func slotOf(key string) uint16 {
	if start := strings.IndexByte(key, '{'); start >= 0 {
		if end := strings.IndexByte(key[start+1:], '}'); end > 0 {
			key = key[start+1 : start+1+end]
		}
	}

	var crc uint16

	for i := range len(key) {
		crc ^= uint16(key[i]) << 8

		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}

	return crc % 16384
}

func TestSlotOfMatchesTheReferenceValues(t *testing.T) {
	t.Parallel()

	// the reference value of the Redis cluster specification: CRC16("123456789") is 0x31C3
	assert.Equal(t, uint16(0x31C3%16384), slotOf("123456789"))
	assert.Equal(t, slotOf("beta"), slotOf("x{beta}y"), "the hash tag decides")
}

// generatedKey returns the key that the provider generates for a set segment: the one it sends in EXISTS.
func generatedKey(t *testing.T, name string) string {
	t.Helper()

	store := &fakeStore{}
	prov := newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown,
		Segments:   map[string]redissegment.SegmentOptions{name: {}},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Timeout:    0,
		Script:     false,
	})

	_, err := prov.Exists(boundedCtx(t), []string{name})
	require.NoError(t, err)

	cmds := store.commands()
	require.Len(t, cmds, 1)
	require.Len(t, cmds[0], 1)

	key, found := strings.CutPrefix(cmds[0][0], "exists ")
	require.True(t, found, cmds[0][0])

	return key
}

// TestTemporaryKeyIsInTheSlotOfTheSet pins the cluster rule of the swap: the temporary key of a set that is
// replaced with RENAME must be in the slot of the live key, which is what the hash tag of the generated key does.
func TestTemporaryKeyIsInTheSlotOfTheSet(t *testing.T) {
	t.Parallel()

	live := generatedKey(t, "beta")
	other := generatedKey(t, "alpha")

	require.Equal(t, "semaphore:segment:{beta}", live, "the key is generated with the name as the hash tag")

	tests := []struct {
		name     string
		temp     string
		wantSame bool
	}{
		{name: "the generated key and a temporary key with the same tag", temp: live + ":tmp", wantSame: true},
		{name: "another suffix with the same tag", temp: live + ":import:7", wantSame: true},
		{
			name:     "a temporary key without the tag lands elsewhere",
			temp:     strings.NewReplacer("{", "", "}", "").Replace(live) + ":tmp",
			wantSame: false,
		},
		{name: "two segments are in different slots", temp: other, wantSame: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantSame, slotOf(live) == slotOf(tt.temp))
		})
	}
}
