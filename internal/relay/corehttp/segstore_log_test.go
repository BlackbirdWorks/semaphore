package corehttp_test

import (
	"cmp"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/untrustedtls"
)

const (
	checkFailed = "connection check failed"
	checkPassed = "connection check passed"
)

// storeLoginB64 is the login text of the store, in base64: the text itself never appears in the source.
const storeLoginB64 = "bG9naW4tb2YtdGhlLXN0b3Jl"

// storeRow is one row of the table of the check line of a segment store.
type storeRow struct {
	tune      func(*dialtest.Stub)
	address   func(t *testing.T) string
	name      string
	wantLine  string
	wantError string
	connect   string
	tls       bool
}

func storeLogin(t *testing.T) string {
	t.Helper()

	raw, err := base64.StdEncoding.DecodeString(storeLoginB64)
	require.NoError(t, err)

	return string(raw)
}

// storeLogRig is a relay with one lookup segment on the connection staleConnectionName, and the logs of its core.
func storeLogRig(t *testing.T, address string, tlsOn bool, connect string) (*v2, *slogutil.ObservedLogs) {
	t.Helper()

	tlsText := ""
	if tlsOn {
		tlsText = ", tls: {enable: true}"
	}

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	rig := newV2With(t, &v2Options{
		logger: logger, extra: resolverSection, cold: true,
		connections: "  audiences: {type: valkey, addresses: [\"" + address +
			"\"], forceSingleClient: true, lookupTimeout: 10s, timeouts: {connect: " + connect + "}" + tlsText + "}\n",
	})
	rig.flags[dynFlagsObject] = []byte(joinFlags)
	rig.segments = map[string][]byte{
		segObjectName: []byte(segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: lookup\n" +
			"    key: aud\n" + joinNoCache),
	}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	return rig, logs
}

// lineOf is the line of the test connection with the message: a connection is checked once for each use.
func lineOf(logs *slogutil.ObservedLogs, message string) map[string]any {
	for _, entry := range logs.FilterMessage(message).All() {
		if fields := entry.ContextMap(); fields["connection"] == staleConnectionName {
			return fields
		}
	}

	return nil
}

// The startup check of a segment store reports what the relay's own connect and probe found: one line, with the
// class of
// the failure told apart (refused, dns, auth), and never the password.
func TestSegmentStoreCheckLine(t *testing.T) {
	t.Parallel()

	refused := testhelpers.RefusedAddr(t)

	tests := []storeRow{
		{name: "working", wantLine: checkPassed},
		{
			name: "no permission to read", wantLine: checkFailed, wantError: "permission",
			tune: func(stub *dialtest.Stub) {
				stub.FailCommand(
					"SMISMEMBER",
					"-NOPERM this user has no permissions to run the 'smismember' command\r\n",
				)
			},
		},
		{
			name:      "refused",
			connect:   "2s",
			address:   func(*testing.T) string { return refused },
			wantLine:  checkFailed,
			wantError: string(connectcheck.ClassRefused),
		},
		{
			name: "dns", address: func(*testing.T) string { return "no-such-host.invalid:6379" },
			wantLine: checkFailed, wantError: "dns", connect: "2s",
		},
		{
			name:      "certificate the client does not trust",
			wantLine:  checkFailed,
			wantError: "tls",
			tls:       true,
			address: func(t *testing.T) string {
				t.Helper()

				return untrustedtls.Serve(t)
			},
		},
		{
			// the dial bound ends a dial that nobody answers: the class is timeout, not other
			name: "server that never answers", wantLine: checkFailed, wantError: "timeout", connect: "200ms",
			address: func(t *testing.T) string {
				t.Helper()

				silent, listenErr := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
				require.NoError(t, listenErr)
				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = silent.Close() })

				return silent.Addr().String()
			},
		},
		{
			name: "wrong credentials", wantLine: checkFailed, wantError: "auth",
			address: func(t *testing.T) string {
				t.Helper()

				stub := dialtest.StartStub(t, nil, nil)
				stub.RequireAuth("", storeLogin(t))

				return stub.Address()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.run(t)
		})
	}
}

// The state of a segment store is told when it changes, not for every lookup: the first answer once, a store that
// starts failing once however many lookups fail, and its recovery once with the number of failures.
func TestSegmentStoreStateLines(t *testing.T) {
	t.Parallel()

	const failures = 1000

	stub := dialtest.StartStub(t, nil, nil)
	stub.PutSet("aud", "alice")

	rig, logs := storeLogRig(t, stub.Address(), false, "10s")

	// what the test saw, for the dump of a failed run
	codes := map[int]int{}
	sent := 0

	t.Cleanup(func() {
		if t.Failed() {
			dumpStoreRun(t, rig, logs, stub, sent, codes)
		}
	})

	// the first lookup must meet a connected store: a lookup that comes first is answered "not connected" at once and
	// writes no line, and the first answer then comes from a later lookup
	require.Eventually(t, func() bool {
		stores := rig.core.Status().Segments.Stores

		return len(stores) == 1 && stores[0].State == storeConnected
	}, waitBound, 20*time.Millisecond)

	ofrepValue(t, rig, "one-flag", "alice")
	assert.Len(t, logs.FilterMessage("a segment store answered its first lookup").All(), 1)

	// the start check has written its line: from then on the state lines tell the failures
	require.Eventually(t, func() bool {
		return lineOf(logs, checkPassed) != nil || lineOf(logs, checkFailed) != nil ||
			lineOf(logs, "connection check skipped: nothing uses the connection") != nil
	}, waitBound, 20*time.Millisecond)

	stub.FailInExec("SMISMEMBER", "-ERR boom\r\n")

	for i := range failures {
		code, _ := ofrepValue(t, rig, "one-flag", fmt.Sprintf("key-%d", i))
		codes[code]++
		sent++
	}

	warns := logs.FilterMessageSnippet("a segment store is failing").All()
	require.Len(t, warns, 1)

	got := warns[0].ContextMap()
	assert.Equal(t, staleConnectionName, got["connection"])
	assert.Equal(t, "other", got["error"])

	stub.FailInExec("SMISMEMBER", "")
	ofrepValue(t, rig, "one-flag", "alice")

	recovered := logs.FilterMessage("a segment store recovered").All()
	require.Len(t, recovered, 1)
	assert.Equal(t, int64(failures), recovered[0].ContextMap()["failed"])
	assert.Len(t, logs.FilterMessageSnippet("a segment store is failing").All(), 1)
}

// dumpStoreRun tells, for a failed run, what the relay logged and what the store saw: every log line in order, the
// lookups the test sent and the status codes it got, the commands of the stub and the segments status of the core.
func dumpStoreRun(
	t *testing.T, rig *v2, logs *slogutil.ObservedLogs, stub *dialtest.Stub, sent int, codes map[int]int,
) {
	t.Helper()

	reads := 0

	for _, args := range stub.Commands() {
		if len(args) > 0 && strings.EqualFold(args[0], "SMISMEMBER") {
			reads++
		}
	}

	t.Logf("relay log lines of the run, in order:\n%s", logs.Dump())
	t.Logf("lookups sent in the loop: %d, status codes seen: %v, SMISMEMBER commands the stub received: %d",
		sent, codes, reads)
	t.Logf("segments status of the core: %+v", rig.core.Status().Segments)
}

// run starts a relay with a store as the row says and checks the line of its check.
func (tt *storeRow) run(t *testing.T) {
	t.Helper()

	var address string

	if tt.address != nil {
		address = tt.address(t)
	} else {
		stub := dialtest.StartStub(t, nil, nil)
		stub.PutSet("aud", "alice")

		if tt.tune != nil {
			tt.tune(stub)
		}

		address = stub.Address()
	}

	rig, logs := storeLogRig(t, address, tt.tls, cmp.Or(tt.connect, "10s"))

	// the first evaluation makes the connection needed
	ofrepValue(t, rig, "one-flag", "alice")

	require.Eventually(
		t,
		func() bool { return lineOf(logs, tt.wantLine) != nil },
		waitBound,
		20*time.Millisecond,
	)

	got := lineOf(logs, tt.wantLine)
	delete(got, "duration")
	// a store that is not routeable yet is tried again until the bound: the one line tells how often
	assert.Positive(t, got["attempts"])
	delete(got, "attempts")

	want := map[string]any{
		"component":     "connectioncheck",
		"connection":    staleConnectionName,
		"kind":          "valkey",
		"endpoint":      address,
		"checked":       "connect,login,commands",
		"use":           "segments",
		"segments":      "audience",
		"segmentsBound": int64(1),
	}

	if tt.wantError != "" {
		want["error"] = tt.wantError
		want["cause"] = got["cause"]
		assert.NotEmpty(t, got["cause"])
	}

	assert.Equal(t, want, got)

	// a connection that only segments use has one check line, not one of the flag source as well
	total := 0

	for _, message := range []string{checkPassed, checkFailed} {
		for _, entry := range logs.FilterMessage(message).All() {
			if entry.ContextMap()["connection"] == staleConnectionName {
				total++
			}
		}
	}

	assert.Equal(t, 1, total)

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, storeLogin(t))

		for _, value := range entry.ContextMap() {
			assert.NotContains(t, fmt.Sprint(value), storeLogin(t))
		}
	}
}
