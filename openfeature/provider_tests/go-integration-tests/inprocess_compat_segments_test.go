//go:build !386

package integrationtests_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag/pkg"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	segCompatSet = "seg-compat"

	segFlagPlain       = "seg_plain"
	segFlagStaticSmall = "seg_static_small"
	segFlagStaticOver  = "seg_static_over"
	segFlagSnapSmall   = "seg_snap_small"
	segFlagSnapOver    = "seg_snap_over"
	segFlagLookup      = "seg_lookup"
	segFlagUnresolved  = "seg_unresolved"

	segKeySnapSmall    = "snap-small"
	segKeySnapSmallVer = "snap-small-ver"
	segKeySnapOver     = "snap-over"
	segKeySnapOverVer  = "snap-over-ver"
	segKeyLookup       = "lookup-seg"

	segMemberBob   = "bob"
	segMemberCarol = "carol"
	segMemberDave  = "dave"
	segMemberErin  = "erin"

	respMaxArgs       = 1 << 12
	respCRLF          = 2
	respBeforeMembers = 2
	respMinKeyArgs    = 2
	respMinSScanArgs  = 3
	respMinHMGetArgs  = 3
	respWrongArgs     = "-ERR wrong number of arguments\r\n"
	respNotFound      = "$-1\r\n"
)

const segCompatFlagsYAML = `
seg_plain:
  variations: {plain: plain}
  defaultRule: {variation: plain}
seg_static_small:
  variations: {on: on, off: off}
  targeting:
    - {query: 'targetingKey in segment("static-small")', variation: on}
  defaultRule: {variation: off}
seg_static_over:
  variations: {on: on, off: off}
  targeting:
    - {query: 'targetingKey in segment("static-over")', variation: on}
  defaultRule: {variation: off}
seg_snap_small:
  variations: {on: on, off: off}
  targeting:
    - {query: 'targetingKey in segment("snap-small")', variation: on}
  defaultRule: {variation: off}
seg_snap_over:
  variations: {on: on, off: off}
  targeting:
    - {query: 'targetingKey in segment("snap-over")', variation: on}
  defaultRule: {variation: off}
seg_lookup:
  variations: {on: on, off: off}
  targeting:
    - {query: 'targetingKey in segment("lookup-seg")', variation: on}
  defaultRule: {variation: off}
seg_unresolved:
  variations: {on: on, off: off}
  targeting:
    - {query: 'targetingKey in segment("missing-seg")', variation: on}
  defaultRule: {variation: off}
`

const segCompatSegmentsYAML = `apiVersion: semaphore/v1
kind: Segments
segments:
  - name: static-small
    members: [alice]
  - name: static-over
    members: [alice, bob, carol]
  - name: snap-small
    connection: audiences
    mode: snapshot
    key: snap-small
    version: {key: snap-small-ver, interval: 100ms}
  - name: snap-over
    connection: audiences
    mode: snapshot
    key: snap-over
    version: {key: snap-over-ver, interval: 100ms}
  - name: lookup-seg
    connection: audiences
    mode: lookup
    key: lookup-seg
`

var errRESPProtocol = errors.New("invalid RESP command")

type respSession struct {
	queue [][]string
	inTx  bool
}

// respStub is a minimal loopback Valkey/Redis server for real-provider snapshot and lookup compatibility tests.
type respStub struct {
	sets      map[string]map[string]bool
	values    map[string]string
	listener  net.Listener
	conns     map[net.Conn]struct{}
	accepting sync.WaitGroup
	serving   sync.WaitGroup
	mu        sync.Mutex
}

func startRESPStub(t *testing.T) *respStub {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	stub := &respStub{
		sets:     map[string]map[string]bool{},
		values:   map[string]string{},
		listener: listener,
		conns:    map[net.Conn]struct{}{},
	}

	stub.accepting.Go(stub.accept)

	t.Cleanup(func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = listener.Close()

		stub.accepting.Wait()

		stub.mu.Lock()
		for conn := range stub.conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
		stub.mu.Unlock()
		stub.serving.Wait()
	})

	return stub
}

func (s *respStub) address() string { return s.listener.Addr().String() }

func (s *respStub) setMembers(key string, members ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	set := make(map[string]bool, len(members))
	for _, member := range members {
		set[member] = true
	}

	s.sets[key] = set
}

func (s *respStub) setValue(key, val string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.values[key] = val
}

func (s *respStub) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.serving.Go(func() { s.serve(conn) })
	}
}

func (s *respStub) serve(conn net.Conn) {
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)
	sess := &respSession{}

	for {
		args, err := readRESPCommand(reader)
		if err != nil {
			return
		}

		reply := s.dispatch(sess, args)

		_, err = io.WriteString(conn, reply)
		if err != nil {
			return
		}
	}
}

func (s *respStub) dispatch(sess *respSession, args []string) string {
	name := strings.ToUpper(args[0])

	switch {
	case name == "MULTI":
		sess.inTx = true
		sess.queue = nil

		return "+OK\r\n"
	case name == "EXEC":
		return s.execTx(sess)
	case sess.inTx:
		sess.queue = append(sess.queue, args)

		return "+QUEUED\r\n"
	default:
		return s.reply(name, args)
	}
}

func (s *respStub) execTx(sess *respSession) string {
	if !sess.inTx {
		return "-ERR EXEC without MULTI\r\n"
	}

	queue := sess.queue
	sess.inTx = false
	sess.queue = nil

	s.mu.Lock()
	defer s.mu.Unlock()

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(queue)) + "\r\n")

	for _, cmd := range queue {
		_, _ = out.WriteString(s.replyLocked(strings.ToUpper(cmd[0]), cmd))
	}

	return out.String()
}

func (s *respStub) reply(name string, args []string) string {
	switch name {
	case "HELLO":
		if len(args) > 1 && args[1] == "2" {
			return "*2\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n"
		}

		return "%1\r\n+server\r\n+valkey\r\n"
	case "CLIENT", "SELECT", "AUTH":
		return "+OK\r\n"
	case "CLUSTER":
		return "-ERR This instance has cluster support disabled\r\n"
	case "PING":
		return "+PONG\r\n"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.replyLocked(name, args)
}

func (s *respStub) replyLocked(name string, args []string) string {
	switch name {
	case "GET":
		return s.cmdGetLocked(args)
	case "EXISTS":
		return s.cmdExistsLocked(args)
	case "SCARD":
		return s.cmdScardLocked(args)
	case "SMISMEMBER":
		return s.cmdSMIsMemberLocked(args)
	case "SSCAN":
		return s.cmdSScanLocked(args)
	case "HMGET":
		return cmdHMGetEmpty(args)
	default:
		return "-ERR unknown command\r\n"
	}
}

func (s *respStub) cmdGetLocked(args []string) string {
	if len(args) < respMinKeyArgs {
		return respWrongArgs
	}

	val, found := s.values[args[1]]
	if !found {
		return respNotFound
	}

	return respBulk(val)
}

func (s *respStub) cmdExistsLocked(args []string) string {
	if len(args) < respMinKeyArgs {
		return respWrongArgs
	}

	_, inSets := s.sets[args[1]]
	_, inVals := s.values[args[1]]

	if inSets || inVals {
		return ":1\r\n"
	}

	return ":0\r\n"
}

func (s *respStub) cmdScardLocked(args []string) string {
	if len(args) < respMinKeyArgs {
		return respWrongArgs
	}

	return ":" + strconv.Itoa(len(s.sets[args[1]])) + "\r\n"
}

func (s *respStub) cmdSMIsMemberLocked(args []string) string {
	if len(args) <= respBeforeMembers {
		return respWrongArgs
	}

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-respBeforeMembers) + "\r\n")

	set := s.sets[args[1]]
	for _, member := range args[respBeforeMembers:] {
		if set[member] {
			_, _ = out.WriteString(":1\r\n")
		} else {
			_, _ = out.WriteString(":0\r\n")
		}
	}

	return out.String()
}

func (s *respStub) cmdSScanLocked(args []string) string {
	if len(args) < respMinSScanArgs {
		return respWrongArgs
	}

	members := slices.Sorted(maps.Keys(s.sets[args[1]]))

	var out strings.Builder

	_, _ = out.WriteString("*2\r\n" + respBulk("0") + "*" + strconv.Itoa(len(members)) + "\r\n")

	for _, member := range members {
		_, _ = out.WriteString(respBulk(member))
	}

	return out.String()
}

func cmdHMGetEmpty(args []string) string {
	if len(args) < respMinHMGetArgs {
		return respWrongArgs
	}

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-respBeforeMembers) + "\r\n")

	for range args[respBeforeMembers:] {
		_, _ = out.WriteString(respNotFound)
	}

	return out.String()
}

func respBulk(value string) string {
	return "$" + strconv.Itoa(len(value)) + "\r\n" + value + "\r\n"
}

func readRESPCommand(reader *bufio.Reader) ([]string, error) {
	count, err := readRESPLength(reader, "*")
	if err != nil || count < 1 {
		return nil, fmt.Errorf("RESP header: %w", errors.Join(err, errRESPProtocol))
	}

	args := make([]string, 0, count)

	for range count {
		size, sizeErr := readRESPLength(reader, "$")
		if sizeErr != nil {
			return nil, sizeErr
		}

		buf := make([]byte, size+respCRLF)

		_, readErr := io.ReadFull(reader, buf)
		if readErr != nil {
			return nil, fmt.Errorf("RESP argument: %w", readErr)
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

func readRESPLength(reader *bufio.Reader, prefix string) (int, error) {
	raw, err := reader.ReadSlice('\n')
	if err != nil {
		return 0, fmt.Errorf("RESP line: %w", errors.Join(err, errRESPProtocol))
	}

	trimmed, found := strings.CutPrefix(string(raw), prefix)

	size, convErr := strconv.Atoi(strings.TrimSpace(trimmed))
	if !found || convErr != nil || size < 0 || size > respMaxArgs {
		return 0, fmt.Errorf("RESP length: %w", errRESPProtocol)
	}

	return size, nil
}

func writeSegCompatStore(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()

	put := func(key, content string) {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), ofrepDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), []byte(content), ofrepFileMode))
	}

	put("flags/seg.yaml", segCompatFlagsYAML)
	put("segments/seg.yaml", segCompatSegmentsYAML)
	put("flagsets/seg.yaml",
		"name: "+segCompatSet+"\n"+
			"apiKeys: ["+ofrepAPIKey+"]\n"+
			"flags:\n  - {key: flags/seg.yaml}\n"+
			"segments:\n  - {key: segments/seg.yaml}\n")

	return dir
}

func startSegCompatRelay(t *testing.T, stubAddr string) string {
	t.Helper()

	store := writeSegCompatStore(t)

	var lastErr error

	for range ofrepStartTries {
		port, opsPort := freeLoopbackPortPair(t)
		cfg := fmt.Sprintf(`version: 2
server:
  inProcessEvaluation:
    enabled: true
    maxInlinedSegmentSize: {ids: 2, bytes: 64KiB}
    maxInlinedFlagBytes: 256KiB
    maxInlinedFlagSetBytes: 8MiB
  listeners:
    - {name: api, address: "127.0.0.1:%d"}
    - {name: ops, address: "127.0.0.1:%d", role: ops}
observability:
  logging: {level: info, format: json}
connections:
  control: {type: file, path: %q}
  audiences: {type: valkey, addresses: [%q], forceSingleClient: true}
flagSets:
  sources:
    - {connection: control, prefix: flagsets/}
  pollInterval: 1h
`, port, opsPort, store, stubAddr)

		cfgPath := filepath.Join(t.TempDir(), "bootstrap.yaml")
		require.NoError(t, os.WriteFile(cfgPath, []byte(cfg), ofrepFileMode))

		baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
		opsURL := fmt.Sprintf("http://127.0.0.1:%d", opsPort)

		lastErr = runOFREPRelay(t, cfgPath, baseURL, opsURL)
		if lastErr == nil {
			return baseURL
		}
	}

	require.NoError(t, lastErr)

	return ""
}

func newSegCompatClient(
	t *testing.T, baseURL, domain string, evalType gofeatureflag.EvaluationType,
) *openfeature.Client {
	t.Helper()

	provider, err := gofeatureflag.NewProvider(gofeatureflag.ProviderOptions{
		Endpoint:                     baseURL,
		APIKey:                       ofrepAPIKey,
		EvaluationType:               evalType,
		FlagChangePollingInterval:    extrasChangeEach,
		DataCollectorCollectInterval: extrasFlushEvery,
	})
	require.NoError(t, err)
	require.NoError(t, openfeature.SetNamedProviderAndWait(domain, provider))

	t.Cleanup(func() { shutdownProvider(t, provider) })

	return openfeature.NewClient(domain)
}

// TestCompat_SegmentsAndBounds verifies real GO Feature Flag in-process and remote providers against a relay with a
// live RESP segment store: static and snapshot segments within the bound are inlined, segments over the bound, lookup
// segments and unresolved segments are refused per flag, and snapshot refreshes propagate to the in-process provider
// (including crossing the configured bound).
//
//nolint:tparallel // SnapshotRefreshFollowsMembersAndBounds mutates snap-small after InitialEvaluation finishes
func TestCompat_SegmentsAndBounds(t *testing.T) {
	t.Parallel()

	stub := startRESPStub(t)
	stub.setMembers(segKeySnapSmall, memberKey)
	stub.setValue(segKeySnapSmallVer, "1")
	stub.setMembers(segKeySnapOver, memberKey, segMemberBob, segMemberCarol)
	stub.setValue(segKeySnapOverVer, "1")
	stub.setMembers(segKeyLookup, memberKey)

	baseURL := startSegCompatRelay(t, stub.address())
	inProc := newSegCompatClient(t, baseURL, t.Name()+"-inproc", gofeatureflag.EvaluationTypeInProcess)
	remote := newSegCompatClient(t, baseURL, t.Name()+"-remote", gofeatureflag.EvaluationTypeRemote)

	runInitialSegmentRows(t, remote, inProc)
	runSnapshotRefreshRows(t, stub, remote, inProc)
}

func runInitialSegmentRows(t *testing.T, remote, inProc *openfeature.Client) {
	t.Helper()

	remoteOn := compatAnswer{Value: "on", Reason: openfeature.TargetingMatchReason}
	remoteOff := compatAnswer{Value: valueOff, Reason: openfeature.TargetingMatchReason}
	procDefaultOff := compatAnswer{Value: valueOff, Reason: openfeature.DefaultReason}
	procRefused := refusedAnswer(kindString)
	plainAnswer := compatAnswer{Value: "plain", Reason: openfeature.StaticReason}

	tests := []struct {
		name       string
		flag       string
		key        string
		wantRemote compatAnswer
		wantProc   compatAnswer
	}{
		{name: "plain flag", flag: segFlagPlain, key: memberKey, wantRemote: plainAnswer, wantProc: plainAnswer},
		{
			name: "static small member", flag: segFlagStaticSmall, key: memberKey,
			wantRemote: remoteOn, wantProc: remoteOn,
		},
		{
			name: "static small non-member", flag: segFlagStaticSmall, key: segMemberDave,
			wantRemote: remoteOff, wantProc: procDefaultOff,
		},
		{
			name: "static over bound member", flag: segFlagStaticOver, key: memberKey,
			wantRemote: remoteOn, wantProc: procRefused,
		},
		{
			name: "static over bound non-member", flag: segFlagStaticOver, key: segMemberDave,
			wantRemote: remoteOff, wantProc: procRefused,
		},
		{
			name: "snapshot small member", flag: segFlagSnapSmall, key: memberKey,
			wantRemote: remoteOn, wantProc: remoteOn,
		},
		{
			name: "snapshot small non-member", flag: segFlagSnapSmall, key: segMemberDave,
			wantRemote: remoteOff, wantProc: procDefaultOff,
		},
		{
			name: "snapshot over bound member", flag: segFlagSnapOver, key: memberKey,
			wantRemote: remoteOn, wantProc: procRefused,
		},
		{
			name: "snapshot over bound non-member", flag: segFlagSnapOver, key: segMemberDave,
			wantRemote: remoteOff, wantProc: procRefused,
		},
		{
			name: "lookup member", flag: segFlagLookup, key: memberKey,
			wantRemote: remoteOn, wantProc: procRefused,
		},
		{
			name: "lookup non-member", flag: segFlagLookup, key: segMemberDave,
			wantRemote: remoteOff, wantProc: procRefused,
		},
		{
			name: "unresolved", flag: segFlagUnresolved, key: memberKey,
			wantRemote: remoteOff, wantProc: procRefused,
		},
	}

	t.Run("InitialEvaluation", func(t *testing.T) {
		for idx := range tests {
			testCase := &tests[idx]
			t.Run(testCase.name, func(t *testing.T) {
				ctx := openfeature.NewEvaluationContext(testCase.key, nil)

				assert.Equal(t, testCase.wantRemote, answer(t, remote, kindString, testCase.flag, ctx), "remote")
				assert.Equal(t, testCase.wantProc, answer(t, inProc, kindString, testCase.flag, ctx), "in process")
			})
		}
	})
}

func runSnapshotRefreshRows(t *testing.T, stub *respStub, remote, inProc *openfeature.Client) {
	t.Helper()

	remoteOn := compatAnswer{Value: "on", Reason: openfeature.TargetingMatchReason}
	procRefused := refusedAnswer(kindString)
	plainAnswer := compatAnswer{Value: "plain", Reason: openfeature.StaticReason}

	t.Run("SnapshotRefreshFollowsMembersAndBounds", func(t *testing.T) {
		stub.setMembers(segKeySnapSmall, memberKey, segMemberDave)
		stub.setValue(segKeySnapSmallVer, "2")

		daveCtx := openfeature.NewEvaluationContext(segMemberDave, nil)

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			assert.Equal(collect, remoteOn, answer(t, remote, kindString, segFlagSnapSmall, daveCtx), "remote")
			assert.Equal(collect, remoteOn, answer(t, inProc, kindString, segFlagSnapSmall, daveCtx), "in process")
		}, extrasWait, extrasPollEvery)

		stub.setMembers(segKeySnapSmall, memberKey, segMemberDave, segMemberErin)
		stub.setValue(segKeySnapSmallVer, "3")

		aliceCtx := openfeature.NewEvaluationContext(memberKey, nil)
		erinCtx := openfeature.NewEvaluationContext(segMemberErin, nil)

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			assert.Equal(collect, remoteOn, answer(t, remote, kindString, segFlagSnapSmall, erinCtx), "remote erin")
			assert.Equal(collect, procRefused, answer(t, inProc, kindString, segFlagSnapSmall, aliceCtx), "proc alice")
			assert.Equal(collect, procRefused, answer(t, inProc, kindString, segFlagSnapSmall, erinCtx), "proc erin")
		}, extrasWait, extrasPollEvery)

		assert.Equal(t, plainAnswer, answer(t, remote, kindString, segFlagPlain, aliceCtx), "remote plain")
		assert.Equal(t, plainAnswer, answer(t, inProc, kindString, segFlagPlain, aliceCtx), "in process plain")
	})
}
