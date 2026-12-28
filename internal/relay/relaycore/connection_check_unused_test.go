package relaycore_test

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

const (
	// longConnect makes the bound of a check longer than the test waits: the summary line arrives only when no check
	// waits for its bound.
	longConnect = ", timeouts: {connect: 10m}"

	passedLine      = "connection check passed"
	failedLine      = "connection check failed"
	onePassed       = "passed=1 failed=0 skipped=0"
	twoPassed       = "passed=2 failed=0 skipped=0"
	onReplica       = "connection=replica"
	onStore         = "connection=usagestore"
	warnLevel       = "level=WARN"
	byUsage         = "exporter=usage"
	useExporterAttr = "use=exporter"

	loading = "LOADING the dataset is being loaded"
	noPerm  = "NOPERM this user has no permissions to run the command"

	exporterOnly = "  usage: {kind: valkey, connection: usagestore, eventType: usage, flushInterval: 1h}\n"
	withReader   = "  usage: {kind: valkey, connection: usagestore, readConnection: replica, eventType: usage, " +
		"flushInterval: 1h}\n"
	redisExporter = "  usage: {kind: redis, connection: usagestore, readConnection: replica, eventType: usage, " +
		"flushInterval: 1h}\n"
)

type connectionCheckRow struct {
	// denyStore are the commands that the store usagestore refuses, with the reply text.
	denyStore map[string]string
	// pingReplica is the reply to the first PING of the connection replica.
	pingReplica string
	// kind is the type of the connections usagestore and replica, valkey when empty.
	kind string
	// startup is written on the connection usagestore.
	startup     string
	exporter    string
	wantSummary string
	// wantLines are texts that one line of the log holds together.
	wantLines [][]string
	wantWarns int
	// closed closes the store before the start: a dial of it is refused.
	closed bool
	// segments makes a flag set use a segment of usagestore.
	segments bool
}

// The start of the relay tells for each use of a connection whether it connects: an exporter is a use, through its
// connection and through its readConnection. A connection that nothing uses is skipped at once and never warned about.
func TestCore_ConnectionChecksOfAnExporterOnlyConnection(t *testing.T) {
	t.Parallel()

	tests := map[string]connectionCheckRow{
		"exporter only, up": {
			exporter: exporterOnly, wantSummary: onePassed,
			wantLines: [][]string{{passedLine, useExporterAttr, byUsage, onStore}},
		},
		"exporter only, down": {
			exporter: exporterOnly, denyStore: map[string]string{"MULTI": loading},
			wantSummary: "passed=0 failed=1 skipped=0", wantWarns: 1,
			wantLines: [][]string{
				{warnLevel, failedLine, useExporterAttr, byUsage, onStore},
			},
		},
		"startup skip written out": {
			exporter: exporterOnly, startup: ", startup: skip", wantSummary: onePassed,
			wantLines: [][]string{{passedLine, useExporterAttr}},
		},
		"readConnection up": {
			exporter: withReader, wantSummary: twoPassed,
			wantLines: [][]string{{passedLine, useExporterAttr, onReplica, "checked=connect"}},
		},
		"readConnection down": {
			exporter: withReader, pingReplica: loading,
			wantSummary: "passed=1 failed=1 skipped=0", wantWarns: 1,
			wantLines: [][]string{
				{warnLevel, failedLine, useExporterAttr, byUsage, onReplica},
			},
		},
		"readConnection user without PING": {
			exporter: withReader, pingReplica: noPerm,
			wantSummary: twoPassed,
		},
		"redis readConnection down": {
			kind: bootstrap.TypeRedis, exporter: redisExporter, pingReplica: loading,
			wantSummary: "passed=1 failed=1 skipped=0", wantWarns: 1,
			wantLines: [][]string{{warnLevel, useExporterAttr, onReplica}},
		},
		"redis readConnection user without PING": {
			kind: bootstrap.TypeRedis, exporter: redisExporter, pingReplica: noPerm,
			wantSummary: twoPassed,
		},
		"segments and an exporter": {
			exporter: exporterOnly, segments: true, wantSummary: twoPassed,
			wantLines: [][]string{
				{passedLine, "use=segments", onStore, "segmentsBound=1"},
				{passedLine, useExporterAttr, onStore},
			},
		},
		"nothing uses the connection": {wantSummary: "passed=0 failed=0 skipped=1"},
		"nothing uses the connection, startup skip written out": {
			startup: ", startup: skip", closed: true,
			wantSummary: "passed=0 failed=0 skipped=1",
		},
	}

	for name, row := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			runConnectionCheckRow(t, &row)
		})
	}
}

func runConnectionCheckRow(t *testing.T, row *connectionCheckRow) {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "segments"), 0o750))

	flagSet := setFileOne

	if row.segments {
		put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
			"  - {name: audience, connection: usagestore, mode: lookup}\n"))

		flagSet += "segments:\n  - {key: segments/s.yaml}\n"
	}

	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(flagSet))

	clockAt := func() time.Time { return time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC) }
	store, replica := valkeyfake.Start(t, clockAt), valkeyfake.Start(t, clockAt)

	for command, reply := range row.denyStore {
		store.Deny(reply, command)
	}

	if row.pingReplica != "" {
		replica.InjectPingReply(row.pingReplica)
	}

	if row.closed {
		store.Close()
	}

	kind := row.kind
	if kind == "" {
		kind = bootstrap.TypeValkey
	}

	connection := func(name, addr, extra string) string {
		single := ", forceSingleClient: true"
		if kind == bootstrap.TypeRedis {
			single = ""
		}

		return "  " + name + ": {type: " + kind + ", addresses: [\"" + addr + "\"]" + single + longConnect + extra + "}\n"
	}

	doc := "version: 2\nconnections:\n  src: {type: file, path: \"" + dir + "\"}\n" +
		connection("usagestore", store.Addr(), row.startup)
	if strings.Contains(row.exporter, "readConnection") {
		doc += connection("replica", replica.Addr(), "")
	}

	doc += quietTail("    - {connection: src, prefix: flagsets/}\n", "") + row.exporter

	opts := secretOptions(nil)
	deps, harness := newDeps(t, opts)
	deps.NoConnectionChecks = false

	logs := &syncBuffer{}
	deps.Logger = slog.New(slog.NewTextHandler(logs, nil))

	harness.start(t, parse(t, doc, opts), deps)

	require.Eventually(t, func() bool {
		return strings.Contains(logs.String(), "connections checked")
	}, waitBound, time.Millisecond, logs.String())

	got := logs.String()
	assert.Contains(t, got, row.wantSummary, got)
	assert.Equal(t, row.wantWarns, strings.Count(got, failedLine), got)

	for _, want := range row.wantLines {
		assert.True(t, hasLine(got, want), "no line with %v in:\n%s", want, got)
	}

	// a failed check never stops the relay
	assert.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, _ := harness.value("key-one")
		assert.EqualValues(collect, 1, got)
	}, waitBound, time.Millisecond)
}

// hasLine is true when one line of the log holds all the texts.
func hasLine(log string, texts []string) bool {
	for line := range strings.Lines(log) {
		found := 0

		for _, text := range texts {
			if strings.Contains(line, text) {
				found++
			}
		}

		if found == len(texts) {
			return true
		}
	}

	return false
}
