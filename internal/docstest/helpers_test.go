package docstest_test

import (
	"bytes"
	"context"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	docsRoot    = "../../docs"
	gettingPage = docsRoot + "/relay-proxy/getting-started.md"
	// gettingFilePage is the variant of the page that needs no emulator.
	gettingFilePage = docsRoot + "/relay-proxy/getting-started-file-store.md"

	markerPrefix = "<!-- docs-test: "
	markerRun    = "run"
	langYAML     = "yaml"
	langShell    = "shell"
	markerOutput = "output"
)

// fence is a fenced code block of a Markdown page.
type fence struct {
	page   string
	lang   string
	marker string
	body   string
	line   int
}

func (f fence) name() string { return f.page + ":" + strconv.Itoa(f.line) }

// fences returns the fenced blocks of a page, with the docs-test marker on the line before each.
func fences(t *testing.T, path string) []fence {
	t.Helper()

	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	var out []fence

	lines := strings.Split(string(raw), "\n")
	marker := ""

	for i := 0; i < len(lines); i++ {
		line := lines[i]

		if rest, found := strings.CutPrefix(line, markerPrefix); found {
			marker = strings.TrimSuffix(strings.TrimSpace(rest), " -->")

			continue
		}

		lang, isFence := strings.CutPrefix(line, "```")
		if !isFence || lang == "" {
			if strings.TrimSpace(line) != "" {
				marker = ""
			}

			continue
		}

		start := i + 1

		var body []string

		for i++; i < len(lines) && !strings.HasPrefix(lines[i], "```"); i++ {
			body = append(body, lines[i])
		}

		out = append(out, fence{
			page: path, lang: strings.TrimSpace(lang), marker: marker, body: strings.Join(body, "\n"), line: start,
		})
		marker = ""
	}

	return out
}

// pages lists the Markdown pages of the documentation, without the installed packages.
func pages(t *testing.T) []string {
	t.Helper()

	var out []string

	err := filepath.WalkDir(docsRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if entry.IsDir() && entry.Name() == "node_modules" {
			return filepath.SkipDir
		}

		if !entry.IsDir() && strings.HasSuffix(path, ".md") {
			out = append(out, path)
		}

		return nil
	})
	require.NoError(t, err)

	return out
}

// heredocs returns the bodies of the here-documents of a shell block that end with the given delimiter.
func heredocs(script, delimiter string) []string {
	var out []string

	lines := strings.Split(script, "\n")

	for i := 0; i < len(lines); i++ {
		if !strings.Contains(lines[i], "<<'"+delimiter+"'") {
			continue
		}

		var body []string

		for i++; i < len(lines) && lines[i] != delimiter; i++ {
			body = append(body, lines[i])
		}

		out = append(out, strings.Join(body, "\n")+"\n")
	}

	return out
}

const (
	// pipeWait is how long Run waits for the output pipes after the context ended.
	pipeWait   = 10 * time.Second
	e2eTimeout = 5 * time.Minute
	sentinel   = "@@docs-test-block@@"
)

// killRelay stops the relay process that the page started, if it wrote relay.pid.
func killRelay(work string) {
	pid, err := strconv.Atoi(readTrimmed(filepath.Join(work, "relay.pid")))
	if err != nil {
		return
	}

	process, err := os.FindProcess(pid)
	if err == nil {
		_ = process.Signal(syscall.SIGTERM)
	}
}

func readTrimmed(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}

	return strings.TrimSpace(string(raw))
}

// runPage follows a page literally: every shell block of the page runs, in order, in one shell, against the binaries
// that buildBinaries built from this tree (first on PATH). The port that the page shows (examplePort) is replaced by a
// free
// port of this run, so that pages and shards that run together cannot collide.
// The text block after a shell block is what that block prints.
// cleanup removes what a failed run leaves behind besides the relay process.
func runPage(t *testing.T, page, examplePort string, cleanup func(ctx context.Context)) {
	t.Helper()

	bin := buildBinaries(t)

	work := t.TempDir()

	var script strings.Builder

	script.WriteString("set -euo pipefail\n")

	var wantOutputs []string // the expected output of each run block, empty when the page shows none

	blocks := fences(t, page)
	for i, block := range blocks {
		if block.marker != markerRun {
			continue
		}

		script.WriteString(block.body + "\necho " + sentinel + "\n")

		want := ""
		if i+1 < len(blocks) && blocks[i+1].marker == markerOutput {
			want = strings.TrimSpace(blocks[i+1].body)
		}

		wantOutputs = append(wantOutputs, want)
	}

	require.NotEmpty(t, wantOutputs)

	runnable := strings.ReplaceAll(script.String(), examplePort, freePort(t))

	ctx, cancel := context.WithTimeout(t.Context(), e2eTimeout)
	t.Cleanup(cancel)

	t.Cleanup(func() {
		killRelay(work)
		cleanup(context.WithoutCancel(ctx))
	})

	var stdout, stderr bytes.Buffer

	cmd := exec.CommandContext(ctx, "bash", "-c", runnable)
	cmd.Dir = work

	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	// a command that holds the output pipes open after the deadline cannot keep the test from its cleanup
	cmd.WaitDelay = pipeWait

	err := cmd.Run()
	require.NoError(t, err, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())

	got := strings.Split(stdout.String(), sentinel+"\n")
	require.Len(t, got, len(wantOutputs)+1, "one output per run block")

	for i, want := range wantOutputs {
		if want == "" {
			continue
		}

		t.Run("block "+strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, want, strings.TrimSpace(got[i]))
		})
	}
}

// freePort returns a port that nothing listens on now.
func freePort(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	require.NoError(t, listener.Close())

	return port
}
