package api_test

import (
	"context"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
)

const (
	socketName    = "api.sock"
	existingBytes = "do not remove me"
	hello         = "hello over the socket"

	waitSocket = 10 * time.Second
	pollSocket = 20 * time.Millisecond
)

func unixServices() *service.Services { return &service.Services{Metrics: &metric.Metrics{}} }

// leaveStaleSocket binds a socket at path and closes it without removing the file, as a killed process does.
func leaveStaleSocket(t *testing.T, path string) {
	t.Helper()

	l, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)

	unixListener, ok := l.(*net.UnixListener)
	require.True(t, ok)

	unixListener.SetUnlinkOnClose(false)
	require.NoError(t, unixListener.Close())

	info, err := os.Lstat(path)
	require.NoError(t, err)
	require.Equal(t, fs.ModeSocket, info.Mode().Type(), "the fixture is a socket file")
}

// entries lists the names in dir.
func entries(t *testing.T, dir string) []string {
	t.Helper()

	list, err := os.ReadDir(dir)
	require.NoError(t, err)

	names := make([]string, 0, len(list))
	for _, e := range list {
		names = append(names, e.Name())
	}

	return names
}

func TestListenUnix(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	tests := []struct {
		wantErr     error
		prepare     func(t *testing.T, dir, path string)
		name        string
		wantErrText string
		wantFile    string
		wantEntries []string
		wantMode    fs.FileMode
		mode        fs.FileMode
		wantServed  bool
	}{
		{
			name: "a free path", mode: 0o660, wantMode: 0o660, wantServed: true,
			wantEntries: []string{socketName},
		},
		{
			name: "an owner only mode", mode: 0o600, wantMode: 0o600, wantServed: true,
			wantEntries: []string{socketName},
		},
		{
			name: "a wide mode is applied as given, whatever the umask", mode: 0o777, wantMode: 0o777, wantServed: true,
			wantEntries: []string{socketName},
		},
		{
			name: "a stale socket is replaced", mode: 0o640, wantMode: 0o640, wantServed: true,
			prepare: func(t *testing.T, _, path string) {
				t.Helper()
				leaveStaleSocket(t, path)
			},
			wantEntries: []string{socketName},
		},
		{
			name: "a socket that another listener still holds is replaced", mode: 0o660, wantMode: 0o660,
			wantServed: true, wantEntries: []string{socketName},
			prepare: func(t *testing.T, _, path string) {
				t.Helper()

				l, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
				require.NoError(t, err)

				ul, ok := l.(*net.UnixListener)
				require.True(t, ok)

				ul.SetUnlinkOnClose(false)
				t.Cleanup(func() { _ = ul.Close() })
			},
		},
		{
			name: "a regular file is refused and kept", mode: 0o660, wantErr: api.ErrNotASocket,
			prepare: func(t *testing.T, _, path string) {
				t.Helper()

				require.NoError(t, os.WriteFile(path, []byte(existingBytes), 0o600))
			},
			wantEntries: []string{socketName}, wantFile: existingBytes,
		},
		{
			name: "a directory is refused and kept", mode: 0o660, wantErr: api.ErrNotASocket,
			prepare: func(t *testing.T, _, path string) {
				t.Helper()

				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "inner"), []byte(existingBytes), 0o600))
			},
			wantEntries: []string{socketName},
		},
		{
			name: "a link to a socket is refused and kept", mode: 0o660, wantErr: api.ErrNotASocket,
			prepare: func(t *testing.T, dir, path string) {
				t.Helper()

				target := filepath.Join(dir, "real.sock")
				leaveStaleSocket(t, target)
				require.NoError(t, os.Symlink(target, path))
			},
			wantEntries: []string{socketName, "real.sock"},
		},
		{
			name:        "a directory that does not exist",
			mode:        0o660,
			wantErrText: "create the directory of the unix socket",
			prepare:     func(_ *testing.T, _, _ string) {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := shortSocketDir(t)
			path := filepath.Join(dir, socketName)

			if tt.wantErrText != "" {
				path = filepath.Join(dir, "missing", socketName)
			}

			if tt.prepare != nil {
				tt.prepare(t, dir, path)
			}

			listener, err := api.ListenUnix(t.Context(), path, tt.mode)

			if tt.wantErr != nil || tt.wantErrText != "" {
				require.Error(t, err)
				assert.Nil(t, listener)

				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				}

				if tt.wantErrText != "" {
					require.ErrorContains(t, err, tt.wantErrText)
				}

				assert.ElementsMatch(t, tt.wantEntries, entries(t, dir), "no staging directory is left")

				if tt.wantFile != "" {
					got, readErr := os.ReadFile(path)
					require.NoError(t, readErr)
					assert.Equal(t, tt.wantFile, string(got))
				}

				return
			}

			require.NoError(t, err)

			info, err := os.Lstat(path)
			require.NoError(t, err)
			assert.Equal(t, fs.ModeSocket, info.Mode().Type())
			assert.Equal(t, tt.wantMode, info.Mode().Perm())
			assert.ElementsMatch(t, tt.wantEntries, entries(t, dir), "no staging directory is left")

			if tt.wantServed {
				got := serveOnce(t, listener, path)
				assert.Equal(t, hello, got)
			}

			require.NoError(t, listener.Close())

			assert.NoFileExists(t, path, "closing the listener removes the socket file")
			assert.Empty(t, entries(t, dir))
		})
	}
}

// serveOnce answers one request over the socket and returns the body.
func serveOnce(t *testing.T, listener net.Listener, path string) string {
	t.Helper()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, hello)
		}),
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		_ = srv.Serve(listener)
	}()

	t.Cleanup(func() {
		_ = srv.Close()

		<-done
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://unix/", http.NoBody)
	require.NoError(t, err)

	resp, err := newUnixSocketHTTPClient(path).Do(req)
	require.NoError(t, err)

	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return string(body)
}

// A file that took the place of the socket while the relay ran is not the relay's to remove.
func TestListenUnix_CloseKeepsWhatReplacedTheSocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	dir := shortSocketDir(t)
	path := filepath.Join(dir, socketName)

	listener, err := api.ListenUnix(t.Context(), path, 0o660)
	require.NoError(t, err)

	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(path, []byte(existingBytes), 0o600))

	require.NoError(t, listener.Close())

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, existingBytes, string(got))
}

// A socket that another listener bound at the same path is not removed when the first listener closes.
func TestListenUnix_CloseKeepsTheSocketOfAnotherListener(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	path := filepath.Join(shortSocketDir(t), socketName)

	first, err := api.ListenUnix(t.Context(), path, 0o660)
	require.NoError(t, err)

	second, err := api.ListenUnix(t.Context(), path, 0o660)
	require.NoError(t, err)

	require.NoError(t, first.Close())

	assert.Equal(t, hello, serveOnce(t, second, path), "the second listener still serves")

	require.NoError(t, second.Close())
	assert.NoFileExists(t, path)
}

// The server serves the API on the socket, with the mode of the settings, and removes the file when its context ends.
func TestServer_UnixSocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	tests := []struct {
		prepare  func(t *testing.T, path string)
		mode     *fs.FileMode
		name     string
		wantMode fs.FileMode
		// noClient: the mode keeps the test client out, so only the file is checked
		noClient bool
	}{
		{name: "no mode is the default mode", wantMode: api.DefaultUnixSocketMode},
		{name: "an owner only mode", mode: new(fs.FileMode(0o600)), wantMode: 0o600},
		{name: "mode zero stays zero", mode: new(fs.FileMode(0)), wantMode: 0, noClient: true},
		{
			name: "a stale socket is replaced at start", mode: new(fs.FileMode(0o640)), wantMode: 0o640,
			prepare: func(t *testing.T, path string) { t.Helper(); leaveStaleSocket(t, path) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(shortSocketDir(t), socketName)
			if tt.prepare != nil {
				tt.prepare(t, path)
			}

			conf := &testConf{
				settings: api.Settings{Mode: api.ServerModeUnixSocket, UnixSocketPath: path, UnixSocketMode: tt.mode},
			}
			conf.flags = newDefaultFlags(t, nil)

			t.Cleanup(conf.flags.Close)

			srv := newTestServer(t, conf, unixServices(), newTestLogger(t).Slog)

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			done := make(chan struct{})

			go func() {
				defer close(done)

				srv.StartWithContext(ctx)
			}()

			client := newUnixSocketHTTPClient(path)

			require.Eventually(t, func() bool {
				if tt.noClient {
					info, statErr := os.Lstat(path)

					return statErr == nil && info.Mode().Type() == fs.ModeSocket
				}

				req, err := http.NewRequestWithContext(
					t.Context(),
					http.MethodGet,
					"http://unix"+v1FlagChange,
					http.NoBody,
				)
				require.NoError(t, err)

				resp, err := client.Do(req)
				if err != nil {
					return false
				}

				_ = resp.Body.Close()

				return resp.StatusCode == http.StatusOK
			}, waitSocket, pollSocket, unixSocketFileWas)

			info, err := os.Lstat(path)
			require.NoError(t, err)
			assert.Equal(t, fs.ModeSocket, info.Mode().Type())
			assert.Equal(t, tt.wantMode, info.Mode().Perm())

			cancel()
			<-done

			assert.NoFileExists(t, path, "the shutdown removes the socket file")
		})
	}
}

// A path that holds something other than a socket stops the start with the error, and the file stays.
func TestServer_UnixSocketNotASocket(t *testing.T) {
	t.Parallel()

	skipUnixSocketOnWindows(t)

	path := filepath.Join(shortSocketDir(t), socketName)
	require.NoError(t, os.WriteFile(path, []byte(existingBytes), 0o600))

	conf := &testConf{settings: api.Settings{Mode: api.ServerModeUnixSocket, UnixSocketPath: path}}
	conf.flags = newDefaultFlags(t, nil)

	t.Cleanup(conf.flags.Close)

	exited := make(chan struct{})
	exit := func() {
		close(exited)
		runtime.Goexit()
	}

	var logs strings.Builder

	logger := slog.New(slog.NewTextHandler(&logs, nil))
	srv := newTestServer(t, conf, unixServices(), logger, api.WithExit(exit))

	done := make(chan struct{})

	go func() {
		defer close(done)

		srv.StartWithContext(t.Context())
	}()

	<-exited
	<-done

	assert.Contains(t, logs.String(), api.ErrNotASocket.Error())

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, existingBytes, string(got))
}
