package valkeyadmin_test

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

type emptyClusterClient struct {
	valkey.Client
}

func (emptyClusterClient) Mode() valkey.ClientMode { return valkey.ClientModeCluster }

func (emptyClusterClient) Nodes() map[string]valkey.Client { return map[string]valkey.Client{} }

func startDelFailServer(t *testing.T) string {
	t.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() {
		//nolint:errcheck // best-effort listener close in test cleanup
		_ = listener.Close()
	})

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			go serveDelFailConn(conn)
		}
	}()

	return listener.Addr().String()
}

func serveDelFailConn(conn net.Conn) {
	//nolint:errcheck // best-effort connection close in test stub
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)

	for {
		cmd, err := readRESPCommand(reader)
		if err != nil || len(cmd) == 0 {
			return
		}

		var reply string

		switch strings.ToUpper(cmd[0]) {
		case "HELLO":
			reply = "-ERR unknown command 'HELLO'\r\n"
		case "UNLINK":
			reply = "-ERR unknown command 'UNLINK'\r\n"
		case "DEL":
			reply = "-ERR del boom\r\n"
		default:
			reply = "+OK\r\n"
		}

		_, err = conn.Write([]byte(reply))
		if err != nil {
			return
		}
	}
}

func readRESPCommand(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("read command line: %w", err)
	}

	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}

	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, fmt.Errorf("parse arg count: %w", err)
	}

	args := make([]string, 0, count)

	for range count {
		sizeLine, sizeErr := reader.ReadString('\n')
		if sizeErr != nil {
			return nil, fmt.Errorf("read arg size: %w", sizeErr)
		}

		size, convErr := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(sizeLine, "$"), "\r\n"))
		if convErr != nil {
			return nil, fmt.Errorf("parse arg size: %w", convErr)
		}

		buf := make([]byte, size+2)
		for read := 0; read < len(buf); {
			n, readErr := reader.Read(buf[read:])
			read += n

			if readErr != nil {
				return nil, fmt.Errorf("read arg body: %w", readErr)
			}
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

func TestStore_AuditFixes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run       func(t *testing.T) error
		name      string
		wantInMsg string
	}{
		{
			name: "cluster with zero nodes returns error instead of empty scan",
			run: func(t *testing.T) error {
				t.Helper()

				store := valkeyadmin.New(emptyClusterClient{})

				return store.EachKey(t.Context(), "p:", func([]string) error { return nil })
			},
			wantInMsg: "ROLE",
		},
		{
			name: "DEL fallback error is labeled DEL",
			run: func(t *testing.T) error {
				t.Helper()

				addr := startDelFailServer(t)
				store := maker()(t, addr)
				t.Cleanup(store.Close)

				_, _, err := store.Unlink(t.Context(), keyA)
				if err != nil {
					return fmt.Errorf("unlink: %w", err)
				}

				return nil
			},
			wantInMsg: "DEL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.run(t)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantInMsg)
		})
	}
}
