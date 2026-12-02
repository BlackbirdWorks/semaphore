package dialtest_test

import (
	"bufio"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// The suite passes for the two kinds that the relay serves.
func TestRun(t *testing.T) {
	t.Parallel()

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		dialtest.Run(t, dialtest.Suite{Kind: redisdial.New(), Unavailable: redissegment.ErrUnavailable})
	})

	t.Run("valkey", func(t *testing.T) {
		t.Parallel()

		dialtest.Run(t, dialtest.Suite{
			Kind: valkeydial.New(), Unavailable: valkeysegment.ErrUnavailable,
			Settings: "forceSingleClient: true, timeouts: {connect: 200ms}",
		})
	})
}

// command sends one command to the stub and returns what it answers.
func command(t *testing.T, stub *dialtest.Stub, raw string) string {
	t.Helper()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", stub.Address())
	require.NoError(t, err)

	defer conn.Close()

	_, err = conn.Write([]byte(raw))
	require.NoError(t, err)

	// the end of the input lets the stub end a command that is cut
	tcp, ok := conn.(*net.TCPConn)
	require.True(t, ok)
	require.NoError(t, tcp.CloseWrite())

	reader := bufio.NewReader(conn)

	line, err := reader.ReadString('\n')
	if err != nil {
		return ""
	}

	return line
}

// The stub answers the commands of the segment providers over the sets and values it holds.
func TestStub(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, map[string][]string{"s": {"a"}}, map[string]string{"k": "v"})

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "ping", raw: "*1\r\n$4\r\nPING\r\n", want: "+PONG\r\n"},
		{name: "hello 3", raw: "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n", want: "%1\r\n"},
		{name: "hello 2", raw: "*2\r\n$5\r\nHELLO\r\n$1\r\n2\r\n", want: "*2\r\n"},
		{name: "auth", raw: "*2\r\n$4\r\nAUTH\r\n$1\r\nx\r\n", want: "+OK\r\n"},
		{name: "cluster", raw: "*2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n", want: "-ERR This instance has cluster"},
		{name: "member", raw: "*3\r\n$10\r\nSMISMEMBER\r\n$1\r\ns\r\n$1\r\na\r\n", want: "*1\r\n"},
		{name: "get", raw: "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", want: "$1\r\n"},
		{name: "get of a missing key", raw: "*2\r\n$3\r\nGET\r\n$1\r\nz\r\n", want: "$-1\r\n"},
		{name: "unknown command", raw: "*1\r\n$3\r\nFOO\r\n", want: "-ERR unknown command"},
		{name: "not a command", raw: "garbage\r\n", want: ""},
		{name: "an argument that is too long", raw: "*1\r\n$99999999\r\n", want: ""},
		{name: "a cut argument", raw: "*1\r\n$4\r\nab", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := command(t, stub, tt.raw)

			if tt.want == "" {
				assert.Empty(t, got, "the stub closes the connection without a reply")

				return
			}

			assert.True(t, strings.HasPrefix(got, tt.want), "got %q, want a prefix %q", got, tt.want)
		})
	}
}

// Answer replaces every reply, and an empty reply closes the connection.
func TestStub_Answer(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	stub.Answer("+OK\r\n")
	assert.Equal(t, "+OK\r\n", command(t, stub, "*1\r\n$4\r\nPING\r\n"))

	stub.Answer("")
	assert.Empty(t, command(t, stub, "*1\r\n$4\r\nPING\r\n"))
}

// The CA bundles of the suite: a certificate, something that is not PEM, and a file that does not exist.
func TestCABundles(t *testing.T) {
	t.Parallel()

	read := dialtest.CABundles(t)

	tests := []struct {
		name      string
		file      string
		wantStart string
		wantPEM   bool
		wantErr   bool
	}{
		{name: "a certificate", file: "/ca.pem", wantPEM: true, wantStart: "-----BEGIN CERTIFICATE-----"},
		{name: "not PEM", file: "/notpem", wantStart: "not a certificate"},
		{name: "missing", file: "/nowhere", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := read(tt.file)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(string(data), tt.wantStart))
		})
	}
}

// Connection parses the connection of the suite, and StateOf finds its state.
func TestConnection_StateOf(t *testing.T) {
	t.Parallel()

	suite := dialtest.Suite{Kind: redisdial.New(), Unavailable: redissegment.ErrUnavailable}

	conn := dialtest.Connection(t, suite, "a:1", "db: 3")
	require.NotNil(t, conn.Redis)
	assert.Equal(t, 3, conn.Redis.DB)

	cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n  store: {type: redis, addresses: [\"a:1\"]}\n"),
		nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conns := segmentstore.NewConnections(cfg, &segmentstore.Options{Kinds: dialtest.Kinds(t, redisdial.New())})

	assert.Equal(t, "idle", dialtest.StateOf(conns, "store"))
	assert.Empty(t, dialtest.StateOf(conns, "nowhere"))
}

// The secrets of the suite: the password, and nothing else.
func TestSecretEnv(t *testing.T) {
	t.Parallel()

	got, found := dialtest.SecretEnv("SEGPASS")
	assert.True(t, found)
	assert.Equal(t, dialtest.Password, got)

	_, found = dialtest.SecretEnv("OTHER")
	assert.False(t, found)
}
