package valkeystore_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

const (
	keyOversize  = "big.yaml"
	keyMissing   = "missing.yaml"
	replyNoSlots = "*0\r\n"
	cmdGetRange  = "getrange"
	cmdStrlen    = "strlen"
)

var errNotDialled = errors.New("not dialled")

// countingClient counts the closes of the client that it wraps.
type countingClient struct {
	valkey.Client

	closes *int
	done   chan struct{}
}

// dataCommands are the commands of the store as the server saw them: only the handshake of the client is left out, so
// a command that the store should not send shows.
func dataCommands(stub *dialtest.Stub) [][]string {
	var out [][]string

	for _, args := range stub.Commands() {
		switch strings.ToUpper(args[0]) {
		case "HELLO", "CLIENT", "SELECT", "AUTH", "PING", "COMMAND", "CLUSTER":
		default:
			out = append(out, args)
		}
	}

	return out
}

func TestNew(t *testing.T) {
	t.Parallel()

	dial := func() (valkey.Client, error) { return nil, errNotDialled }

	tests := []struct {
		name string
		cfg  valkeystore.Config
		want bool
	}{
		{name: "a client and nothing else", cfg: valkeystore.Config{Dial: dial}, want: true},
		{name: "no dialer", cfg: valkeystore.Config{}},
		{name: "a timeout out of bounds", cfg: valkeystore.Config{Dial: dial, RequestTimeout: -time.Second}},
		{name: "a flag file that is no json", cfg: valkeystore.Config{
			Dial: dial, FlagFiles: []valkeystore.FlagFile{{Key: "g.yaml"}},
		}},
		{name: "two flag files with one key", cfg: valkeystore.Config{
			Dial: dial, FlagFiles: []valkeystore.FlagFile{{Key: keyGJSON}, {Key: keyGJSON, Prefix: "a:"}},
		}},
		{name: "a prefix with a control character", cfg: valkeystore.Config{
			Dial: dial, FlagFiles: []valkeystore.FlagFile{{Key: keyGJSON, Prefix: "a\n"}},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := valkeystore.New(&tt.cfg)

			if tt.want {
				require.NoError(t, err)
				assert.NotNil(t, store)

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Nil(t, store)
		})
	}
}

// The client is made at the first read, not before, and again after a failure; a client that was made is closed with
// the store, and a closed store reads nothing.
func TestValkeyStore_LazyClient(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyFlagsA, "a: 1\n")

	opt := optionOn(stub.Address(), nil)
	dials := 0

	store, err := valkeystore.New(&valkeystore.Config{Dial: func() (valkey.Client, error) {
		dials++

		if dials == 1 {
			return nil, errNotDialled
		}

		return valkey.NewClient(opt)
	}})
	require.NoError(t, err)

	assert.Zero(t, dials, "nothing is dialled at the start")

	_, err = read(t.Context(), store, keyFlagsA, "")
	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.True(t, fetch.Retryable, "a client that could not be made is tried again")
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)

	got, err := read(t.Context(), store, keyFlagsA, "")
	require.NoError(t, err)
	assert.Equal(t, "a: 1\n", string(got.Bytes))

	_, err = read(t.Context(), store, keyFlagsA, "")
	require.NoError(t, err)
	assert.Equal(t, 2, dials, "one client serves every read")

	require.NoError(t, store.Close(context.Background()))

	_, err = read(t.Context(), store, keyFlagsA, "")
	require.Error(t, err)
	assert.Equal(t, 2, dials, "a closed store makes no client")
}

// A read asks the length of each key, then reads the value with GETRANGE up to the size limit that the length left
// room for, and EXISTS with a second GETRANGE tells an empty value from a key that is gone or was just written; nothing
// else is sent.
func TestValkeyStore_Wire(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyFlagsA, "abc")
	stub.Put(keyFlagsB, "")

	store := storeOn(t, stub.Address(), nil, nil)

	_, err := read(t.Context(), store, keyFlagsA, "")
	require.NoError(t, err)

	got, err := read(t.Context(), store, keyFlagsB, "")
	require.NoError(t, err)
	assert.Empty(t, got.Bytes)

	_, err = read(t.Context(), store, keyMissing, "")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	want := [][]string{
		{cmdStrlen, keyFlagsA}, {cmdGetRange, keyFlagsA, "0", "1048576"},
		{cmdStrlen, keyFlagsB}, {cmdGetRange, keyFlagsB, "0", "1048576"}, {"exists", keyFlagsB},
		{cmdGetRange, keyFlagsB, "0", "1048576"},
		{cmdStrlen, keyMissing}, {cmdGetRange, keyMissing, "0", "1048576"}, {"exists", keyMissing},
		{cmdGetRange, keyMissing, "0", "1048576"},
	}

	assert.Equal(t, want, lower(dataCommands(stub)))
}

// A value over the limit is refused after its length was asked, and its bytes are never read.
func TestValkeyStore_Get_OversizedValueIsNotRead(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyOversize, strings.Repeat("x", 64))

	store := storeOn(t, stub.Address(), nil, nil)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyOversize, Limit: 10})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	for _, args := range dataCommands(stub) {
		assert.NotEqual(t, cmdGetRange, strings.ToLower(args[0]), "no value was asked for")
	}
}

// The class of each failure: the reason, whether a retry can help, and a cause that holds no text of the server.
func TestValkeyStore_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		fail       string
		wantCause  error
		wantReason string
		wantRetry  bool
	}{
		{
			name:       "a refused command",
			fail:       replyNoPerm,
			wantCause:  valkeystore.ErrAuth,
			wantReason: objectstore.ReasonDenied,
		},
		{
			name: "a server that is loading", fail: replyLoading, wantCause: valkeystore.ErrLoading,
			wantReason: objectstore.ReasonLoading, wantRetry: true,
		},
		{
			name: "BUSY", fail: "-BUSY Valkey is busy running a script.\r\n",
			wantCause: valkeystore.ErrServer, wantReason: objectstore.ReasonError, wantRetry: true,
		},
		{
			name: "TRYAGAIN", fail: "-TRYAGAIN Multiple keys request during rehashing of slot\r\n",
			wantCause: valkeystore.ErrServer, wantReason: objectstore.ReasonError, wantRetry: true,
		},
		{
			name: "CLUSTERDOWN", fail: "-CLUSTERDOWN The cluster is down\r\n",
			wantCause: valkeystore.ErrServer, wantReason: objectstore.ReasonError, wantRetry: true,
		},
		{
			name: "MASTERDOWN", fail: "-MASTERDOWN Link with MASTER is down.\r\n",
			wantCause: valkeystore.ErrServer, wantReason: objectstore.ReasonError, wantRetry: true,
		},
		{
			name: "READONLY", fail: "-READONLY You can't write against a read only replica.\r\n",
			wantCause: valkeystore.ErrServer, wantReason: objectstore.ReasonError, wantRetry: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put(keyFlagsA, "a: 1\n")
			stub.FailKey(keyFlagsA, tt.fail)

			store := storeOn(t, stub.Address(), nil, nil)

			_, err := read(t.Context(), store, keyFlagsA, "")
			fetch, ok := errorAs(err)
			require.True(t, ok)
			require.ErrorIs(t, fetch, tt.wantCause)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.Equal(t, tt.wantRetry, fetch.Retryable)
			assert.NotContains(t, err.Error(), stub.Address(), "no address in a failure")
		})
	}
}

// A login that the server refuses at the connection is denied, and neither the password nor the address is in the
// error.
func TestValkeyStore_LoginRefused(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("UExBTlRFRC1WQUxLRVktUEFTU1dPUkQtNzc0MQ==")

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth("reader", "the-real-password")

	store := storeOn(
		t,
		stub.Address(),
		func(o *valkey.ClientOption) { o.Username, o.Password = testsecret.Decode("cmVhZGVy"), password },
		nil,
	)

	_, err := read(t.Context(), store, keyFlagsA, "")
	require.Error(t, err)

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.NotContains(t, err.Error(), password)
	assert.NotContains(t, err.Error(), stub.Address())
}

// A read that passes its deadline is a timeout, retryable.
func TestValkeyStore_Deadline(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyFlagsA, "a: 1\n")

	hang := make(chan struct{})

	t.Cleanup(func() { close(hang) })

	stub.HoldKey(keyFlagsA, func(ctx context.Context) {
		select {
		case <-hang:
		case <-ctx.Done():
		}
	})

	store := storeOn(
		t,
		stub.Address(),
		nil,
		func(cfg *valkeystore.Config) { cfg.RequestTimeout = 100 * time.Millisecond },
	)

	_, err := read(t.Context(), store, keyFlagsA, "")
	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason)
	assert.True(t, fetch.Retryable)
}

func TestValkeyStore_Format(t *testing.T) {
	t.Parallel()

	store := storeOn(
		t,
		"127.0.0.1:1",
		func(o *valkey.ClientOption) { o.Password = testsecret.Decode("UExBTlRFRC1QVw==") },
		nil,
	)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		assert.Equal(t, "ValkeyStore{}", fmt.Sprintf(verb, store))
	}
}

// A key that is refused is refused before any command.
func TestValkeyStore_Get_RefusesKeys(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	store := storeOn(t, stub.Address(), nil, nil)

	for _, key := range []string{"", "/a.yaml", "../a.yaml", "a\x00b"} {
		_, err := read(t.Context(), store, key, "")
		fetch, ok := errorAs(err)
		require.True(t, ok, key)
		assert.Equal(t, objectstore.ReasonDenied, fetch.Reason, key)
	}

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlagsA, VersionID: "v1", Limit: limit})
	require.ErrorIs(t, err, objectstore.ErrNotFound)
	assert.Empty(t, dataCommands(stub))
}

// A cluster is scanned on every primary and read through the slots of its keys.
func TestValkeyStore_Cluster(t *testing.T) {
	t.Parallel()

	cluster := dialtest.StartCluster(t, 3)

	want := make([]string, 0, 30)

	for i := range 30 {
		key := prefixSets + pad(i) + ".yaml"

		want = append(want, key)
		cluster.Put(key, fmt.Sprintf("n: %d\n", i))
		cluster.Put(fmt.Sprintf("goff:f%02d", i), fmt.Sprintf(`{"variations":{"v":%d}}`, i))
	}

	store := storeWith(t, cluster.Addresses(), func(o *valkey.ClientOption) { o.ForceSingleClient = false },
		func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)
	assert.Equal(t, want, keysOf(page.Entries), "the keys of every node")

	for _, node := range cluster.Nodes() {
		assert.NotEmpty(t, dataCommandsOf(node, "SCAN"), "every primary was scanned")
	}

	flags, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Contains(t, string(flags.Bytes), `"f29":{"variations":{"v":29}}`)
	assert.Contains(t, string(flags.Bytes), `"f00":{"variations":{"v":0}}`)

	// a primary that cannot be scanned fails the listing: the keys of the others are not served as the whole
	cluster.Nodes()[1].FailCommand("SCAN", replyNoPerm)

	_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
}

// CloseIdleConnections is there for the port and does nothing.
func TestValkeyStore_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	storeOn(t, "127.0.0.1:1", nil, nil).CloseIdleConnections()
}

// A cluster that names no primary (every node answers CLUSTER SLOTS with no range, as in a failover) has no complete
// listing: it is a retryable failure, never an empty page, which would read as every object deleted. A failed read
// keeps the last good state of the flag sets that the consumer holds; the next listing, with a primary back, is whole
// again.
func TestValkeyStore_Cluster_NoPrimary(t *testing.T) {
	t.Parallel()

	cluster := dialtest.StartCluster(t, 3)

	for i := range 6 {
		cluster.Put(prefixSets+pad(i)+".yaml", "n: 1\n")
	}

	store := storeWith(t, cluster.Addresses(), func(o *valkey.ClientOption) { o.ForceSingleClient = false }, nil)

	_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err, "the client is made while the cluster is whole")

	for _, node := range cluster.Nodes() {
		node.FailCommand("CLUSTER", replyNoSlots)
	}

	_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

	fetch, ok := errorAs(err)
	require.True(t, ok)
	require.ErrorIs(t, fetch, storekit.ErrNoPrimary)
	assert.True(t, fetch.Retryable, "the last good state is kept and the next poll lists again")
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)

	for _, node := range cluster.Nodes() {
		node.FailCommand("CLUSTER", "")
	}

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)
	assert.Len(t, page.Entries, 6)
}

// A cluster whose view of the slots leaves some out has no complete listing: the primaries it names hold only part of
// the keys, so the listing is a retryable failure, never a short page that reads as the other keys deleted. The next
// listing, with the whole view back, is whole again.
func TestValkeyStore_Cluster_SlotsNotCovered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		ranges  [][2]int
	}{
		{name: "one third of the slots", ranges: [][2]int{{0, 5460}}, wantErr: storekit.ErrSlotsUncovered},
		{
			name:    "a gap in the middle",
			ranges:  [][2]int{{0, 5460}, {10923, 16383}},
			wantErr: storekit.ErrSlotsUncovered,
		},
		{name: "the last slot missing", ranges: [][2]int{{0, 16382}}, wantErr: storekit.ErrSlotsUncovered},
		{name: "slot beyond 16383", ranges: [][2]int{{0, 16384}}, wantErr: storekit.ErrSlotsUncovered},
		{name: "overlapping slot range", ranges: [][2]int{{0, 10000}, {5000, 16383}}, wantErr: storekit.ErrNoPrimary},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := dialtest.StartCluster(t, 3)

			for i := range 6 {
				cluster.Put(prefixSets+pad(i)+".yaml", "n: 1\n")
			}

			store := storeWith(
				t, cluster.Addresses(), func(o *valkey.ClientOption) { o.ForceSingleClient = false }, nil,
			)

			_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			require.NoError(t, err, "the client is made while the cluster is whole")

			for _, node := range cluster.Nodes() {
				node.FailCommand("CLUSTER", slotsReply(cluster.Nodes()[0].Address(), tt.ranges))
			}

			_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

			fetch, ok := errorAs(err)
			require.True(t, ok)
			require.ErrorIs(t, fetch, tt.wantErr)
			assert.True(t, fetch.Retryable, "the last good state is kept and the next poll lists again")
			assert.Equal(t, objectstore.ReasonError, fetch.Reason)

			for _, node := range cluster.Nodes() {
				node.FailCommand("CLUSTER", "")
			}

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			require.NoError(t, err)
			assert.Len(t, page.Entries, 6)
		})
	}
}

func (c countingClient) Close() {
	*c.closes++

	if c.done != nil {
		defer close(c.done)
	}

	c.Client.Close()
}

// The store makes exactly one client for all its reads and listings, one more only after a client that could not be
// made, and closes the one it holds once: it builds no client of its own beyond what the dialer of the connection
// gives.
func TestValkeyStore_OneClientForEveryRead(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyFlagsA, "a: 1\n")
	stub.Put(keyFlagsB, "b: 2\n")

	opt := optionOn(stub.Address(), nil)
	dials, closes := 0, 0

	store, err := valkeystore.New(&valkeystore.Config{
		Dial: func() (valkey.Client, error) {
			dials++

			if dials == 1 {
				return nil, errNotDialled
			}

			client, dialErr := valkey.NewClient(opt)
			if dialErr != nil {
				return nil, fmt.Errorf("dial: %w", dialErr)
			}

			return countingClient{Client: client, closes: &closes}, nil
		},
		FlagFiles: []valkeystore.FlagFile{{Key: keyGJSON, Prefix: "g:"}},
	})
	require.NoError(t, err)

	_, err = read(t.Context(), store, keyFlagsA, "")
	require.Error(t, err, "the first dial fails")
	assert.Equal(t, 1, dials)

	for range 5 {
		_, err = read(t.Context(), store, keyFlagsA, "")
		require.NoError(t, err)

		_, err = read(t.Context(), store, keyGJSON, "")
		require.NoError(t, err)

		_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: "flags/"})
		require.NoError(t, err)
	}

	assert.Equal(t, 2, dials, "one dial after the failed one, however many reads and listings")
	assert.Zero(t, closes)

	require.NoError(t, store.Close(t.Context()))
	require.NoError(t, store.Close(t.Context()))
	assert.Equal(t, 1, closes, "the client is closed once")
}

// A read that waits for a client that is slow to be made stops at the end of its own context, a closed store does not
// wait for the dialer, and a client that is made after the close is closed.
func TestValkeyStore_SlowDial(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	opt := optionOn(stub.Address(), nil)
	release, started, closed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	closes := 0

	store, err := valkeystore.New(&valkeystore.Config{Dial: func() (valkey.Client, error) {
		close(started)
		<-release

		client, dialErr := valkey.NewClient(opt)
		if dialErr != nil {
			return nil, fmt.Errorf("dial: %w", dialErr)
		}

		return countingClient{Client: client, closes: &closes, done: closed}, nil
	}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 1)

	go func() {
		_, readErr := read(ctx, store, keyFlagsA, "")
		errs <- readErr
	}()

	<-started
	cancel()

	fetch, ok := errorAs(<-errs)
	require.True(t, ok)
	assert.True(t, fetch.Retryable, "the read ended with its context while the client was being made")

	require.NoError(t, store.Close(t.Context()), "a close does not wait for the dialer")
	close(release)

	<-closed
	assert.Equal(t, 1, closes, "the client made after the close is closed")

	_, err = read(t.Context(), store, keyFlagsA, "")
	require.Error(t, err)
}

// A dialer that panics fails that read with a retryable error (the reader that waits is released), and the next read
// dials again: the store and the process live on.
func TestValkeyStore_DialPanic(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put(keyFlagsA, "a: 1\n")

	opt := optionOn(stub.Address(), func(_ *valkey.ClientOption) {})
	dials := 0

	store, err := valkeystore.New(&valkeystore.Config{Dial: func() (valkey.Client, error) {
		dials++

		if dials == 1 {
			panic("dial failed")
		}

		return valkey.NewClient(opt)
	}})
	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })

	_, err = read(t.Context(), store, keyFlagsA, "")
	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.True(t, fetch.Retryable)

	got, err := read(t.Context(), store, keyFlagsA, "")
	require.NoError(t, err)
	assert.Equal(t, "a: 1\n", string(got.Bytes))
}

func TestValkeyStore_Check(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		pingReply string
		wantClass connectcheck.Class
		expired   bool
		wantOK    bool
	}{
		{name: "healthy PING succeeds", wantOK: true},
		{
			name:      "NOPERM on PING is permission",
			pingReply: "-NOPERM User has no permissions to run ping\r\n",
			wantClass: connectcheck.ClassPermission,
		},
		{
			name:      "NOAUTH on PING is auth",
			pingReply: "-NOAUTH Authentication required.\r\n",
			wantClass: connectcheck.ClassAuth,
		},
		{
			name:      "other server reply is other",
			pingReply: replyReadOnly,
			wantClass: connectcheck.ClassOther,
		},
		{
			name:      "expired context is timeout",
			expired:   true,
			wantClass: connectcheck.ClassTimeout,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			if tt.pingReply != "" {
				stub.FailCommand("PING", tt.pingReply)
			}

			store := storeOn(t, stub.Address(), nil, nil)
			store.CloseIdleConnections()

			ctx := t.Context()

			if tt.expired {
				var cancel context.CancelFunc

				ctx, cancel = context.WithDeadline(ctx, time.Unix(1, 0))
				defer cancel()
			}

			err := store.Check(ctx)
			if tt.wantOK {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Equal(t, tt.wantClass, connectcheck.ClassOf(err))
		})
	}
}

func TestValkeyStore_Cluster_EmptyHostPrimary(t *testing.T) {
	t.Parallel()

	emptyHostReply := func(port string) string {
		return fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$0\r\n\r\n:%s\r\n$4\r\nnode\r\n", port)
	}

	tests := []struct {
		wantErr error
		name    string
		port    string
	}{
		{name: "unique matching port succeeds"},
		{name: "unmatched port fails", port: "1", wantErr: storekit.ErrNoPrimary},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := dialtest.StartCluster(t, 1)
			cluster.Put(prefixSets+"a.yaml", "n: 1\n")

			store := storeWith(
				t, cluster.Addresses(), func(o *valkey.ClientOption) { o.ForceSingleClient = false }, nil,
			)

			_, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			require.NoError(t, err)

			port := tt.port
			if port == "" {
				var splitErr error

				_, port, splitErr = net.SplitHostPort(cluster.Nodes()[0].Address())
				require.NoError(t, splitErr)
			}

			for _, node := range cluster.Nodes() {
				node.FailCommand("CLUSTER", emptyHostReply(port))
			}

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			if tt.wantErr != nil {
				fetch, ok := errorAs(err)
				require.True(t, ok)
				require.ErrorIs(t, fetch, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Len(t, page.Entries, 1)
		})
	}
}
