package redisstore_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// The class of each failure, for a read of a key and for a listing: the reason, whether a retry can help, and the cause
// the reader may see (never text of the server).
func TestRedisStore_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange    func(*dialtest.Stub)
		wantCause  error
		name       string
		wantReason string
		wantRetry  bool
	}{
		{
			name:       "NOPERM",
			arrange:    func(s *dialtest.Stub) { s.FailCommand("GET", replyNoPerm); s.FailCommand("SCAN", replyNoPerm) },
			wantReason: objectstore.ReasonDenied,
			wantCause:  redisstore.ErrAuth,
		},
		{
			name:       "NOAUTH: the server wants a password",
			arrange:    func(s *dialtest.Stub) { s.RequireAuth("", "secret") },
			wantReason: objectstore.ReasonDenied,
			wantCause:  redisstore.ErrAuth,
		},
		{
			name: "a refused login",
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-WRONGPASS invalid username-password pair\r\n")
				s.FailCommand("SCAN", "-WRONGPASS x\r\n")
			},
			wantReason: objectstore.ReasonDenied, wantCause: redisstore.ErrAuth,
		},
		{
			name:       "LOADING",
			arrange:    func(s *dialtest.Stub) { s.FailCommand("GET", replyLoading); s.FailCommand("SCAN", replyLoading) },
			wantReason: objectstore.ReasonLoading,
			wantCause:  redisstore.ErrLoading,
			wantRetry:  true,
		},
		{
			name: "BUSY",
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-BUSY Redis is busy running a script.\r\n")
				s.FailCommand("SCAN", "-BUSY Redis is busy running a script.\r\n")
			},
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrServer, wantRetry: true,
		},
		{
			name: "TRYAGAIN",
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-TRYAGAIN Multiple keys request during rehashing of slot\r\n")
				s.FailCommand("SCAN", "-TRYAGAIN Multiple keys request during rehashing of slot\r\n")
			},
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrServer, wantRetry: true,
		},
		{
			name: "CLUSTERDOWN",
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-CLUSTERDOWN The cluster is down\r\n")
				s.FailCommand("SCAN", "-CLUSTERDOWN The cluster is down\r\n")
			},
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrServer, wantRetry: true,
		},
		{
			name: "MASTERDOWN",
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.\r\n")
				s.FailCommand("SCAN", "-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.\r\n")
			},
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrServer, wantRetry: true,
		},
		{
			name: "READONLY",
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-READONLY You can't write against a read only replica.\r\n")
				s.FailCommand("SCAN", "-READONLY You can't write against a read only replica.\r\n")
			},
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrServer, wantRetry: true,
		},
		{
			name: "any other error of the server", wantReason: objectstore.ReasonError, wantCause: redisstore.ErrServer,
			arrange: func(s *dialtest.Stub) {
				s.FailCommand("GET", "-ERR something PLANTED\r\n")
				s.FailCommand("SCAN", "-ERR x\r\n")
			},
			wantRetry: true,
		},
		{
			name: "a connection that is closed at once", arrange: func(s *dialtest.Stub) { s.Answer("") },
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrUnavailable, wantRetry: true,
		},
		{
			name: "something that is no server", arrange: func(s *dialtest.Stub) { s.Answer("+PLANTED not resp\r\n") },
			wantReason: objectstore.ReasonError, wantCause: redisstore.ErrUnavailable, wantRetry: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put("a.yaml", "x: 1\n")
			tt.arrange(stub)

			store := storeOn(t, stub.Address(), nil, nil)

			_, getErr := read(t.Context(), store, "a.yaml", "")
			_, listErr := store.List(t.Context(), objectstore.ListRequest{})

			for _, err := range []error{getErr, listErr} {
				fetch, ok := errorAs(err)
				require.True(t, ok, "%v", err)

				assert.Equal(t, tt.wantReason, fetch.Reason)
				assert.Equal(t, tt.wantRetry, fetch.Retryable)
				require.ErrorIs(t, err, tt.wantCause)
				assert.NotContains(t, err.Error(), "PLANTED")
				assert.NotContains(t, err.Error(), stub.Address())
			}
		})
	}
}

// A command that the server never answers ends with the timeout of the socket (reason timeout), and one that the caller
// cancels or lets run out ends with the error of its context.
func TestRedisStore_Failures_Ended(t *testing.T) {
	t.Parallel()

	t.Run("the read timeout of the client", func(t *testing.T) {
		t.Parallel()

		stub := dialtest.StartStub(t, nil, nil)
		stub.Put("a.yaml", "x: 1\n")
		stub.HoldKey("a.yaml", func(ctx context.Context) { <-ctx.Done() })

		store := storeOn(
			t,
			stub.Address(),
			func(o *redis.UniversalOptions) { o.ReadTimeout = 50 * time.Millisecond },
			nil,
		)

		_, err := read(t.Context(), store, "a.yaml", "")

		fetch, ok := errorAs(err)
		require.True(t, ok)
		assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason)
		assert.True(t, fetch.Retryable)
		require.ErrorIs(t, err, redisstore.ErrUnavailable)
	})

	t.Run("the request timeout of the store", func(t *testing.T) {
		t.Parallel()

		stub := dialtest.StartStub(t, nil, nil)
		stub.Put("a.yaml", "x: 1\n")
		stub.HoldKey("a.yaml", func(ctx context.Context) { <-ctx.Done() })

		store := storeOn(t, stub.Address(), func(o *redis.UniversalOptions) { o.ReadTimeout = time.Minute },
			func(c *redisstore.Config) { c.RequestTimeout = 50 * time.Millisecond })

		_, err := read(t.Context(), store, "a.yaml", "")

		require.ErrorIs(t, err, context.DeadlineExceeded)
	})

	t.Run("a deadline that has passed", func(t *testing.T) {
		t.Parallel()

		stub := dialtest.StartStub(t, nil, nil)
		store := storeOn(t, stub.Address(), nil, nil)

		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()

		_, err := read(ctx, store, "a.yaml", "")
		require.ErrorIs(t, err, context.DeadlineExceeded)

		fetch, ok := errorAs(err)
		require.True(t, ok)
		assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason, "a deadline is a timeout, whoever saw it first")
	})

	t.Run("a context that has ended", func(t *testing.T) {
		t.Parallel()

		stub := dialtest.StartStub(t, nil, nil)
		store := storeOn(t, stub.Address(), nil, nil)

		ctx, cancel := context.WithCancel(t.Context())

		cancel()

		_, err := read(ctx, store, "a.yaml", "")
		require.ErrorIs(t, err, context.Canceled)

		_, err = store.List(ctx, objectstore.ListRequest{})
		require.ErrorIs(t, err, context.Canceled)
	})
}

// With TLS the certificate of the server is checked: the CA that signed it is trusted, another one is a refusal that
// says so and holds no address.
func TestRedisStore_TLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		name       string
		wantReason string
		trust      bool
	}{
		{name: "the CA that signed the certificate", trust: true},
		{name: "another CA", wantErr: dialkit.ErrCertificate, wantReason: objectstore.ReasonDenied},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub, caPEM := dialtest.StartTLSStub(t, nil, nil)
			stub.Put("a.yaml", "x: 1\n")

			pool := x509.NewCertPool()
			if tt.trust {
				require.True(t, pool.AppendCertsFromPEM(caPEM))
			}

			store := storeOn(t, stub.Address(), func(o *redis.UniversalOptions) {
				o.TLSConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			}, nil)

			obj, err := read(t.Context(), store, "a.yaml", "")

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, "x: 1\n", string(obj.Bytes))

				return
			}

			fetch, ok := errorAs(err)
			require.True(t, ok)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantReason, fetch.Reason)
			assert.NotContains(t, err.Error(), stub.Address())
		})
	}
}

// A cluster is scanned on every master and read through the redirects of the slots.
func TestRedisStore_Cluster(t *testing.T) {
	t.Parallel()

	cluster := dialtest.StartCluster(t, 3)

	want := make([]string, 0, 30)

	for i := range 30 {
		key := prefixSets + pad(i) + ".yaml"

		want = append(want, key)
		cluster.Put(key, fmt.Sprintf("n: %d\n", i))
		cluster.Put(fmt.Sprintf("goff:f%02d", i), fmt.Sprintf(`{"variations":{"v":%d}}`, i))
	}

	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: cluster.Addresses(), ContextTimeoutEnabled: true, MaxRetries: -1, DisableIdentity: true,
		ReadTimeout: time.Second, DialTimeout: time.Second,
	})

	store, err := redisstore.New(&redisstore.Config{
		Client: client, Cluster: client, FlagFiles: []redisstore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}},
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)
	assert.Equal(t, want, keysOf(page.Entries), "the keys of every node")

	for _, node := range cluster.Nodes() {
		assert.NotEmpty(t, dataCommandsOf(node, "scan"), "every master was scanned")
	}

	obj, err := read(t.Context(), store, "sets/0007.yaml", "")
	require.NoError(t, err)
	assert.Equal(t, "n: 7\n", string(obj.Bytes))

	flags, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Contains(t, string(flags.Bytes), `"f29":{"variations":{"v":29}}`)
	assert.Contains(t, string(flags.Bytes), `"f00":{"variations":{"v":0}}`)

	// a master that cannot be scanned fails the listing: the keys of the others are not served as the whole
	cluster.Nodes()[1].FailCommand("SCAN", replyNoPerm)

	_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
}

// A cluster whose view of the slots leaves some out has no complete listing: the masters it names hold only part of
// the keys, so the listing is a retryable failure, never a short page that reads as the other keys deleted. The next
// listing, with the whole view back, is whole again.
func TestRedisStore_Cluster_SlotsNotCovered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		ranges [][2]int
	}{
		{name: "one third of the slots", ranges: [][2]int{{0, 5460}}},
		{name: "a gap in the middle", ranges: [][2]int{{0, 5460}, {10923, 16383}}},
		{name: "the last slot missing", ranges: [][2]int{{0, 16382}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cluster := dialtest.StartCluster(t, 3)

			for i := range 6 {
				cluster.Put(prefixSets+pad(i)+".yaml", "n: 1\n")
			}

			client := redis.NewClusterClient(&redis.ClusterOptions{
				Addrs: cluster.Addresses(), ContextTimeoutEnabled: true, MaxRetries: -1, DisableIdentity: true,
				ReadTimeout: time.Second, DialTimeout: time.Second,
			})

			store, err := redisstore.New(&redisstore.Config{Client: client, Cluster: client})
			require.NoError(t, err)

			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

			_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			require.NoError(t, err, "the cluster is whole")

			for _, node := range cluster.Nodes() {
				node.FailCommand("CLUSTER", slotsReply(cluster.Nodes()[0].Address(), tt.ranges))
			}

			_, err = store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})

			fetch, ok := errorAs(err)
			require.True(t, ok)
			require.ErrorIs(t, fetch, storekit.ErrSlotsUncovered)
			assert.True(t, fetch.Retryable, "the last good state is kept and the next poll lists again")

			for _, node := range cluster.Nodes() {
				node.FailCommand("CLUSTER", "")
			}

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
			require.NoError(t, err)
			assert.Len(t, page.Entries, 6)
		})
	}
}

// The password and the user name of the client are in no result of the store: not in a failed read, not in a failed
// listing, not when the store or the error is printed with any verb or logged.
func TestRedisStore_NoCredentialInOutput(t *testing.T) {
	t.Parallel()

	password := testsecret.Decode("UExBTlRFRC1SRURJUy1QQVNTV09SRC03NzMx")
	user := "planted-user-4412"

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth("other", "other-password")

	store := storeOn(
		t,
		stub.Address(),
		func(o *redis.UniversalOptions) { o.Username, o.Password = user, password },
		nil,
	)

	_, getErr := read(t.Context(), store, "a.yaml", "")
	_, listErr := store.List(t.Context(), objectstore.ListRequest{})
	_, headErr := store.Head(t.Context(), "a.yaml")

	var logs bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&logs, nil))

	outputs := make([]string, 0, 21)

	for _, value := range []any{getErr, listErr, headErr, store} {
		require.NotNil(t, value)

		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
			outputs = append(outputs, fmt.Sprintf(verb, value))
		}

		logger.LogAttrs(t.Context(), slog.LevelError, "failed", slog.Any("value", value),
			slog.String("text", fmt.Sprint(value)))
	}

	outputs = append(outputs, logs.String())

	for _, out := range outputs {
		assert.NotContains(t, out, password)
		assert.NotContains(t, out, user)
		assert.NotContains(t, out, "other-password")
		assert.NotContains(t, out, stub.Address())
	}

	require.ErrorIs(t, getErr, redisstore.ErrAuth)
}
