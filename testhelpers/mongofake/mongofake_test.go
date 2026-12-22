package mongofake_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	database = "db"
	fieldID  = "_id"
	// closeBound is how long Close may take: far more than it needs, so that only a hang fails.
	closeBound = 30 * time.Second
)

// connect is a driver client of the server with the retries off, so that a failure is the failure of the server.
func connect(t *testing.T, uri string, mod func(*options.ClientOptions)) *mongo.Client {
	t.Helper()

	opts := options.Client().ApplyURI(uri).SetRetryReads(false)
	if mod != nil {
		mod(opts)
	}

	client, err := mongo.Connect(opts)
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	return client
}

func ids(t *testing.T, cursor *mongo.Cursor) []any {
	t.Helper()

	var out []any

	for cursor.Next(t.Context()) {
		id := cursor.Current.Lookup(fieldID)
		if text, isText := id.StringValueOK(); isText {
			out = append(out, text)

			continue
		}

		number, _ := id.AsInt64OK()
		out = append(out, number)
	}

	require.NoError(t, cursor.Err())

	return out
}

func TestMongoFakeServer_Find(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		docs      []bson.D
		wantIDs   []any
		batchSize int32
	}{
		{name: "no collection documents", docs: []bson.D{}, wantIDs: nil},
		{
			name: "numbers of every width sort by value",
			docs: []bson.D{
				{{Key: fieldID, Value: int64(10)}},
				{{Key: fieldID, Value: int32(2)}},
				{{Key: fieldID, Value: 3}},
			},
			wantIDs: []any{int64(2), int64(3), int64(10)},
		},
		{
			name:    "strings sort and come after numbers",
			docs:    []bson.D{{{Key: fieldID, Value: "b"}}, {{Key: fieldID, Value: "a"}}, {{Key: fieldID, Value: 1}}},
			wantIDs: []any{int64(1), "a", "b"},
		},
		{
			name:      "batches are read with getMore",
			batchSize: 2,
			docs: []bson.D{
				{{Key: fieldID, Value: 3}},
				{{Key: fieldID, Value: 1}},
				{{Key: fieldID, Value: 2}},
				{{Key: fieldID, Value: 5}},
				{{Key: fieldID, Value: 4}},
			},
			wantIDs: []any{int64(1), int64(2), int64(3), int64(4), int64(5)},
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Set(database, "c", tcase.docs...)

			cursor, err := connect(t, srv.URI(), nil).Database(database).Collection("c").
				Find(t.Context(), bson.D{}, options.Find().SetSort(bson.D{{Key: fieldID, Value: 1}}).SetBatchSize(tcase.batchSize))
			require.NoError(t, err)
			assert.Equal(t, tcase.wantIDs, ids(t, cursor))
			assert.Contains(t, srv.Commands(), "find db.c")

			if tcase.batchSize > 0 {
				assert.Contains(t, srv.Commands(), "getMore db.c")
			}
		})
	}
}

func TestMongoFakeServer_ListCollections(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, "one", bson.D{{Key: fieldID, Value: 1}})
	srv.Set(database, "two")
	srv.Set("other", "three")
	srv.Drop(database, "one")

	target := connect(t, srv.URI(), nil).Database(database)

	names, err := target.ListCollectionNames(t.Context(), bson.D{})
	require.NoError(t, err)
	assert.Equal(t, []string{"two"}, names)

	names, err = target.ListCollectionNames(t.Context(), bson.D{{Key: "name", Value: "nope"}})
	require.NoError(t, err)
	assert.Empty(t, names)
	assert.Contains(t, srv.Commands(), "listCollections db")
}

func TestMongoFakeServer_Faults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		fault    mongofake.Fault
		wantCode int32
		wantDrop bool
	}{
		{name: "unauthorized", fault: mongofake.FaultUnauthorized, wantCode: 13},
		{name: "shutdown", fault: mongofake.FaultShutdown, wantCode: 11600},
		{name: "drop", fault: mongofake.FaultDrop, wantDrop: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Set(database, "c", bson.D{{Key: fieldID, Value: 1}})
			srv.InjectOn("find", tcase.fault)

			coll := connect(t, srv.URI(), nil).Database(database).Collection("c")

			_, err := coll.Find(t.Context(), bson.D{})
			require.Error(t, err)

			if !tcase.wantDrop {
				command, ok := errors.AsType[mongo.CommandError](err)
				require.True(t, ok, "%T", err)
				assert.Equal(t, tcase.wantCode, command.Code)
			}

			srv.InjectOn("find", mongofake.FaultNone)

			_, err = coll.Find(t.Context(), bson.D{})
			require.NoError(t, err)

			// a fault for all the data commands, and the one of a command wins
			srv.Inject(tcase.fault)

			_, err = coll.Find(t.Context(), bson.D{})
			require.NoError(t, err, "the fault of the command wins over the general one")
		})
	}
}

func TestMongoFakeServer_Hold(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, "c")

	entered := make(chan struct{}, 1)

	srv.Hold(func(context.Context) error {
		entered <- struct{}{}

		return io.ErrClosedPipe
	})

	_, err := connect(t, srv.URI(), nil).Database(database).Collection("c").Find(t.Context(), bson.D{})
	require.Error(t, err, "a hook that fails closes the connection")
	<-entered

	srv.Hold(nil)

	_, err = connect(t, srv.URI(), nil).Database(database).Collection("c").Find(t.Context(), bson.D{})
	require.NoError(t, err)
}

func TestMongoFakeServer_Login(t *testing.T) {
	t.Parallel()

	tests := []struct {
		uri     func(host string) string
		name    string
		wantErr bool
	}{
		{
			name: "the right password",
			uri: func(h string) string {
				return "mongodb://u:" + testsecret.Decode("cA==") + "@" + h + "/?authMechanism=PLAIN"
			},
		},
		{
			name: "a wrong password",
			uri: func(h string) string {
				return "mongodb://u:" + testsecret.Decode("eA==") + "@" + h + "/?authMechanism=PLAIN"
			},
			wantErr: true,
		},
		{
			name:    "another mechanism",
			uri:     func(h string) string { return "mongodb://u:" + testsecret.Decode("cA==") + "@" + h },
			wantErr: true,
		},
		{name: "no login", uri: func(h string) string { return "mongodb://" + h }, wantErr: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Require("u", "p")
			srv.Set(database, "c")

			_, err := connect(
				t,
				tcase.uri(srv.Host()),
				nil,
			).Database(database).
				Collection("c").
				Find(t.Context(), bson.D{})
			assert.Equal(t, tcase.wantErr, err != nil, "%v", err)
		})
	}
}

func TestMongoFakeServer_Commands(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)

	client := connect(t, srv.URI(), nil)
	require.NoError(t, client.Ping(t.Context(), nil))

	err := client.Database(database).RunCommand(t.Context(), bson.D{{Key: "nope", Value: 1}}).Err()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no such command")
}

func TestMongoFakeServer_TLS(t *testing.T) {
	t.Parallel()

	cert := selfSigned(t)

	srv := mongofake.NewTLS(t, &tls.Config{Certificates: []tls.Certificate{cert}})
	srv.Set(database, "c")

	assert.Contains(t, srv.URI(), "tls=true")

	_, err := connect(t, srv.URI(), func(opts *options.ClientOptions) {
		opts.TLSConfig.InsecureSkipVerify = true
	}).Database(database).Collection("c").Find(t.Context(), bson.D{})
	require.NoError(t, err)
}

// raw sends bytes to the server and reports whether it closed the connection, with what it answered.
func raw(t *testing.T, srv *mongofake.Server, payload []byte) bool {
	t.Helper()

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Host())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }()

	_, err = conn.Write(payload)
	require.NoError(t, err)

	buf := make([]byte, 1)
	_, err = io.ReadFull(conn, buf)

	return err == nil
}

func header(length, op uint32) []byte {
	out := binary.LittleEndian.AppendUint32(nil, length)
	out = binary.LittleEndian.AppendUint32(out, 1)
	out = binary.LittleEndian.AppendUint32(out, 0)

	return binary.LittleEndian.AppendUint32(out, op)
}

func TestMongoFakeServer_BadMessages(t *testing.T) {
	t.Parallel()

	doc, err := bson.Marshal(bson.D{{Key: "ping", Value: 1}})
	require.NoError(t, err)

	msg := func(sections ...byte) []byte {
		body := binary.LittleEndian.AppendUint32(nil, 0)
		body = append(body, sections...)

		return append(header(uint32(min(max(16+len(body), 0), math.MaxUint32)), 2013), body...)
	}

	tests := []struct {
		name         string
		payload      []byte
		wantAnswered bool
	}{
		{name: "a length under the header", payload: header(4, 2013)},
		{name: "a length over the bound", payload: header(1<<30, 2013)},
		{name: "an operation the fake does not speak", payload: append(header(16+4, 2012), 0, 0, 0, 0)},
		{name: "an OP_MSG without a body section", payload: msg(1)},
		{name: "an OP_QUERY that is cut", payload: append(header(16+4, 2004), 0, 0, 0, 0)},
		{name: "a ping", payload: msg(append([]byte{0}, doc...)...), wantAnswered: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)

			assert.Equal(t, tcase.wantAnswered, raw(t, srv, tcase.payload), tcase.name)
		})
	}
}

func TestMongoFakeServer_CloseTwice(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Close()
	srv.Close()
}

// A second Close, also one at the same time, returns only after the first one has finished: every goroutine of the
// server has ended then. The hook of the test holds the goroutine of a connection; it ends after both calls started.
func TestMongoFakeServer_ConcurrentCloseWaitsForTheFirst(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, "c")

	var (
		entered      = make(chan struct{}, 1)
		release      = make(chan struct{})
		hookReturned atomic.Bool
		closers      sync.WaitGroup
		early        atomic.Int32
	)

	srv.Hold(func(context.Context) error {
		entered <- struct{}{}

		<-release // the hook ignores the end of its context: the goroutine of the connection stays

		hookReturned.Store(true)

		return nil
	})

	coll := connect(t, srv.URI(), nil).Database(database).Collection("c")

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	go func() { _, _ = coll.Find(t.Context(), bson.D{}) }()

	<-entered

	started := make(chan struct{}, 2)

	closeAndCheck := func() {
		defer closers.Done()

		started <- struct{}{}

		srv.Close()

		if !hookReturned.Load() {
			early.Add(1)
		}
	}

	closers.Add(1)

	go closeAndCheck()

	<-started

	// the first Close has closed the listener when a connection is refused
	require.Eventually(t, func() bool {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Host())
		if err != nil {
			return true
		}

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()

		return false
	}, closeBound, time.Millisecond)

	closers.Add(1)

	go closeAndCheck()

	<-started

	close(release)
	closers.Wait()

	assert.Zero(t, early.Load(), "a Close returned before the goroutine of the connection had ended")
}

// Close returns even when clients connect while it runs, and keep their connections open: a connection that was
// accepted after Close took its list of connections is closed too.
func TestMongoFakeServer_CloseWhileClientsConnect(t *testing.T) {
	t.Parallel()

	const rounds = 40

	for range rounds {
		srv := mongofake.New(t)
		held := dialUntilClosed(t, srv.Host())

		closed := make(chan struct{})

		go func() {
			defer close(closed)

			srv.Close()
		}()

		require.Eventually(t, func() bool {
			select {
			case <-closed:
				return true
			default:
				return false
			}
		}, closeBound, time.Millisecond, "Close did not return: a connection accepted during Close was left open")

		for _, conn := range held() {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	}
}

// dialUntilClosed connects to addr from four goroutines, as fast as it can and keeping every connection open, until
// the test ends or the returned function is called; that function stops the goroutines, waits for them and returns
// the connections. The cleanup of the test does the same and closes the connections, if the test fails before.
func dialUntilClosed(t *testing.T, addr string) func() []net.Conn {
	t.Helper()

	const dialers = 4

	var (
		dialing sync.WaitGroup
		mu      sync.Mutex
		conns   []net.Conn
	)

	stop := make(chan struct{})

	for range dialers {
		dialing.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
				if err != nil {
					continue
				}

				mu.Lock()

				conns = append(conns, conn)

				mu.Unlock()
			}
		})
	}

	var once sync.Once

	// stopAll ends the dialers and waits for them, once, whoever asks first: the caller, or the cleanup when the test
	// fails before the caller does
	stopAll := func() []net.Conn {
		once.Do(func() {
			close(stop)
			dialing.Wait()
		})

		return conns
	}

	t.Cleanup(func() {
		for _, conn := range stopAll() {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	})

	return stopAll
}

// selfSigned is a certificate that the server presents; the client of the test does not check it.
func selfSigned(t *testing.T) tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "mongofake"}}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestMongoFakeServer_FindOrder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		sort    bson.D
		wantIDs []any
	}{
		{name: "no sort is the natural order", sort: nil, wantIDs: []any{int64(3), int64(1), int64(2)}},
		{name: "ascending", sort: bson.D{{Key: fieldID, Value: 1}}, wantIDs: []any{int64(1), int64(2), int64(3)}},
		{name: "descending", sort: bson.D{{Key: fieldID, Value: -1}}, wantIDs: []any{int64(3), int64(2), int64(1)}},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Set(database, "c", bson.D{{Key: fieldID, Value: 3}}, bson.D{{Key: fieldID, Value: 1}},
				bson.D{{Key: fieldID, Value: 2}})

			opts := options.Find()
			if tcase.sort != nil {
				opts.SetSort(tcase.sort)
			}

			cursor, err := connect(
				t,
				srv.URI(),
				nil,
			).Database(database).
				Collection("c").
				Find(t.Context(), bson.D{}, opts)
			require.NoError(t, err)
			assert.Equal(t, tcase.wantIDs, ids(t, cursor))
		})
	}
}

func TestMongoFakeServer_OpenCursors(t *testing.T) {
	t.Parallel()

	srv := mongofake.New(t)
	srv.Set(database, "c", bson.D{{Key: fieldID, Value: 1}}, bson.D{{Key: fieldID, Value: 2}},
		bson.D{{Key: fieldID, Value: 3}})

	coll := connect(t, srv.URI(), nil).Database(database).Collection("c")

	cursor, err := coll.Find(t.Context(), bson.D{}, options.Find().SetBatchSize(1))
	require.NoError(t, err)
	assert.Equal(t, 1, srv.OpenCursors(), "documents are left: the cursor is open")

	require.NoError(t, cursor.Close(t.Context()))
	assert.Equal(t, 0, srv.OpenCursors(), "killCursors ends it")

	cursor, err = coll.Find(t.Context(), bson.D{}, options.Find().SetBatchSize(1))
	require.NoError(t, err)
	assert.Len(t, ids(t, cursor), 3)
	assert.Equal(t, 0, srv.OpenCursors(), "a cursor read to its end is gone")
}

func TestMongoFakeServer_InMemory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.Set(database, "c", bson.D{{Key: fieldID, Value: 1}}, bson.D{{Key: fieldID, Value: 2}})

		client := connect(t, srv.URI(), func(o *options.ClientOptions) {
			o.SetDialer(srv)
		})

		cursor, err := client.Database(database).Collection("c").Find(t.Context(), bson.D{})
		require.NoError(t, err)
		assert.Equal(t, []any{int64(1), int64(2)}, ids(t, cursor))

		canceled, stop := context.WithCancel(t.Context())
		stop()

		_, dialErr := srv.DialContext(canceled, "tcp", srv.Host())
		require.ErrorIs(t, dialErr, context.Canceled)

		srv.Close()

		_, closedErr := srv.DialContext(t.Context(), "tcp", srv.Host())
		require.Error(t, closedErr)
	})
}
