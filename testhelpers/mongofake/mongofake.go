// Package mongofake is a fake of a MongoDB server for the tests of the MongoDB flag source: it speaks the wire protocol
// (OP_MSG, and the OP_QUERY of the first handshake) on a loopback port, and answers hello, ping, find (sorted by _id,
// in batches), getMore, killCursors, listCollections and endSessions from collections it keeps in memory. A client that
// uses authMechanism=PLAIN can log in; the other mechanisms are refused. What it models is from the documentation of
// the protocol and the behaviour of the Go driver; it is no MongoDB: the docker tests of the flag source run the real
// server.
package mongofake

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// The operation codes of the wire protocol the fake speaks.
const (
	opReply = 1
	opQuery = 2004
	opMsg   = 2013

	headerLen        = 16
	maxMessage       = 48 << 20
	defaultBatchSize = 101
	checksumFlag     = 1
	flagsLen         = 4
)

// Fault is what the server does with the next data commands (find, getMore, listCollections).
type Fault int

// The faults.
const (
	// FaultNone answers.
	FaultNone Fault = iota
	// FaultUnauthorized answers with the error "Unauthorized" (code 13): the user has no role that reads.
	FaultUnauthorized
	// FaultShutdown answers with the error "InterruptedAtShutdown" (code 11600): a failure that may pass.
	FaultShutdown
	// FaultDrop closes the connection without an answer.
	FaultDrop
)

// Server is a MongoDB fake on a loopback port. Its listener is open from New on.
type Server struct {
	listener net.Listener
	done     chan struct{}
	hold     func(context.Context) error
	data     map[string][]bson.D
	cursors  map[int64]*cursor
	user     string
	password string
	commands []string
	conns    []net.Conn
	wg       sync.WaitGroup
	mu       sync.Mutex
	nextID   int64
	fault    Fault
	faults   map[string]Fault
	secure   bool
}

type cursor struct {
	namespace string
	rest      []bson.D
}

// New starts the server, and closes it when the test ends.
func New(t testing.TB) *Server { return start(t, nil) }

// NewTLS starts a server that speaks TLS with the configuration (its certificate and its versions). The URI of the
// server asks for TLS: tls=true.
func NewTLS(t testing.TB, cfg *tls.Config) *Server { return start(t, cfg) }

func start(t testing.TB, cfg *tls.Config) *Server {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	if cfg != nil {
		listener = tls.NewListener(listener, cfg)
	}

	srv := &Server{
		listener: listener, secure: cfg != nil, done: make(chan struct{}), data: map[string][]bson.D{}, cursors: map[int64]*cursor{},
		nextID: 1,
	}

	srv.wg.Add(1)

	go srv.accept()

	t.Cleanup(srv.Close)

	return srv
}

// Host is the address of the server, host and port.
func (s *Server) Host() string { return s.listener.Addr().String() }

// URI is the connection string of the server, without credentials (with tls=true for a server of [NewTLS]).
func (s *Server) URI() string {
	if s.secure {
		return "mongodb://" + s.Host() + "/?tls=true"
	}

	return "mongodb://" + s.Host()
}

// Require makes the server ask for a login: the user and the password of authMechanism=PLAIN. The URI of such a client
// is "mongodb://user:password@host/?authMechanism=PLAIN".
func (s *Server) Require(user, password string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.user, s.password = user, password
}

// Set replaces the documents of the collection of the database; no document makes an empty collection that exists.
func (s *Server) Set(database, collection string, docs ...bson.D) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data[database+"."+collection] = slices.Clone(docs)
	if docs == nil {
		s.data[database+"."+collection] = []bson.D{}
	}
}

// Drop removes the collection.
func (s *Server) Drop(database, collection string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.data, database+"."+collection)
}

// Inject makes the data commands fail the way the fault says until it is called again with [FaultNone].
func (s *Server) Inject(fault Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fault = fault
}

// InjectOn is [Server.Inject] for one command (find, getMore or listCollections); the fault of the command wins over the
// one of Inject.
func (s *Server) InjectOn(command string, fault Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.faults == nil {
		s.faults = map[string]Fault{}
	}

	s.faults[command] = fault
}

// Hold makes the data commands wait for hook before they are answered; a hook that returns an error closes the
// connection. The context of the hook ends when the connection or the server closes. Nil removes the hold.
func (s *Server) Hold(hook func(context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hold = hook
}

// Commands are the data commands the server received so far, as "name database.collection" (listCollections as
// "listCollections database").
func (s *Server) Commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.commands)
}

// Close stops the server and closes its connections. It is safe to call twice.
func (s *Server) Close() {
	s.mu.Lock()

	select {
	case <-s.done:
		s.mu.Unlock()

		return
	default:
		close(s.done)
	}

	conns := slices.Clone(s.conns)
	s.mu.Unlock()

	_ = s.listener.Close()

	for _, conn := range conns {
		_ = conn.Close()
	}

	s.wg.Wait()
}

func (s *Server) accept() {
	defer s.wg.Done()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.mu.Unlock()

		s.wg.Add(1)

		go s.serve(conn)
	}
}

// session is what one connection has done: whether it logged in.
type session struct{ loggedIn bool }

// message is one request.
type message struct {
	command bson.Raw
	id      int32
	legacy  bool
}

func (s *Server) serve(conn net.Conn) {
	defer s.wg.Done()
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		select {
		case <-s.done:
			cancel()
		case <-ctx.Done():
		}
	}()

	var session session

	for {
		msg, err := readMessage(conn)
		if err != nil {
			return
		}

		reply, keep := s.handle(ctx, &session, msg)
		if !keep {
			return
		}

		_, err = conn.Write(frame(msg, reply))
		if err != nil {
			return
		}
	}
}

// readMessage reads one request: OP_MSG with a body section, or the OP_QUERY of the first handshake.
func readMessage(conn net.Conn) (*message, error) {
	head := make([]byte, headerLen)

	_, err := io.ReadFull(conn, head)
	if err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}

	length := int(binary.LittleEndian.Uint32(head))
	if length < headerLen || length > maxMessage {
		return nil, errors.New("mongofake: bad message length")
	}

	body := make([]byte, length-headerLen)

	_, err = io.ReadFull(conn, body)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}

	msg := &message{id: int32(binary.LittleEndian.Uint32(head[4:]))} //nolint:gosec // a request id is a wire int32

	switch binary.LittleEndian.Uint32(head[12:]) {
	case opQuery:
		msg.legacy = true

		// flags, the collection name, skip and return counts, then the query document
		_, rest, found := bytes.Cut(body[flagsLen:], []byte{0})
		if !found || len(rest) < 8 {
			return nil, errors.New("mongofake: bad OP_QUERY")
		}

		msg.command = bson.Raw(rest[8:])
	case opMsg:
		flags := binary.LittleEndian.Uint32(body)
		if flags&checksumFlag != 0 {
			body = body[:len(body)-flagsLen]
		}

		if len(body) < flagsLen+1+flagsLen || body[flagsLen] != 0 {
			return nil, errors.New("mongofake: no body section")
		}

		msg.command = bson.Raw(body[flagsLen+1:])
	default:
		return nil, errors.New("mongofake: unsupported operation")
	}

	return msg, nil
}

// frame wraps the reply document in the message that answers msg.
func frame(msg *message, reply bson.D) []byte {
	doc, _ := bson.Marshal(reply)

	var payload []byte

	op := uint32(opMsg)

	if msg.legacy {
		op = opReply
		payload = binary.LittleEndian.AppendUint32(payload, 8) // AwaitCapable
		payload = binary.LittleEndian.AppendUint64(payload, 0) // no cursor
		payload = binary.LittleEndian.AppendUint32(payload, 0) // starting from
		payload = binary.LittleEndian.AppendUint32(payload, 1) // one document
	} else {
		payload = binary.LittleEndian.AppendUint32(payload, 0) // flag bits
		payload = append(payload, 0)                           // the body section
	}

	payload = append(payload, doc...)

	out := binary.LittleEndian.AppendUint32(nil, uint32(headerLen+len(payload))) //nolint:gosec // bounded by the message size
	out = binary.LittleEndian.AppendUint32(out, 1)
	out = binary.LittleEndian.AppendUint32(out, uint32(msg.id)) //nolint:gosec // the id as it came
	out = binary.LittleEndian.AppendUint32(out, op)

	return append(out, payload...)
}

func ok(fields ...bson.E) bson.D { return append(fields, bson.E{Key: "ok", Value: 1.0}) }

func failure(code int32, name, text string) bson.D {
	return bson.D{
		{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: text},
		{Key: "code", Value: code},
		{Key: "codeName", Value: name},
	}
}

func helloAnswer() bson.D {
	return ok(
		bson.E{Key: "ismaster", Value: true}, bson.E{Key: "isWritablePrimary", Value: true},
		bson.E{Key: "helloOk", Value: true}, bson.E{Key: "maxBsonObjectSize", Value: int32(16 << 20)},
		bson.E{Key: "maxMessageSizeBytes", Value: int32(48_000_000)}, bson.E{Key: "maxWriteBatchSize", Value: int32(100_000)},
		bson.E{Key: "minWireVersion", Value: int32(0)}, bson.E{Key: "maxWireVersion", Value: int32(17)},
		bson.E{Key: "logicalSessionTimeoutMinutes", Value: int32(30)},
	)
}

// handle answers one command, and says whether the connection stays open.
func (s *Server) handle(ctx context.Context, session *session, msg *message) (bson.D, bool) {
	first, err := msg.command.IndexErr(0)
	if err != nil {
		return failure(2, "BadValue", "no command"), true
	}

	name := first.Key()

	switch name {
	case "hello", "isMaster", "ismaster":
		return helloAnswer(), true
	case "ping", "endSessions", "killCursors":
		return ok(), true
	case "saslStart":
		reply, accepted := s.login(msg.command)
		session.loggedIn = accepted

		return reply, true
	case "find", "getMore", "listCollections":
		return s.answerData(ctx, session, name, msg.command)
	}

	return failure(59, "CommandNotFound", "no such command"), true
}

// login answers saslStart: authMechanism=PLAIN with the user and the password of [Server.Require].
func (s *Server) login(command bson.Raw) (bson.D, bool) {
	s.mu.Lock()
	user, password := s.user, s.password
	s.mu.Unlock()

	mechanism, _ := command.Lookup("mechanism").StringValueOK()
	if mechanism != "PLAIN" || user == "" {
		return failure(18, "AuthenticationFailed", "Authentication failed."), false
	}

	_, payload, isBinary := command.Lookup("payload").BinaryOK()
	if !isBinary || !bytes.Equal(payload, []byte("\x00"+user+"\x00"+password)) {
		return failure(18, "AuthenticationFailed", "Authentication failed."), false
	}

	return ok(bson.E{Key: "conversationId", Value: int32(1)}, bson.E{Key: "done", Value: true},
		bson.E{Key: "payload", Value: primitive.Binary{Data: []byte{}}}), true
}

// answerData answers a command that reads the data: the login, the fault, the hold, then the answer.
func (s *Server) answerData(ctx context.Context, session *session, name string, command bson.Raw) (bson.D, bool) {
	database, _ := command.Lookup("$db").StringValueOK()
	collection, _ := command.Lookup(name).StringValueOK()
	if name == "getMore" {
		collection, _ = command.Lookup("collection").StringValueOK()
	}

	s.mu.Lock()
	user := s.user
	fault, hold := s.fault, s.hold

	if own, found := s.faults[name]; found {
		fault = own
	}

	s.commands = append(s.commands, record(name, database, collection))
	s.mu.Unlock()

	if user != "" && !session.loggedIn {
		return failure(13, "Unauthorized", "command "+name+" requires authentication"), true
	}

	if hold != nil && hold(ctx) != nil {
		return nil, false
	}

	switch fault {
	case FaultUnauthorized:
		return failure(13, "Unauthorized", "not authorized on "+database+" to execute command { "+name+": ... }"), true
	case FaultShutdown:
		return failure(11600, "InterruptedAtShutdown", "interrupted at shutdown"), true
	case FaultDrop:
		return nil, false
	case FaultNone:
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch name {
	case "find":
		return s.find(database, collection, command), true
	case "getMore":
		return s.getMore(command), true
	}

	return s.listCollections(database, command), true
}

func record(name, database, collection string) string {
	if name == "listCollections" {
		return name + " " + database
	}

	return name + " " + database + "." + collection
}

// find answers with the first batch of the collection in the order of the _id.
func (s *Server) find(database, collection string, command bson.Raw) bson.D {
	namespace := database + "." + collection

	docs := slices.Clone(s.data[namespace])

	slices.SortStableFunc(docs, func(a, b bson.D) int { return compareID(a, b) })

	size := defaultBatchSize
	if n, isInt := intValue(command.Lookup("batchSize")); isInt && n > 0 {
		size = n
	}

	return s.batch("firstBatch", namespace, docs, size)
}

func (s *Server) getMore(command bson.Raw) bson.D {
	id, _ := command.Lookup("getMore").Int64OK()
	cur, found := s.cursors[id]

	if !found {
		return failure(43, "CursorNotFound", "cursor id not found")
	}

	size := defaultBatchSize
	if n, isInt := intValue(command.Lookup("batchSize")); isInt && n > 0 {
		size = n
	}

	delete(s.cursors, id)

	return s.batch("nextBatch", cur.namespace, cur.rest, size)
}

// batch answers with the first size documents and keeps a cursor for the rest.
func (s *Server) batch(key, namespace string, docs []bson.D, size int) bson.D {
	var id int64

	rest := docs[min(size, len(docs)):]
	docs = docs[:min(size, len(docs))]

	if len(rest) > 0 {
		id = s.nextID
		s.nextID++
		s.cursors[id] = &cursor{namespace: namespace, rest: rest}
	}

	return ok(bson.E{Key: "cursor", Value: bson.D{
		{Key: key, Value: bson.A(toA(docs))}, {Key: "id", Value: id}, {Key: "ns", Value: namespace},
	}})
}

func toA(docs []bson.D) []any {
	out := make([]any, 0, len(docs))
	for _, doc := range docs {
		out = append(out, doc)
	}

	return out
}

// listCollections answers with the collection that the filter names (the only filter the store sends is a name).
func (s *Server) listCollections(database string, command bson.Raw) bson.D {
	want, _ := command.Lookup("filter", "name").StringValueOK()

	var names []bson.D

	for namespace := range s.data {
		db, name, _ := cut(namespace)
		if db == database && (want == "" || want == name) {
			names = append(names, bson.D{{Key: "name", Value: name}, {Key: "type", Value: "collection"}})
		}
	}

	return ok(bson.E{Key: "cursor", Value: bson.D{
		{Key: "firstBatch", Value: bson.A(toA(names))},
		{Key: "id", Value: int64(0)},
		{Key: "ns", Value: database + ".$cmd.listCollections"},
	}})
}

func cut(namespace string) (string, string, bool) {
	before, after, found := bytes.Cut([]byte(namespace), []byte("."))

	return string(before), string(after), found
}

func intValue(value bson.RawValue) (int, bool) {
	switch value.Type {
	case bsontype.Int32:
		return int(value.Int32()), true
	case bsontype.Int64:
		return int(value.Int64()), true
	case bsontype.Double:
		return int(value.Double()), true
	}

	return 0, false
}

// compareID orders documents by _id: numbers before strings, each in their own order.
func compareID(a, b bson.D) int {
	left, right := idOf(a), idOf(b)

	switch l := left.(type) {
	case string:
		if r, isString := right.(string); isString {
			return compareOrdered(l, r)
		}

		return 1
	case int:
		if r, isInt := right.(int); isInt {
			return compareOrdered(l, r)
		}
	}

	return -1
}

func compareOrdered[T int | string](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

func idOf(doc bson.D) any {
	for _, element := range doc {
		if element.Key != "_id" {
			continue
		}

		switch id := element.Value.(type) {
		case int:
			return id
		case int32:
			return int(id)
		case int64:
			return int(id)
		case string:
			return id
		}
	}

	return -1
}
