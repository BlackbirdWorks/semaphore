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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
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
	awaitCapable     = 8

	// The fields of the answer to hello, and the codes of the errors, as MongoDB 6 sends them.
	maxBSONSize        = 16 << 20
	maxMessageBytes    = 48_000_000
	maxBatchWrite      = 100_000
	maxWireVersion     = 17
	sessionMinutes     = 30
	codeInternal       = 1
	codeBadValue       = 2
	codeIndexMissing   = 27
	codeUnauthorized   = 13
	codeAuthFailed     = 18
	codeCommandMissing = 59
	codeCursorMissing  = 43
	codeShutdown       = 11600

	commandFind   = "find"
	commandGet    = "getMore"
	commandList   = "listCollections"
	fieldID       = "_id"
	fieldDatabase = "$db"
)

// The faults.
const (
	// FaultNone answers.
	FaultNone Fault = iota
	// FaultUnauthorized answers with the error "Unauthorized" (code 13): the user has no role that reads.
	FaultUnauthorized
	// FaultShutdown answers with the error "InterruptedAtShutdown" (code 11600): a failure that may pass.
	FaultShutdown
	// FaultError answers with the error "InternalError" (code 1): a failure of the command that the driver does not take
	// for a server that is down (the server stays selectable).
	FaultError
	// FaultBadValue answers with the error "BadValue" (code 2) for a reason other than a hint that names no index: a
	// statement the server refuses.
	FaultBadValue
	// FaultDrop closes the connection without an answer.
	FaultDrop
	// FaultDropAfterAnswer answers, then closes the connection: on saslStart it is the refusal of a wrong password
	// followed by a socket that the server shuts at once.
	FaultDropAfterAnswer
)

// The failures of a request that the fake cannot read.
var (
	errLength    = errors.New("mongofake: bad message length")
	errQuery     = errors.New("mongofake: bad OP_QUERY")
	errNoBody    = errors.New("mongofake: no body section")
	errOperation = errors.New("mongofake: unsupported operation")
	errClosed    = errors.New("mongofake: server closed")
)

// Fault is what the server does with the next data commands (find, getMore, listCollections).
type Fault int

// Server is a MongoDB fake on a loopback port. Its listener is open from New on.
type Server struct {
	listener    net.Listener
	faults      map[string]Fault
	closed      chan struct{}
	hold        func(context.Context) error
	data        map[string][]bson.D
	cursors     map[int64]*cursor
	indexes     map[string]map[string]bson.D
	done        chan struct{}
	host        string
	password    string
	user        string
	conns       []net.Conn
	commands    []string
	changes     changeLog
	wg          sync.WaitGroup
	fault       Fault
	clockMs     atomic.Int64
	reads       atomic.Int64
	maxDocument atomic.Int64
	groupMemory atomic.Int64
	snapshots   atomic.Int64
	nextID      int64
	mu          sync.Mutex
	groupCode   atomic.Int32
	snapshot    atomic.Bool
	secondary   atomic.Bool
	secure      bool
}

type cursor struct {
	namespace string
	rest      []bson.D
}

// session is what one connection has done: whether it logged in.
type session struct{ loggedIn bool }

// message is one request.
type message struct {
	command bson.Raw
	id      uint32
	legacy  bool
}

// New starts the server, and closes it when the test ends.
func New(tb testing.TB) *Server {
	tb.Helper()

	return start(tb, nil)
}

// NewTLS starts a server that speaks TLS with the configuration (its certificate and its versions). The URI of the
// server asks for TLS: tls=true.
func NewTLS(tb testing.TB, cfg *tls.Config) *Server {
	tb.Helper()

	return start(tb, cfg)
}

// NewInMemory starts a server without a TCP listener, for tests inside a testing/synctest bubble that dial it
// through [Server.DialContext]. Its URI sets directConnection=true.
func NewInMemory(tb testing.TB) *Server {
	tb.Helper()

	srv := &Server{
		host:    "127.0.0.1:27017",
		done:    make(chan struct{}),
		closed:  make(chan struct{}),
		data:    map[string][]bson.D{},
		cursors: map[int64]*cursor{},
		nextID:  1,
	}

	tb.Cleanup(srv.Close)

	return srv
}

func start(tb testing.TB, cfg *tls.Config) *Server {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	if cfg != nil {
		listener = tls.NewListener(listener, cfg)
	}

	srv := &Server{
		listener: listener,
		host:     listener.Addr().String(),
		secure:   cfg != nil,
		done:     make(chan struct{}),
		closed:   make(chan struct{}),
		data:     map[string][]bson.D{},
		cursors:  map[int64]*cursor{},
		nextID:   1,
	}

	srv.wg.Go(srv.accept)

	tb.Cleanup(srv.Close)

	return srv
}

// Host is the address of the server, host and port.
func (s *Server) Host() string { return s.host }

// URI is the connection string of the server, without credentials (with tls=true for a server of [NewTLS]).
func (s *Server) URI() string {
	if s.secure {
		return "mongodb://" + s.host + "/?tls=true"
	}

	if s.listener == nil {
		return "mongodb://" + s.host + "/?directConnection=true"
	}

	return "mongodb://" + s.host
}

// DialContext opens an in-memory pipe connection to the server, matching the signature of [net.Dialer.DialContext].
func (s *Server) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("mongofake dial: %w", err)
	}

	clientConn, serverConn := net.Pipe()
	if !s.attachConn(context.WithoutCancel(ctx), serverConn) {
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		_ = clientConn.Close()
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		_ = serverConn.Close()

		return nil, errClosed
	}

	return clientConn, nil
}

// Require makes the server ask for a login: the user and the password of authMechanism=PLAIN. The URI of such a client
// is "mongodb://user:<password>@host/?authMechanism=PLAIN".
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

	s.emitLocked(database, collection, operationUpdate)
}

// Drop removes the collection.
func (s *Server) Drop(database, collection string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.data, database+"."+collection)
	s.emitLocked(database, collection, operationDrop)
}

// Inject makes the data commands fail the way the fault says until it is called again with [FaultNone].
func (s *Server) Inject(fault Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fault = fault
}

// InjectOn is [Server.Inject] for one command (find, getMore or listCollections); the fault of the command wins over
// the one of Inject.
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

// OpenCursors is the number of cursors that the server still keeps: a cursor is kept for the documents that no batch
// has carried yet, and ends when its last batch is read or when the client kills it.
func (s *Server) OpenCursors() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.cursors)
}

// Close stops the server and closes its connections, and returns when every goroutine of the server has ended. It is
// safe to call twice, also at the same time: each call returns only after the first one has finished.
func (s *Server) Close() {
	s.mu.Lock()

	select {
	case <-s.done:
		s.mu.Unlock()
		<-s.closed

		return
	default:
		close(s.done)
	}

	conns := slices.Clone(s.conns)
	s.mu.Unlock()

	if s.listener != nil {
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		_ = s.listener.Close()
	}

	for _, conn := range conns {
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		_ = conn.Close()
	}

	s.wg.Wait()
	close(s.closed)
}

// SetSecondary makes hello answer as a secondary (true) or as a primary (false), from the next answer on: a step-down.
func (s *Server) SetSecondary(secondary bool) { s.secondary.Store(secondary) }

// AddIndex tells the server that the collection has an index of the name and the keys, as createIndexes does.
func (s *Server) AddIndex(database, collection, name string, keys bson.D) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.addIndexLocked(database+"."+collection, name, keys)
}

// DropIndex removes the index of the name, as dropIndexes does.
func (s *Server) DropIndex(database, collection, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.indexes[database+"."+collection], name)
}

func (s *Server) attachConn(ctx context.Context, conn net.Conn) bool {
	s.mu.Lock()

	select {
	case <-s.done:
		s.mu.Unlock()

		return false
	default:
	}

	s.conns = append(s.conns, conn)
	s.wg.Add(1)
	s.mu.Unlock()

	go s.serve(ctx, conn)

	return true
}

func (s *Server) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()

		select {
		case <-s.done:
			// Close took its list of connections before this one was in it: nobody else closes it
			s.mu.Unlock()

			//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
			_ = conn.Close()

			return
		default:
		}

		s.conns = append(s.conns, conn)
		s.mu.Unlock()

		s.wg.Add(1)

		go s.serve(context.Background(), conn)
	}
}

func (s *Server) serve(parent context.Context, conn net.Conn) {
	defer s.wg.Done()
	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	go func() {
		select {
		case <-s.done:
			cancel()
		case <-ctx.Done():
		}
	}()

	var state session

	for {
		msg, err := readMessage(conn)
		if err != nil {
			return
		}

		reply, keep := s.handle(ctx, &state, msg)
		if reply != nil {
			_, err = conn.Write(frame(msg, reply))
			if err != nil {
				return
			}
		}

		if !keep {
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
		return nil, errLength
	}

	body := make([]byte, length-headerLen)

	_, err = io.ReadFull(conn, body)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}

	msg := &message{id: binary.LittleEndian.Uint32(head[4:])}

	switch binary.LittleEndian.Uint32(head[12:]) {
	case opQuery:
		msg.legacy = true

		// flags, the collection name, skip and return counts, then the query document
		_, rest, found := bytes.Cut(body[flagsLen:], []byte{0})
		if !found || len(rest) < 8 {
			return nil, errQuery
		}

		msg.command = bson.Raw(rest[8:])
	case opMsg:
		flags := binary.LittleEndian.Uint32(body)
		if flags&checksumFlag != 0 {
			body = body[:len(body)-flagsLen]
		}

		if len(body) < flagsLen+1+flagsLen || body[flagsLen] != 0 {
			return nil, errNoBody
		}

		msg.command = bson.Raw(body[flagsLen+1:])
	default:
		return nil, errOperation
	}

	return msg, nil
}

// frame wraps the reply document in the message that answers msg.
func frame(msg *message, reply bson.D) []byte {
	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	doc, _ := bson.Marshal(reply)

	var payload []byte

	code := uint32(opMsg)

	if msg.legacy {
		code = opReply
		payload = binary.LittleEndian.AppendUint32(payload, awaitCapable)
		payload = binary.LittleEndian.AppendUint64(payload, 0) // no cursor
		payload = binary.LittleEndian.AppendUint32(payload, 0) // starting from
		payload = binary.LittleEndian.AppendUint32(payload, 1) // one document
	} else {
		payload = binary.LittleEndian.AppendUint32(payload, 0) // flag bits
		payload = append(payload, 0)                           // the body section
	}

	payload = append(payload, doc...)

	out := binary.LittleEndian.AppendUint32(nil, uint32(min(headerLen+len(payload), maxMessage)))
	out = binary.LittleEndian.AppendUint32(out, 1)
	out = binary.LittleEndian.AppendUint32(out, msg.id)
	out = binary.LittleEndian.AppendUint32(out, code)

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

func helloAnswer(secondary bool) bson.D {
	return ok(
		bson.E{Key: "ismaster", Value: !secondary}, bson.E{Key: "isWritablePrimary", Value: !secondary},
		bson.E{Key: "secondary", Value: secondary},
		bson.E{Key: "helloOk", Value: true}, bson.E{Key: "maxBsonObjectSize", Value: int32(maxBSONSize)},
		bson.E{Key: "maxMessageSizeBytes", Value: int32(maxMessageBytes)},
		bson.E{Key: "maxWriteBatchSize", Value: int32(maxBatchWrite)},
		bson.E{Key: "minWireVersion", Value: int32(0)}, bson.E{Key: "maxWireVersion", Value: int32(maxWireVersion)},
		bson.E{Key: "logicalSessionTimeoutMinutes", Value: int32(sessionMinutes)},
	)
}

// handle answers one command, and says whether the connection stays open.
func (s *Server) handle(ctx context.Context, sess *session, msg *message) (bson.D, bool) {
	first, err := msg.command.IndexErr(0)
	if err != nil {
		return failure(codeBadValue, "BadValue", "no command"), true
	}

	name := first.Key()

	switch name {
	case "hello", "isMaster", "ismaster":
		return helloAnswer(s.secondary.Load()), true
	case "ping", "endSessions":
		return ok(), true
	case "killCursors":
		s.mu.Lock()
		hold := s.hold
		s.mu.Unlock()

		if hold != nil && hold(ctx) != nil {
			return nil, false
		}

		return s.killCursors(msg.command), true
	case "createIndexes", "dropIndexes":
		return s.changeIndexes(name, msg.command), true
	case "saslStart":
		s.mu.Lock()
		fault := s.faults[name]
		s.mu.Unlock()

		reply, accepted := s.login(msg.command)
		sess.loggedIn = accepted

		if fault == FaultDrop {
			return nil, false
		}

		return reply, fault != FaultDropAfterAnswer
	case commandFind, commandGet, commandList, commandAggregate:
		return s.answerData(ctx, sess, name, msg.command)
	}

	return failure(codeCommandMissing, "CommandNotFound", "no such command"), true
}

// login answers saslStart: authMechanism=PLAIN with the user and the password of [Server.Require].
func (s *Server) login(command bson.Raw) (bson.D, bool) {
	s.mu.Lock()
	user, password := s.user, s.password
	s.mu.Unlock()

	mechanism, _ := command.Lookup("mechanism").StringValueOK()
	if mechanism != "PLAIN" || user == "" {
		return failure(codeAuthFailed, "AuthenticationFailed", "Authentication failed."), false
	}

	_, payload, isBinary := command.Lookup("payload").BinaryOK()
	if !isBinary || !bytes.Equal(payload, []byte("\x00"+user+"\x00"+password)) {
		return failure(codeAuthFailed, "AuthenticationFailed", "Authentication failed."), false
	}

	return ok(bson.E{Key: "conversationId", Value: int32(1)}, bson.E{Key: "done", Value: true},
		bson.E{Key: "payload", Value: bson.Binary{Data: []byte{}}}), true
}

// answerData answers a command that reads the data: the login, the fault, the hold, then the answer.
func (s *Server) answerData(ctx context.Context, sess *session, name string, command bson.Raw) (bson.D, bool) {
	database, _ := command.Lookup(fieldDatabase).StringValueOK()

	collection, _ := command.Lookup(name).StringValueOK()
	if name == commandGet {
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

	if user != "" && !sess.loggedIn {
		return failure(codeUnauthorized, "Unauthorized", "command "+name+" requires authentication"), true
	}

	if hold != nil && hold(ctx) != nil {
		return nil, false
	}

	faulted, keep, failed := faultReply(fault, name, database)
	if failed {
		return faulted, keep
	}

	if name == commandGet {
		reply, isStream := s.streamMore(ctx, command)
		if isStream {
			return reply, true
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch name {
	case commandAggregate:
		return s.aggregation(database, command), true
	case commandFind:
		return s.find(database, collection, command), true
	case commandGet:
		return s.getMore(command), true
	}

	return s.listCollections(database, command), true
}

// faultReply is the answer of a command that the fault fails; failed is false when the fault lets the command through.
func faultReply(fault Fault, name, database string) (bson.D, bool, bool) {
	switch fault {
	case FaultUnauthorized:
		return failure(codeUnauthorized, "Unauthorized",
			"not authorized on "+database+" to execute command { "+name+": ... }"), true, true
	case FaultShutdown:
		return failure(codeShutdown, "InterruptedAtShutdown", "interrupted at shutdown"), true, true
	case FaultError:
		return failure(codeInternal, "InternalError", "internal error"), true, true
	case FaultBadValue:
		return failure(codeBadValue, "BadValue", "the statement is refused"), true, true
	case FaultDrop:
		return nil, false, true
	case FaultNone, FaultDropAfterAnswer: // the second one is for saslStart only
	}

	return nil, true, false
}

func record(name, database, collection string) string {
	if name == commandList {
		return name + " " + database
	}

	return name + " " + database + "." + collection
}

// killCursors ends the cursors that the command names.
func (s *Server) killCursors(command bson.Raw) bson.D {
	s.mu.Lock()
	defer s.mu.Unlock()

	killed := bson.A{}

	list, _ := command.Lookup("cursors").ArrayOK()

	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	values, _ := list.Values()
	for _, value := range values {
		id, isID := value.Int64OK()
		if _, found := s.cursors[id]; isID && found {
			delete(s.cursors, id)

			killed = append(killed, id)
		}
	}

	return ok(bson.E{Key: "cursorsKilled", Value: killed})
}

// find answers with the first batch of the collection. Like a real server it keeps the natural order (the order in
// which the documents were set) unless the command sorts by _id: with {_id: 1} the order is ascending, with {_id: -1}
// descending.
func (s *Server) find(database, collection string, command bson.Raw) bson.D {
	namespace := database + "." + collection

	docs := matching(s.data[namespace], command)
	s.reads.Add(int64(len(docs)))

	if direction, isInt := intValue(command.Lookup("sort", "_id")); isInt && direction != 0 {
		slices.SortStableFunc(docs, func(a, b bson.D) int { return compareID(a, b) * direction })
	}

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
		return failure(codeCursorMissing, "CursorNotFound", "cursor id not found")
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

	return ok(bson.E{Key: fieldCursor, Value: bson.D{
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

// matching are the documents that the filter of the find accepts: every field of the filter equals the field of the
// document (the only filter the stores send is an equality), and the limit of the command cuts the list.
func matching(all []bson.D, command bson.Raw) []bson.D {
	filter, hasFilter := command.Lookup("filter").DocumentOK()
	out := make([]bson.D, 0, len(all))

	for _, doc := range all {
		if !hasFilter || accepts(doc, filter) {
			out = append(out, doc)
		}
	}

	return out
}

func accepts(doc bson.D, filter bson.Raw) bool {
	raw, err := bson.Marshal(doc)
	if err != nil {
		return false
	}

	elements, err := filter.Elements()
	if err != nil {
		return false
	}

	for _, want := range elements {
		got, lookupErr := bson.Raw(raw).LookupErr(want.Key())
		if lookupErr != nil || got.Type != want.Value().Type || !bytes.Equal(got.Value, want.Value().Value) {
			return false
		}
	}

	return true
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

	return ok(bson.E{Key: fieldCursor, Value: bson.D{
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
	number, isNumber := value.AsInt64OK()

	return int(number), isNumber
}

// compareID orders documents by _id: numbers before strings, each in their own order.
func compareID(a, b bson.D) int {
	left, right := idOf(a), idOf(b)

	switch lhs := left.(type) {
	case string:
		if rhs, isString := right.(string); isString {
			return compareOrdered(lhs, rhs)
		}

		return 1
	case int:
		if rhs, isInt := right.(int); isInt {
			return compareOrdered(lhs, rhs)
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
		if element.Key != fieldID {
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

// changeIndexes answers createIndexes and dropIndexes: the fake keeps the names and the keys of the indexes of a
// collection, which the hint of an aggregate is checked against. It builds none.
func (s *Server) changeIndexes(name string, command bson.Raw) bson.D {
	database, _ := command.Lookup(fieldDatabase).StringValueOK()
	collection, _ := command.Lookup(name).StringValueOK()
	namespace := database + "." + collection

	s.mu.Lock()
	defer s.mu.Unlock()

	if name == "dropIndexes" {
		index, _ := command.Lookup("index").StringValueOK()
		if _, found := s.indexes[namespace][index]; !found {
			return failure(codeIndexMissing, "IndexNotFound", "index not found with name ["+index+"]")
		}

		delete(s.indexes[namespace], index)

		return ok()
	}

	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	specs, _ := command.Lookup("indexes").Array().Values()

	for _, spec := range specs {
		index, _ := spec.Document().Lookup("name").StringValueOK()

		var keys bson.D

		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		_ = bson.Unmarshal(spec.Document().Lookup("key").Document(), &keys)
		s.addIndexLocked(namespace, index, keys)
	}

	return ok()
}

func (s *Server) addIndexLocked(namespace, name string, keys bson.D) {
	if s.indexes == nil {
		s.indexes = map[string]map[string]bson.D{}
	}

	if s.indexes[namespace] == nil {
		s.indexes[namespace] = map[string]bson.D{}
	}

	s.indexes[namespace][name] = keys
}
