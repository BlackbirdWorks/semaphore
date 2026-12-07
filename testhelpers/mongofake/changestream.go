package mongofake

import (
	"context"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	commandAggregate = "aggregate"
	fieldCursor      = "cursor"

	codeChangeStreamUnsupported = 40573
	codeHistoryLost             = 286

	// defaultAwait is how long a getMore of a stream waits for an event when the command names no time.
	defaultAwait = 200 * time.Millisecond
	maxAwait     = 2 * time.Second

	openingsBuffer = 64

	operationInvalidate = "invalidate"
	operationUpdate     = "update"
	operationRename     = "rename"
	operationDrop       = "drop"
)

// streamEvent is one entry of the change log. Its sequence number is the whole resume token.
type streamEvent struct {
	operation  string
	database   string
	collection string
	// target is the collection that a rename moves to.
	target string
	seq    int
}

// stream is one open change stream: where its next event is in the log, and the database it watches.
type stream struct {
	database string
	// match is the $match stage of the pipeline of the stream: the server sends only the events that it accepts.
	match bson.Raw
	next  int
	// ended makes the next read answer that the cursor is closed, with no error.
	ended bool
}

// changeLog is what the fake keeps for the change streams. A server that is not a replica set refuses them, as a
// standalone mongod does (code 40573).
type changeLog struct {
	streams map[int64]*stream
	wake    chan struct{}
	// openings has a value for each stream that was opened (the sends never block: a test that does not read it loses
	// the oldest signals).
	openings chan struct{}
	events   []streamEvent
	// floor is the sequence number of the oldest event that a resume token can still name: a token below it is a
	// history that the server no longer has.
	floor int
	// next is the sequence number of the next event.
	next   int
	opened int
	// delivered counts the events that the server sent to a stream.
	delivered int
	enabled   bool
	// endAtOnce makes a stream end at its first read.
	endAtOnce bool
}

// EnableChangeStreams makes the server a replica set for the change streams: aggregate with $changeStream opens a
// stream on the database. A server without it answers the error of a standalone server (code 40573).
func (s *Server) EnableChangeStreams() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.changes.enabled = true
}

// Emit puts a change event on the streams of the database: operation is the operationType of the event ("insert",
// "update", "drop", ...). An "invalidate" event ends the streams after it, as the server does. Set and Drop emit one
// themselves while the change streams are enabled.
func (s *Server) Emit(database, collection, operation string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.emitLocked(database, collection, operation)
}

func (s *Server) emitLocked(database, collection, operation string) {
	if !s.changes.enabled {
		return
	}

	s.changes.events = append(s.changes.events, streamEvent{
		seq: s.changes.next, operation: operation, database: database, collection: collection,
	})
	s.changes.next++

	if s.changes.wake != nil {
		close(s.changes.wake)
		s.changes.wake = nil
	}
}

// KillStreams ends the cursors of every open stream, as killCursors from another client would: the next getMore of a
// stream is CursorNotFound.
func (s *Server) KillStreams() {
	s.mu.Lock()
	defer s.mu.Unlock()

	clear(s.changes.streams)
	s.wakeLocked()
}

// ForgetEvents drops the history of the change log: a stream that resumes at the token of an event that was emitted
// before this call is refused with ChangeStreamHistoryLost (code 286).
func (s *Server) ForgetEvents() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.changes.floor = s.changes.next
	s.changes.events = nil
}

// StreamOpened is the channel that gets a value each time a change stream is opened (resumes included).
func (s *Server) StreamOpened() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.changes.openings == nil {
		s.changes.openings = make(chan struct{}, openingsBuffer)
	}

	return s.changes.openings
}

// EndStreams closes the cursor of every open stream, with no error: the next read of a stream answers that the cursor
// is closed, as a server that ends a stream cleanly does.
func (s *Server) EndStreams() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, str := range s.changes.streams {
		str.ended = true
	}

	s.wakeLocked()
}

// EndStreamsAtOnce makes every stream that is opened from now on end at its first read, with no error and no event:
// a server that closes each stream as soon as it is opened.
func (s *Server) EndStreamsAtOnce(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.changes.endAtOnce = on
}

// EventsDelivered is the number of change events that the server sent to the streams, whatever they were.
func (s *Server) EventsDelivered() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.changes.delivered
}

// Rename moves the collection over the target (an existing target is replaced, as with dropTarget) and emits the
// rename event, which names the source in ns and the target in to.
func (s *Server) Rename(database, from, target string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	docs := s.data[database+"."+from]
	delete(s.data, database+"."+from)

	s.data[database+"."+target] = docs

	if !s.changes.enabled {
		return
	}

	s.changes.events = append(s.changes.events, streamEvent{
		seq: s.changes.next, operation: operationRename, database: database, collection: from, target: target,
	})
	s.changes.next++

	s.wakeLocked()
}

// OpenStreams is the number of change streams that are open.
func (s *Server) OpenStreams() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.changes.streams)
}

// StreamsOpened is the number of change streams that were opened so far, resumes included.
func (s *Server) StreamsOpened() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.changes.opened
}

func (s *Server) wakeLocked() {
	if s.changes.wake != nil {
		close(s.changes.wake)
		s.changes.wake = nil
	}
}

func token(seq int) bson.D {
	return bson.D{{Key: "_data", Value: strconv.Itoa(seq)}}
}

// aggregate answers the opening of a change stream (the only aggregation the fake knows).
func (s *Server) aggregate(database string, command bson.Raw) bson.D {
	if !s.changes.enabled {
		return failure(codeChangeStreamUnsupported, "Location40573",
			"The $changeStream stage is only supported on replica sets")
	}

	start := s.changes.next

	resume, hasResume := resumeToken(command)
	if hasResume {
		seq, err := strconv.Atoi(resume)
		if err != nil || (seq >= 0 && seq < s.changes.floor) {
			return failure(codeHistoryLost, "ChangeStreamHistoryLost",
				"Resume of change stream was not possible, as the resume point may no longer be in the oplog.")
		}

		start = seq + 1
	}

	id := s.nextID
	s.nextID++

	if s.changes.streams == nil {
		s.changes.streams = map[int64]*stream{}
	}

	s.changes.streams[id] = &stream{
		database: database,
		next:     start,
		match:    matchOf(command),
		ended:    s.changes.endAtOnce,
	}
	s.changes.opened++

	if s.changes.openings == nil {
		s.changes.openings = make(chan struct{}, openingsBuffer)
	}

	select {
	case s.changes.openings <- struct{}{}:
	default:
	}

	return ok(bson.E{Key: fieldCursor, Value: bson.D{
		{Key: "firstBatch", Value: bson.A{}},
		{Key: "id", Value: id},
		{Key: "ns", Value: database + ".$cmd.aggregate"},
		{Key: "postBatchResumeToken", Value: token(start - 1)},
	}})
}

// matchOf is the $match stage of the pipeline, nil when it has none.
func matchOf(command bson.Raw) bson.Raw {
	stages, isArray := command.Lookup("pipeline").ArrayOK()
	if !isArray {
		return nil
	}

	values, err := stages.Values()
	if err != nil {
		return nil
	}

	for _, value := range values[min(1, len(values)):] {
		stage, isDoc := value.DocumentOK()
		if !isDoc {
			continue
		}

		if match, found := stage.Lookup("$match").DocumentOK(); found {
			return match
		}
	}

	return nil
}

// accepts tells whether the $match of a stream accepts the event: the fake knows $or, $in and the equality of the
// three fields that the store matches on.
func eventAccepts(match bson.Raw, event streamEvent) bool {
	elements, err := match.Elements()
	if err != nil {
		return true
	}

	for _, element := range elements {
		if element.Key() == "$or" {
			if !anyAccepts(element.Value(), event) {
				return false
			}

			continue
		}

		if !fieldAccepts(element.Key(), element.Value(), event) {
			return false
		}
	}

	return true
}

func anyAccepts(alternatives bson.RawValue, event streamEvent) bool {
	list, isArray := alternatives.ArrayOK()
	if !isArray {
		return false
	}

	values, err := list.Values()
	if err != nil {
		return false
	}

	for _, value := range values {
		doc, isDoc := value.DocumentOK()
		if isDoc && eventAccepts(doc, event) {
			return true
		}
	}

	return false
}

func fieldAccepts(path string, want bson.RawValue, event streamEvent) bool {
	var got string

	switch path {
	case "operationType":
		got = event.operation
	case "ns.coll":
		got = event.collection
	case "to.coll":
		got = event.target
	}

	if got == "" {
		return false
	}

	condition, isDoc := want.DocumentOK()
	if !isDoc {
		text, _ := want.StringValueOK()

		return text == got
	}

	list, isArray := condition.Lookup("$in").ArrayOK()
	if !isArray {
		return false
	}

	values, err := list.Values()
	if err != nil {
		return false
	}

	for _, value := range values {
		if text, _ := value.StringValueOK(); text == got {
			return true
		}
	}

	return false
}

// resumeToken is the resumeAfter token of the first stage of the pipeline.
func resumeToken(command bson.Raw) (string, bool) {
	stages, isArray := command.Lookup("pipeline").ArrayOK()
	if !isArray {
		return "", false
	}

	values, err := stages.Values()
	if err != nil || len(values) == 0 {
		return "", false
	}

	stage, isDoc := values[0].DocumentOK()
	if !isDoc {
		return "", false
	}

	return stage.Lookup("$changeStream", "resumeAfter", "_data").StringValueOK()
}

// streamMore answers a getMore of a change stream: it waits for an event, up to the time the command names, and
// answers with the events there are. handled is false for a cursor that is no stream.
func (s *Server) streamMore(ctx context.Context, command bson.Raw) (bson.D, bool) {
	id, _ := command.Lookup("getMore").Int64OK()

	wait := defaultAwait
	if ms, isInt := intValue(command.Lookup("maxTimeMS")); isInt && ms > 0 {
		wait = min(time.Duration(ms)*time.Millisecond, maxAwait)
	}

	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	for {
		s.mu.Lock()

		str, isStream := s.changes.streams[id]
		if !isStream {
			s.mu.Unlock()

			return nil, false
		}

		batch, ended := s.pendingLocked(str)
		ended = ended || str.ended

		if len(batch) > 0 || ended {
			if ended {
				delete(s.changes.streams, id)
			}

			reply := streamReply(id, str, batch, ended)
			s.mu.Unlock()

			return reply, true
		}

		if s.changes.wake == nil {
			s.changes.wake = make(chan struct{})
		}

		wake := s.changes.wake
		s.mu.Unlock()

		select {
		case <-wake:
		case <-ctx.Done():
			return s.streamTimeout(id, str), true
		}
	}
}

// streamTimeout answers a getMore that waited its time with no event: an empty batch, or the end of a cursor that was
// killed meanwhile.
func (s *Server) streamTimeout(id int64, str *stream) bson.D {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, still := s.changes.streams[id]; !still {
		return failure(codeCursorMissing, "CursorNotFound", "cursor id not found")
	}

	return streamReply(id, str, nil, false)
}

// pendingLocked are the events of the stream's database from its position on, and whether the stream ends after
// them (an invalidate event). It moves the position.
func (s *Server) pendingLocked(str *stream) ([]any, bool) {
	var batch []any

	for _, event := range s.changes.events {
		if event.seq < str.next {
			continue
		}

		str.next = event.seq + 1

		if event.database != str.database && event.operation != operationInvalidate {
			continue
		}

		if str.match != nil && !eventAccepts(str.match, event) {
			continue
		}

		doc := bson.D{
			{Key: fieldID, Value: token(event.seq)},
			{Key: "operationType", Value: event.operation},
			{Key: "ns", Value: bson.D{{Key: "db", Value: event.database}, {Key: "coll", Value: event.collection}}},
		}
		if event.target != "" {
			doc = append(doc, bson.E{Key: "to", Value: bson.D{
				{Key: "db", Value: event.database}, {Key: "coll", Value: event.target},
			}})
		}

		batch = append(batch, doc)
		s.changes.delivered++

		if event.operation == operationInvalidate {
			return batch, true
		}
	}

	return batch, false
}

func streamReply(id int64, str *stream, batch []any, ended bool) bson.D {
	if batch == nil {
		batch = []any{}
	}

	cursorID := id
	if ended {
		cursorID = 0
	}

	return ok(bson.E{Key: fieldCursor, Value: bson.D{
		{Key: "nextBatch", Value: bson.A(batch)},
		{Key: "id", Value: cursorID},
		{Key: "ns", Value: str.database + ".$cmd.aggregate"},
		{Key: "postBatchResumeToken", Value: token(str.next - 1)},
	}})
}
