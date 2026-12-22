package mongofake

import (
	"bytes"
	"math"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// The stages and operators the fake knows beyond the change stream: what the delta read of the flag source sends.
const (
	stageChangeStream = "$changeStream"
	stageUnionWith    = "$unionWith"
	stageMatch        = "$match"
	stageGroup        = "$group"
	stageCount        = "$count"
	stageAddFields    = "$addFields"
	stageLimit        = "$limit"
	stageProject      = "$project"
	variableNow       = "$$NOW"

	codeTooLarge      = 10334
	codeGroupMemory   = 292
	codeBadPipeline   = 40324
	codeNotReplicaSet = 123
	snapshotLevel     = "snapshot"
	typeMissing       = "missing"
	eqArgs            = 2
	condArgs          = 3
)

// stageError is the refusal of a stage.
type stageError struct {
	name string
	text string
	code int32
}

// groupBucket is the state of one group: its _id and what its accumulators hold.
type groupBucket struct {
	id   bson.RawValue
	sets map[string][]bson.RawValue
	sums map[string]int64
}

// grouping is the buckets of one $group in the order they were first seen, with the size of what the sets hold.
type grouping struct {
	keys    [][]byte
	buckets []*groupBucket
	held    int64
}

// isChangeStream tells whether the pipeline of the command opens a change stream.
func isChangeStream(command bson.Raw) bool {
	stages, ok := command.Lookup("pipeline").ArrayOK()
	if !ok {
		return false
	}

	values, err := stages.Values()
	if err != nil || len(values) == 0 {
		return false
	}

	first, ok := values[0].DocumentOK()
	if !ok {
		return false
	}

	_, found := first.Lookup(stageChangeStream).DocumentOK()

	return found
}

// SetClock sets the clock of the server in UTC milliseconds, the value of $$NOW; zero (the default) is the clock of
// the process.
func (s *Server) SetClock(ms int64) { s.clockMs.Store(ms) }

// Reads is the number of documents the server has answered with: those of a find, and the documents of an aggregate
// that are no count document (the one that carries the field semaphoreCount).
func (s *Server) Reads() int { return int(s.reads.Load()) }

// SetMaxDocument sets the size over which a document of a $group or of the answer of an aggregate is refused (code
// 10334, BSONObjectTooLarge), in bytes; zero (the default) is the 16 MiB of a real server.
func (s *Server) SetMaxDocument(n int) { s.maxDocument.Store(int64(n)) }

// SetGroupMemory sets the size of the values a $group may hold over which it fails (code 292, as a real server does
// at 100 MiB without allowDiskUse), in bytes; zero (the default) is no limit.
func (s *Server) SetGroupMemory(n int) { s.groupMemory.Store(int64(n)) }

// SetGroupMemoryCode sets the code of the failure of a $group over its memory: 292 (the default) as a $group without
// allowDiskUse fails, or 146 as an $addToSet accumulator does, which does not spill. Zero is the default.
func (s *Server) SetGroupMemoryCode(code int32) { s.groupCode.Store(code) }

// AllowSnapshot makes the server accept the read concern snapshot, as a replica set member does; a standalone server
// (the default) refuses it with code 123.
func (s *Server) AllowSnapshot(allowed bool) { s.snapshot.Store(allowed) }

// Snapshots is the number of aggregates the server answered under the read concern snapshot.
func (s *Server) Snapshots() int { return int(s.snapshots.Load()) }

// Upsert replaces the document of the collection that has the _id of doc, or adds it.
func (s *Server) Upsert(database, collection string, doc bson.D) {
	s.mu.Lock()
	defer s.mu.Unlock()

	namespace := database + "." + collection
	rows := s.data[namespace]

	for i, row := range rows {
		if compareID(row, doc) == 0 {
			rows[i] = doc
			s.data[namespace] = rows
			s.emitLocked(database, collection, operationUpdate)

			return
		}
	}

	s.data[namespace] = append(rows, doc)
	s.emitLocked(database, collection, operationUpdate)
}

// Remove deletes the document of the collection that has the _id.
func (s *Server) Remove(database, collection string, id any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	namespace := database + "." + collection
	probe := bson.D{{Key: fieldID, Value: id}}

	s.data[namespace] = slices.DeleteFunc(
		s.data[namespace],
		func(row bson.D) bool { return compareID(row, probe) == 0 },
	)
	s.emitLocked(database, collection, operationUpdate)
}

func (s *Server) now() bson.DateTime {
	if ms := s.clockMs.Load(); ms != 0 {
		return bson.DateTime(ms)
	}

	return bson.NewDateTimeFromTime(clock.Now())
}

// aggregation answers an aggregate: the opening of a change stream, or a pipeline of the stages the fake knows.
func (s *Server) aggregation(database string, command bson.Raw) bson.D {
	if isChangeStream(command) {
		return s.aggregate(database, command)
	}

	return s.pipeline(database, command)
}

func (e *stageError) reply() bson.D { return failure(e.code, e.name, e.text) }

// indexRefusal checks the hint and the read concern of an aggregate. A hint that names no index is refused with code 2
// as a real server does; the read concern snapshot is refused unless the server was told to accept it.
func (s *Server) indexRefusal(namespace string, command bson.Raw) *stageError {
	if level, _ := command.Lookup("readConcern", "level").StringValueOK(); level == snapshotLevel {
		if !s.snapshot.Load() {
			return &stageError{
				code: codeNotReplicaSet, name: "NotAReplicaSet",
				text: "node needs to be a replica set member to use readConcern: snapshot",
			}
		}

		s.snapshots.Add(1)
	}

	hint := command.Lookup("hint")
	if hint.Type == 0 {
		return nil
	}

	name, isName := hint.StringValueOK()
	if !isName {
		return nil
	}

	if _, found := s.indexes[namespace][name]; !found && name != "_id_" {
		return &stageError{
			code: codeBadValue, name: "BadValue",
			text: "error enumerating plans for query: hint provided does not correspond to an existing index",
		}
	}

	return nil
}

// pipeline answers an aggregate that is no change stream: the stages $match, $group, $count, $addFields, $limit,
// $project and $unionWith, with the operators the flag source sends and the variable $$NOW. It is no aggregation
// engine: any other stage is refused.
func (s *Server) pipeline(database string, command bson.Raw) bson.D {
	name, _ := command.Lookup(commandAggregate).StringValueOK()
	namespace := database + "." + name

	if refusal := s.indexRefusal(namespace, command); refusal != nil {
		return refusal.reply()
	}

	out, failed := s.runStages(database, s.rawDocs(namespace), stagesOf(command.Lookup("pipeline")))
	if failed != nil {
		return failed.reply()
	}

	if s.tooLarge(out) {
		return failure(codeTooLarge, "Location10334", "BSONObj size is invalid, over the limit")
	}

	reply := make([]bson.D, 0, len(out))

	for _, raw := range out {
		var doc bson.D

		if bson.Unmarshal(raw, &doc) == nil {
			reply = append(reply, doc)

			if raw.Lookup("semaphoreCount").Type == 0 {
				s.reads.Add(1)
			}
		}
	}

	return s.batch("firstBatch", namespace, reply, defaultBatchSize)
}

func (s *Server) rawDocs(namespace string) []bson.Raw {
	docs := make([]bson.Raw, 0, len(s.data[namespace]))

	for _, doc := range s.data[namespace] {
		raw, err := bson.Marshal(doc)
		if err == nil {
			docs = append(docs, raw)
		}
	}

	return docs
}

func (s *Server) limit() int {
	if limit := int(s.maxDocument.Load()); limit != 0 {
		return limit
	}

	return maxBSONSize
}

// tooLarge tells whether one document of the answer is over the limit of a document.
func (s *Server) tooLarge(out []bson.Raw) bool {
	return slices.ContainsFunc(out, func(raw bson.Raw) bool { return len(raw) > s.limit() })
}

func stagesOf(value bson.RawValue) []bson.Raw {
	array, ok := value.ArrayOK()
	if !ok {
		return nil
	}

	values, err := array.Values()
	if err != nil {
		return nil
	}

	out := make([]bson.Raw, 0, len(values))

	for _, one := range values {
		if doc, isDoc := one.DocumentOK(); isDoc {
			out = append(out, doc)
		}
	}

	return out
}

// runStages applies the stages in order, and reports the refusal of a stage it does not know or that fails.
func (s *Server) runStages(database string, docs, stages []bson.Raw) ([]bson.Raw, *stageError) {
	for _, stage := range stages {
		element, err := stage.IndexErr(0)
		if err != nil {
			return nil, &stageError{code: codeBadPipeline, name: "Location40324", text: "empty stage"}
		}

		var failed *stageError

		docs, failed = s.runStage(database, docs, element)
		if failed != nil {
			return nil, failed
		}
	}

	return docs, nil
}

func (s *Server) runStage(database string, docs []bson.Raw, stage bson.RawElement) ([]bson.Raw, *stageError) {
	value := stage.Value()

	switch stage.Key() {
	case stageMatch:
		filter, _ := value.DocumentOK()

		return slices.DeleteFunc(slices.Clone(docs), func(doc bson.Raw) bool { return !s.matches(doc, filter) }), nil
	case stageGroup:
		return s.group(docs, value)
	case stageCount:
		field, _ := value.StringValueOK()

		if len(docs) == 0 {
			return nil, nil
		}

		return []bson.Raw{mustMarshal(bson.D{{Key: field, Value: int32Of(int64(len(docs)))}})}, nil
	case stageLimit:
		n, _ := value.AsInt64OK()

		return docs[:min(int(n), len(docs))], nil
	case stageProject:
		return s.project(docs, value), nil
	case stageAddFields:
		return s.addFields(docs, value), nil
	case stageUnionWith:
		spec, _ := value.DocumentOK()
		coll, _ := spec.Lookup("coll").StringValueOK()

		more, failed := s.runStages(database, s.rawDocs(database+"."+coll), stagesOf(spec.Lookup("pipeline")))
		if failed != nil {
			return nil, failed
		}

		return append(slices.Clone(docs), more...), nil
	}

	return nil, &stageError{code: codeBadPipeline, name: "Location40324", text: "the fake does not know this stage"}
}

// addFields adds the computed fields to every document.
func (s *Server) addFields(docs []bson.Raw, spec bson.RawValue) []bson.Raw {
	body, _ := spec.DocumentOK()
	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	elements, _ := body.Elements()
	out := make([]bson.Raw, 0, len(docs))

	for _, doc := range docs {
		fields := make(bson.D, 0, len(elements)+1)
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		_ = bson.Unmarshal(doc, &fields)

		for _, element := range elements {
			fields = append(fields, bson.E{Key: element.Key(), Value: s.eval(doc, element.Value())})
		}

		out = append(out, mustMarshal(fields))
	}

	return out
}

// project builds a document from the specification: 0 leaves a field out, 1 keeps it, anything else is computed.
func (s *Server) project(docs []bson.Raw, spec bson.RawValue) []bson.Raw {
	body, _ := spec.DocumentOK()
	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	elements, _ := body.Elements()
	out := make([]bson.Raw, 0, len(docs))

	for _, doc := range docs {
		fields := bson.D{}

		if id := doc.Lookup(fieldID); id.Type != 0 && !projectExcludes(elements, fieldID) {
			fields = append(fields, bson.E{Key: fieldID, Value: id})
		}

		for _, element := range elements {
			if element.Key() == fieldID {
				continue
			}

			if number, isNumber := element.Value().AsInt64OK(); isNumber {
				if kept := doc.Lookup(element.Key()); number != 0 && kept.Type != 0 {
					fields = append(fields, bson.E{Key: element.Key(), Value: kept})
				}

				continue
			}

			fields = append(fields, bson.E{Key: element.Key(), Value: s.eval(doc, element.Value())})
		}

		out = append(out, mustMarshal(fields))
	}

	return out
}

func projectExcludes(elements []bson.RawElement, field string) bool {
	for _, element := range elements {
		if number, isNumber := element.Value().AsInt64OK(); element.Key() == field && isNumber && number == 0 {
			return true
		}
	}

	return false
}

// bucketOf returns the bucket of the _id value, a new one for a value not seen before.
func (g *grouping) bucketOf(id bson.RawValue) *groupBucket {
	key := append([]byte{byte(id.Type)}, id.Value...)

	found := slices.IndexFunc(g.keys, func(k []byte) bool { return bytes.Equal(k, key) })
	if found < 0 {
		g.keys = append(g.keys, key)
		g.buckets = append(
			g.buckets,
			&groupBucket{id: id, sets: map[string][]bson.RawValue{}, sums: map[string]int64{}},
		)
		found = len(g.buckets) - 1
		g.held += int64(len(id.Value))
	}

	return g.buckets[found]
}

// accumulate adds the document to the bucket under the accumulator of the element.
func (g *grouping) accumulate(one *groupBucket, name, operator string, operand bson.RawValue) {
	switch operator {
	case "$sum":
		number, _ := operand.AsInt64OK()
		one.sums[name] += number
	case "$addToSet":
		if !slices.ContainsFunc(one.sets[name], func(v bson.RawValue) bool { return equalValues(v, operand) }) {
			one.sets[name] = append(one.sets[name], operand)
			g.held += int64(len(operand.Value))
		}
	}
}

// result is the document of the bucket: its _id and the value of each accumulator.
func (one *groupBucket) result(elements []bson.RawElement) bson.D {
	fields := bson.D{{Key: fieldID, Value: one.id}}

	for _, element := range elements {
		accumulator, isDoc := element.Value().DocumentOK()
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		first, _ := accumulator.IndexErr(0)

		switch {
		case element.Key() == fieldID || !isDoc:
		case first.Key() == "$sum":
			fields = append(fields, bson.E{Key: element.Key(), Value: int32Of(one.sums[element.Key()])})
		default:
			set := bson.A{}
			for _, v := range one.sets[element.Key()] {
				set = append(set, v)
			}

			fields = append(fields, bson.E{Key: element.Key(), Value: set})
		}
	}

	return fields
}

// group answers one document for each distinct value of the _id expression, with the accumulators $addToSet and $sum.
// An empty input gives no document, as on a real server.
func (s *Server) group(docs []bson.Raw, spec bson.RawValue) ([]bson.Raw, *stageError) {
	body, _ := spec.DocumentOK()
	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	elements, _ := body.Elements()

	var groups grouping

	for _, doc := range docs {
		one := groups.bucketOf(s.eval(doc, body.Lookup(fieldID)))

		for _, element := range elements {
			if element.Key() == fieldID {
				continue
			}

			accumulator, _ := element.Value().DocumentOK()
			//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
			first, _ := accumulator.IndexErr(0)

			groups.accumulate(one, element.Key(), first.Key(), s.eval(doc, first.Value()))
		}
	}

	if limit := s.groupMemory.Load(); limit != 0 && groups.held > limit {
		return nil, &stageError{
			code: s.memoryCode(),
			name: "QueryExceededMemoryLimitNoDiskUseAllowed",
			text: "memory limit",
		}
	}

	out := make([]bson.Raw, 0, len(groups.buckets))

	for _, one := range groups.buckets {
		raw := mustMarshal(one.result(elements))
		if len(raw) > s.limit() {
			return nil, &stageError{
				code: codeTooLarge,
				name: "Location10334",
				text: "BSONObj size is invalid, over the limit",
			}
		}

		out = append(out, raw)
	}

	return out, nil
}

// memoryCode is the code of the failure of a $group over its memory.
func (s *Server) memoryCode() int32 {
	if code := s.groupCode.Load(); code != 0 {
		return code
	}

	return codeGroupMemory
}

// int32Of is the 32 bit integer a real server answers a count with; a count over the range stays at its edge.
func int32Of(count int64) int32 {
	if count > math.MaxInt32 {
		return math.MaxInt32
	}

	if count < math.MinInt32 {
		return math.MinInt32
	}

	return int32(count)
}

func equalValues(one, other bson.RawValue) bool {
	if left, isNumber := one.AsInt64OK(); isNumber {
		right, isNumberToo := other.AsInt64OK()

		return isNumberToo && left == right
	}

	return one.Type == other.Type && bytes.Equal(one.Value, other.Value)
}

func rawOf(x any) bson.RawValue {
	kind, data, err := bson.MarshalValue(x)
	if err != nil {
		return bson.RawValue{}
	}

	return bson.RawValue{Type: kind, Value: data}
}

// eval computes an expression for a document: a literal, "$field", "$$NOW", and the operators $type, $eq, $cond and
// $size.
func (s *Server) eval(doc bson.Raw, expr bson.RawValue) bson.RawValue {
	if text, isString := expr.StringValueOK(); isString {
		switch {
		case text == variableNow:
			return rawOf(s.now())
		case len(text) > 1 && text[0] == '$':
			return doc.Lookup(text[1:])
		}

		return expr
	}

	operators, isDoc := expr.DocumentOK()
	if !isDoc || !startsWithDollar(operators) {
		return expr
	}

	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	first, _ := operators.IndexErr(0)
	args, _ := first.Value().ArrayOK()
	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	list, _ := args.Values()

	switch first.Key() {
	case "$type":
		return rawOf(typeName(s.eval(doc, first.Value()).Type))
	case "$eq":
		return rawOf(len(list) == eqArgs && equalValues(s.eval(doc, list[0]), s.eval(doc, list[1])))
	case "$cond":
		return s.cond(doc, list)
	case "$size":
		array, _ := s.eval(doc, first.Value()).ArrayOK()
		//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
		items, _ := array.Values()

		return rawOf(int32Of(int64(len(items))))
	}

	return expr
}

// cond is the operator $cond of the three arguments: the condition, the value when it holds, the value when not.
func (s *Server) cond(doc bson.Raw, list []bson.RawValue) bson.RawValue {
	if len(list) != condArgs {
		return bson.RawValue{}
	}

	if truthy(s.eval(doc, list[0])) {
		return s.eval(doc, list[1])
	}

	return s.eval(doc, list[2])
}

func truthy(v bson.RawValue) bool {
	b, isBool := v.BooleanOK()

	return isBool && b
}

// matches tells whether the document passes the filter: each field is an equality or a document of the operators $type
// (a name), $gte (on a date) and $not with one of those; $expr holds an expression.
func (s *Server) matches(doc, filter bson.Raw) bool {
	elements, err := filter.Elements()
	if err != nil {
		return false
	}

	for _, want := range elements {
		if want.Key() == "$expr" {
			if !truthy(s.eval(doc, want.Value())) {
				return false
			}

			continue
		}

		got, lookupErr := doc.LookupErr(want.Key())
		if !fieldMatches(got, lookupErr == nil, want.Value()) {
			return false
		}
	}

	return true
}

func fieldMatches(got bson.RawValue, present bool, cond bson.RawValue) bool {
	operators, isDoc := cond.DocumentOK()
	if !isDoc || !startsWithDollar(operators) {
		return present && got.Type == cond.Type && bytes.Equal(got.Value, cond.Value)
	}

	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	elements, _ := operators.Elements()

	for _, operator := range elements {
		if !operatorMatches(got, present, operator) {
			return false
		}
	}

	return true
}

func startsWithDollar(doc bson.Raw) bool {
	first, err := doc.IndexErr(0)

	return err == nil && first.Key() != "" && first.Key()[0] == '$'
}

func operatorMatches(got bson.RawValue, present bool, operator bson.RawElement) bool {
	value := operator.Value()

	switch operator.Key() {
	case "$type":
		name, _ := value.StringValueOK()

		return present && hasType(got, name)
	case "$not":
		inner, _ := value.DocumentOK()

		return !fieldMatches(got, present, bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: inner})
	case "$gte":
		return present && got.Type == bson.TypeDateTime && value.Type == bson.TypeDateTime &&
			got.DateTime() >= value.DateTime()
	}

	return false
}

// hasType is the query operator $type: a value has the type, and so does an array that holds an element of it (the
// array is matched through its elements, as on a real server).
func hasType(got bson.RawValue, name string) bool {
	if typeName(got.Type) == name {
		return true
	}

	array, isArray := got.ArrayOK()
	if !isArray {
		return false
	}

	//nolint:errcheck // in-memory mongo fake ignores malformed BSON shape
	values, _ := array.Values()

	return slices.ContainsFunc(values, func(element bson.RawValue) bool { return typeName(element.Type) == name })
}

// typeName is the name the operator $type uses; the zero type is a field that is missing.
func typeName(t bson.Type) string {
	names := []struct {
		name string
		kind bson.Type
	}{
		{name: "double", kind: bson.TypeDouble},
		{name: "string", kind: bson.TypeString},
		{name: "object", kind: bson.TypeEmbeddedDocument},
		{name: "array", kind: bson.TypeArray},
		{name: "binData", kind: bson.TypeBinary},
		{name: "objectId", kind: bson.TypeObjectID},
		{name: "bool", kind: bson.TypeBoolean},
		{name: "date", kind: bson.TypeDateTime},
		{name: "null", kind: bson.TypeNull},
		{name: "regex", kind: bson.TypeRegex},
		{name: "int", kind: bson.TypeInt32},
		{name: "timestamp", kind: bson.TypeTimestamp},
		{name: "long", kind: bson.TypeInt64},
		{name: "decimal", kind: bson.TypeDecimal128},
	}

	for _, known := range names {
		if known.kind == t {
			return known.name
		}
	}

	return typeMissing
}

func mustMarshal(doc bson.D) bson.Raw {
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil
	}

	return raw
}
