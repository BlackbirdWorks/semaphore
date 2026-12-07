package mongofake

import (
	"bytes"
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
)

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

// stageError is the refusal of a stage.
type stageError struct {
	name string
	text string
	code int32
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

		return []bson.Raw{mustMarshal(bson.D{{Key: field, Value: int32(len(docs))}})}, nil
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
	elements, _ := body.Elements()
	out := make([]bson.Raw, 0, len(docs))

	for _, doc := range docs {
		fields := make(bson.D, 0, len(elements)+1)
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

// group answers one document for each distinct value of the _id expression, with the accumulators $addToSet and $sum.
// An empty input gives no document, as on a real server.
func (s *Server) group(docs []bson.Raw, spec bson.RawValue) ([]bson.Raw, *stageError) {
	body, _ := spec.DocumentOK()
	elements, _ := body.Elements()

	type bucket struct {
		id   bson.RawValue
		sets map[string][]bson.RawValue
		sums map[string]int64
	}

	var (
		keys    [][]byte
		buckets []*bucket
		held    int64
	)

	for _, doc := range docs {
		id := s.eval(doc, body.Lookup(fieldID))
		key := append([]byte{byte(id.Type)}, id.Value...)
		at := slices.IndexFunc(keys, func(k []byte) bool { return bytes.Equal(k, key) })

		if at < 0 {
			keys = append(keys, key)
			buckets = append(buckets, &bucket{id: id, sets: map[string][]bson.RawValue{}, sums: map[string]int64{}})
			at = len(buckets) - 1
		}

		one := buckets[at]

		for _, element := range elements {
			if element.Key() == fieldID {
				continue
			}

			accumulator, _ := element.Value().DocumentOK()
			first, _ := accumulator.IndexErr(0)
			operand := s.eval(doc, first.Value())

			switch first.Key() {
			case "$sum":
				number, _ := operand.AsInt64OK()
				one.sums[element.Key()] += number
			case "$addToSet":
				if !slices.ContainsFunc(one.sets[element.Key()], func(v bson.RawValue) bool { return equalValues(v, operand) }) {
					one.sets[element.Key()] = append(one.sets[element.Key()], operand)
					held += int64(len(operand.Value))
				}
			}
		}
	}

	if limit := s.groupMemory.Load(); limit != 0 && held > limit {
		return nil, &stageError{code: codeGroupMemory, name: "QueryExceededMemoryLimitNoDiskUseAllowed", text: "memory limit"}
	}

	out := make([]bson.Raw, 0, len(buckets))

	for _, one := range buckets {
		fields := bson.D{{Key: fieldID, Value: one.id}}

		for _, element := range elements {
			accumulator, isDoc := element.Value().DocumentOK()
			first, _ := accumulator.IndexErr(0)

			switch {
			case element.Key() == fieldID || !isDoc:
			case first.Key() == "$sum":
				fields = append(fields, bson.E{Key: element.Key(), Value: int32(one.sums[element.Key()])})
			default:
				set := bson.A{}
				for _, v := range one.sets[element.Key()] {
					set = append(set, v)
				}

				fields = append(fields, bson.E{Key: element.Key(), Value: set})
			}
		}

		raw := mustMarshal(fields)
		if len(raw) > s.limit() {
			return nil, &stageError{code: codeTooLarge, name: "Location10334", text: "BSONObj size is invalid, over the limit"}
		}

		out = append(out, raw)
	}

	return out, nil
}

func equalValues(a, b bson.RawValue) bool {
	if left, isNumber := a.AsInt64OK(); isNumber {
		right, other := b.AsInt64OK()

		return other && left == right
	}

	return a.Type == b.Type && bytes.Equal(a.Value, b.Value)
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

	first, _ := operators.IndexErr(0)
	args, _ := first.Value().ArrayOK()
	list, _ := args.Values()

	switch first.Key() {
	case "$type":
		return rawOf(typeName(s.eval(doc, first.Value()).Type))
	case "$eq":
		return rawOf(len(list) == 2 && equalValues(s.eval(doc, list[0]), s.eval(doc, list[1])))
	case "$cond":
		if len(list) != 3 {
			return bson.RawValue{}
		}

		if truthy(s.eval(doc, list[0])) {
			return s.eval(doc, list[1])
		}

		return s.eval(doc, list[2])
	case "$size":
		array, _ := s.eval(doc, first.Value()).ArrayOK()
		items, _ := array.Values()

		return rawOf(int32(len(items)))
	}

	return expr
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

	values, _ := array.Values()

	return slices.ContainsFunc(values, func(element bson.RawValue) bool { return typeName(element.Type) == name })
}

// typeName is the name the operator $type uses; the zero type is a field that is missing.
func typeName(t bson.Type) string {
	names := map[bson.Type]string{
		bson.TypeDouble: "double", bson.TypeString: "string", bson.TypeEmbeddedDocument: "object",
		bson.TypeArray: "array", bson.TypeBinary: "binData", bson.TypeObjectID: "objectId",
		bson.TypeBoolean: "bool", bson.TypeDateTime: "date", bson.TypeNull: "null", bson.TypeRegex: "regex",
		bson.TypeInt32: "int", bson.TypeTimestamp: "timestamp", bson.TypeInt64: "long",
		bson.TypeDecimal128: "decimal",
	}

	if name, known := names[t]; known {
		return name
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
