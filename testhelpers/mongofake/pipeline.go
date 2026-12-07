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
	stageFacet        = "$facet"
	stageMatch        = "$match"
	stageGroup        = "$group"
	stageCount        = "$count"
	stageAddFields    = "$addFields"
	stageLimit        = "$limit"
	stageProject      = "$project"
	variableNow       = "$$NOW"

	codeFacetTooLarge = 4031700
	codeBadPipeline   = 40324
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

// Reads is the number of documents the server has answered with: those of a find, and those of the changed branch of a
// $facet.
func (s *Server) Reads() int { return int(s.reads.Load()) }

// SetMaxDocument sets the size over which an answer of $facet is refused (code 4031700), in bytes; zero (the default)
// is the 16 MiB of a real server.
func (s *Server) SetMaxDocument(n int) { s.maxDocument.Store(int64(n)) }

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

// pipeline answers an aggregate that is no change stream: the stages $facet, $match, $group, $count, $addFields,
// $limit and $project, with the operators the flag source sends ($type string, $gte on dates, equality) and the
// variable $$NOW. It is no aggregation engine: any other stage is refused.
func (s *Server) pipeline(database string, command bson.Raw) bson.D {
	name, _ := command.Lookup(commandAggregate).StringValueOK()

	docs := make([]bson.Raw, 0, len(s.data[database+"."+name]))

	for _, doc := range s.data[database+"."+name] {
		raw, err := bson.Marshal(doc)
		if err == nil {
			docs = append(docs, raw)
		}
	}

	out, ok := s.runStages(docs, stagesOf(command.Lookup("pipeline")))
	if !ok {
		return failure(codeBadPipeline, "Location40324", "the fake does not know this stage")
	}

	if s.facetTooLarge(out) {
		return failure(codeFacetTooLarge, "Location4031700", "document constructed by $facet is too large")
	}

	reply := make([]bson.D, 0, len(out))

	for _, raw := range out {
		var doc bson.D

		if bson.Unmarshal(raw, &doc) == nil {
			reply = append(reply, doc)
		}
	}

	return s.batch("firstBatch", database+"."+name, reply, defaultBatchSize)
}

// facetTooLarge tells whether one document of the answer is over the limit of a document.
func (s *Server) facetTooLarge(out []bson.Raw) bool {
	limit := int(s.maxDocument.Load())
	if limit == 0 {
		limit = maxBSONSize
	}

	for _, raw := range out {
		if len(raw) > limit {
			return true
		}
	}

	return false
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

// runStages applies the stages in order, and reports false for a stage it does not know.
func (s *Server) runStages(docs, stages []bson.Raw) ([]bson.Raw, bool) {
	for _, stage := range stages {
		element, err := stage.IndexErr(0)
		if err != nil {
			return nil, false
		}

		var known bool

		docs, known = s.runStage(docs, element)
		if !known {
			return nil, false
		}
	}

	return docs, true
}

func (s *Server) runStage(docs []bson.Raw, stage bson.RawElement) ([]bson.Raw, bool) {
	value := stage.Value()

	switch stage.Key() {
	case stageMatch:
		filter, _ := value.DocumentOK()

		out := make([]bson.Raw, 0, len(docs))

		for _, doc := range docs {
			if matches(doc, filter) {
				out = append(out, doc)
			}
		}

		return out, true
	case stageGroup:
		return group(docs, value), true
	case stageCount:
		field, _ := value.StringValueOK()

		if len(docs) == 0 {
			return nil, true
		}

		return []bson.Raw{mustMarshal(bson.D{{Key: field, Value: int64(len(docs))}})}, true
	case stageLimit:
		n, _ := value.AsInt64OK()

		return docs[:min(int(n), len(docs))], true
	case stageProject:
		return s.addNow(docs, false), true
	case stageAddFields:
		return s.addNow(docs, true), true
	case stageFacet:
		return s.facet(docs, value), true
	}

	return nil, false
}

// addNow adds the field now, the clock of the server, to every document ($addFields), or replaces every document by one
// that holds it ($project).
func (s *Server) addNow(docs []bson.Raw, keep bool) []bson.Raw {
	out := make([]bson.Raw, 0, len(docs))

	for _, doc := range docs {
		fields := make(bson.D, 0, 1)

		if keep {
			_ = bson.Unmarshal(doc, &fields)
		}

		out = append(out, mustMarshal(append(fields, bson.E{Key: "now", Value: s.now()})))
	}

	return out
}

// facet runs each branch over the same input and answers one document that holds the output of each.
func (s *Server) facet(docs []bson.Raw, value bson.RawValue) []bson.Raw {
	branches, _ := value.DocumentOK()
	elements, _ := branches.Elements()

	result := make(bson.D, 0, len(elements))

	for _, branch := range elements {
		out, _ := s.runStages(docs, stagesOf(branch.Value()))

		array := make(bson.A, 0, len(out))

		for _, raw := range out {
			array = append(array, raw)
		}

		if branch.Key() == "changed" {
			s.reads.Add(int64(len(out)))
		}

		result = append(result, bson.E{Key: branch.Key(), Value: array})
	}

	return []bson.Raw{mustMarshal(result)}
}

// group answers one document {_id: value} for each distinct value of the field the _id names ("$field").
func group(docs []bson.Raw, spec bson.RawValue) []bson.Raw {
	body, _ := spec.DocumentOK()
	path, _ := body.Lookup(fieldID).StringValueOK()
	field := path[min(1, len(path)):]

	var (
		seen [][]byte
		out  []bson.Raw
	)

	for _, doc := range docs {
		value := doc.Lookup(field)
		key := append([]byte{byte(value.Type)}, value.Value...)

		if containsBytes(seen, key) {
			continue
		}

		seen = append(seen, key)
		out = append(out, mustMarshal(bson.D{{Key: fieldID, Value: value}}))
	}

	return out
}

func containsBytes(all [][]byte, one []byte) bool {
	for _, each := range all {
		if bytes.Equal(each, one) {
			return true
		}
	}

	return false
}

// matches tells whether the document passes the filter: each field is an equality or a document of the operators $type
// (string, date), $gte (on a date) and $not with one of those.
func matches(doc, filter bson.Raw) bool {
	elements, err := filter.Elements()
	if err != nil {
		return false
	}

	for _, want := range elements {
		got, lookupErr := doc.LookupErr(want.Key())
		present := lookupErr == nil

		if !fieldMatches(got, present, want.Value()) {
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

		return present && typeName(got.Type) == name
	case "$not":
		inner, _ := value.DocumentOK()

		return !fieldMatches(got, present, bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: inner})
	case "$gte":
		return present && got.Type == bson.TypeDateTime && value.Type == bson.TypeDateTime &&
			got.DateTime() >= value.DateTime()
	}

	return false
}

func typeName(t bson.Type) string {
	if t == bson.TypeString {
		return "string"
	}

	if t == bson.TypeDateTime {
		return "date"
	}

	return ""
}

func mustMarshal(doc bson.D) bson.Raw {
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil
	}

	return raw
}
