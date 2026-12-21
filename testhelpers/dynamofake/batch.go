package dynamofake

import (
	"encoding/json/jsontext"
	"slices"
)

// MaxBatchKeys is the most keys one BatchGetItem may ask for.
const MaxBatchKeys = 100

// batchTable is the part of a BatchGetItem request for one table.
type batchTable struct {
	ProjectionExpression string
	Keys                 []map[string]jsontext.Value
	ConsistentRead       bool
}

// batchAnswer is the body of a BatchGetItem answer.
type batchAnswer struct {
	Responses       map[string][]jsontext.Value
	UnprocessedKeys map[string]unprocessedTable
}

// unprocessedTable is the part of a BatchGetItem answer for the keys that were not read.
type unprocessedTable struct {
	Keys           []map[string]jsontext.Value
	ConsistentRead bool
}

// batchKey is one key of a BatchGetItem, in the order of the request.
type batchKey struct {
	key   map[string]jsontext.Value
	table string
}

// lookup finds the item of a key of the request.
func (t *keyedTable) lookup(key map[string]jsontext.Value) (*row, error) {
	probe, ok := keyOf(t, key)
	if !ok {
		return nil, invalid("The provided key element does not match the schema")
	}

	return t.rows[probe.id()], nil
}

// LeaveUnprocessed scripts BatchGetItem: for each of the next calls, the last n keys of the request come back in
// UnprocessedKeys instead of being read.
func (s *Server) LeaveUnprocessed(n, calls int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.leaveKeys, s.leaveCalls = n, calls
}

// batchGet answers BatchGetItem on keyed tables.
func (s *Server) batchGet(req *input) (any, error) {
	if len(req.RequestItems) == 0 {
		return nil, invalid("1 validation error detected: Value '{}' at 'requestItems' failed to satisfy constraint: " +
			"Map value must satisfy constraint: [Member must have length less than or equal to 100, Member must have " +
			"length greater than or equal to 1]")
	}

	names := mapKeys(req.RequestItems)

	var keys []batchKey

	for _, name := range names {
		table, found := s.keyed[name]
		if !found {
			return nil, notFound(name)
		}

		spec := req.RequestItems[name]
		if spec.ProjectionExpression != "" {
			return nil, invalid("The fake supports no ProjectionExpression")
		}

		if len(spec.Keys) == 0 {
			return nil, invalid("1 validation error detected: Value '[]' at 'requestItems.%s.member.keys' failed to "+
				"satisfy constraint: Member must have length greater than or equal to 1", name)
		}

		seen := map[rowID]bool{}

		for _, key := range spec.Keys {
			probe, ok := keyOf(table, key)
			if !ok {
				return nil, invalid("The provided key element does not match the schema")
			}

			if seen[probe.id()] {
				return nil, invalid("Provided list of item keys contains duplicates")
			}

			seen[probe.id()] = true

			keys = append(keys, batchKey{table: name, key: key})
		}
	}

	if len(keys) > MaxBatchKeys {
		return nil, invalid("Too many items requested for the BatchGetItem call")
	}

	return s.readBatch(names, keys, req), nil
}

// readBatch reads the keys, minus the ones the script leaves unprocessed. The items come back in the reverse of the
// order of the request: the service gives no order, and a client that pairs the keys with the items by position must
// fail here as it would there. The order is fixed, with no random source, so a test is repeatable.
func (s *Server) readBatch(names []string, keys []batchKey, req *input) any {
	left := 0

	if s.leaveCalls > 0 {
		s.leaveCalls--
		left = min(s.leaveKeys, len(keys))
	}

	read, unread := keys[:len(keys)-left], keys[len(keys)-left:]
	responses := map[string][]jsontext.Value{}

	for _, name := range names {
		responses[name] = []jsontext.Value{}
	}

	for _, key := range slices.Backward(read) {
		//nolint:errcheck // missing table item yields nil
		if item, _ := s.keyed[key.table].lookup(key.key); item != nil {
			responses[key.table] = append(responses[key.table], item.raw)
		}
	}

	unprocessed := map[string]unprocessedTable{}

	for _, key := range unread {
		entry := unprocessed[key.table]
		entry.ConsistentRead = req.RequestItems[key.table].ConsistentRead
		entry.Keys = append(entry.Keys, key.key)
		unprocessed[key.table] = entry
	}

	return batchAnswer{Responses: responses, UnprocessedKeys: unprocessed}
}
