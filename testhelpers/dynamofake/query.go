package dynamofake

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// invalid is the ValidationException of the service with a message.
func invalid(format string, args ...any) error {
	return apiError{Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: fmt.Sprintf(format, args...)}}
}

const (
	opEquals     = "="
	opBeginsWith = "begins_with"
	tableKeys    = 2
	indexKeys    = 4
	// defaultPageItems is the number of items of a page of Query unless [Server.SetPageItems] says otherwise: far more
	// than a test of a few items fills, as the 1 MB page of the service is for small items.
	defaultPageItems = 1000
)

// The two shapes of a key condition that the fake accepts: the partition by equality, then optionally the sort key
// by a comparison or by begins_with. Everything else is refused: a fake that is stricter than the service is safe.
var (
	partitionRE = regexp.MustCompile(`^\s*(#?\w+)\s*=\s*(:\w+)(?:\s+(?i:and)\s+(.+?))?\s*$`)
	compareRE   = regexp.MustCompile(`^(#?\w+)\s*(>=|>|=)\s*(:\w+)$`)
	beginsRE    = regexp.MustCompile(`^begins_with\s*\(\s*(#?\w+)\s*,\s*(:\w+)\s*\)$`)
)

// notSupported is the refusal of what the fake does not model.
func notSupported(what string) error {
	return invalid("The fake does not support %s", what)
}

// exprScope resolves the names and values of an expression and tracks the ones used.
type exprScope struct {
	names      map[string]string
	values     map[string]jsontext.Value
	usedNames  map[string]bool
	usedValues map[string]bool
}

func (e *exprScope) name(token string) (string, error) {
	if !strings.HasPrefix(token, "#") {
		return token, nil
	}

	resolved, found := e.names[token]
	if !found {
		return "", invalid("An expression attribute name used in the document path is not defined; attribute name: %s",
			token)
	}

	e.usedNames[token] = true

	return resolved, nil
}

func (e *exprScope) value(token string) (scalar, error) {
	raw, found := e.values[token]
	if !found {
		return scalar{}, invalid("An expression attribute value used in expression is not defined; attribute value: %s",
			token)
	}

	e.usedValues[token] = true

	val, ok := parseScalar(raw)
	if !ok {
		return scalar{}, invalid("One or more parameter values were invalid: Condition parameter type does not match " +
			"schema type")
	}

	return val, nil
}

// unused reports a name or value that the request supplies and the expression does not use, as the service does.
func (e *exprScope) unused() error {
	for _, set := range []struct {
		used map[string]bool
		what string
		have []string
	}{
		{e.usedNames, "ExpressionAttributeNames", mapKeys(e.names)},
		{e.usedValues, "ExpressionAttributeValues", mapKeys(e.values)},
	} {
		for _, key := range set.have {
			if !set.used[key] {
				return invalid("Value provided in %s unused in expressions: keys: {%s}", set.what, key)
			}
		}
	}

	return nil
}

func mapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	return keys
}

// keyCondition is a parsed key condition: a hash key equality and optionally one condition on the range key.
type keyCondition struct {
	hashName string
	rngName  string
	rngOp    string
	hash     scalar
	rng      scalar
}

// resolve reads a name token and a value token.
func (e *exprScope) resolve(nameToken, valueToken string) (string, scalar, error) {
	name, err := e.name(nameToken)
	if err != nil {
		return "", scalar{}, err
	}

	val, err := e.value(valueToken)

	return name, val, err
}

// parseKey reads a key condition: the partition by equality, then optionally the sort key by =, > or >= or by
// begins_with.
func parseKey(expr string, scope *exprScope) (keyCondition, error) {
	match := partitionRE.FindStringSubmatch(expr)
	if match == nil {
		return keyCondition{}, notSupported("this key condition: " + expr)
	}

	var (
		cond keyCondition
		err  error
	)

	cond.hashName, cond.hash, err = scope.resolve(match[1], match[2])
	if err != nil || match[3] == "" {
		return cond, err
	}

	if m := compareRE.FindStringSubmatch(match[3]); m != nil {
		cond.rngOp = m[2]
		cond.rngName, cond.rng, err = scope.resolve(m[1], m[3])

		return cond, err
	}

	if m := beginsRE.FindStringSubmatch(match[3]); m != nil {
		cond.rngOp = opBeginsWith
		cond.rngName, cond.rng, err = scope.resolve(m[1], m[2])

		return cond, err
	}

	return cond, notSupported("this key condition: " + expr)
}

// matches reports whether the value of the sort key satisfies the condition.
func (c *keyCondition) matches(val scalar) bool {
	order := val.compare(c.rng)

	switch c.rngOp {
	case opEquals:
		return order == 0
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	default: // begins_with
		return strings.HasPrefix(val.text, c.rng.text)
	}
}

// view is the keys of one read target (the table or an index), and what it holds.
type view struct {
	hashKey   string
	rangeKey  string
	hashKind  byte
	rangeKind byte
	keysOnly  bool
	index     bool
}

func (t *keyedTable) view(name string) (view, error) {
	if name == "" {
		return view{hashKey: t.schema.HashKey, rangeKey: t.schema.RangeKey, hashKind: kindOf(t.schema.HashType),
			rangeKind: kindOf(t.schema.RangeType)}, nil
	}

	for _, index := range t.schema.Indexes {
		if index.Name == name {
			return view{hashKey: index.HashKey, rangeKey: index.RangeKey, hashKind: kindOf(index.HashType),
				rangeKind: kindOf(index.RangeType), keysOnly: index.KeysOnly, index: true}, nil
		}
	}

	return view{}, invalid("The table does not have the specified index: %s", name)
}

// entry is a row seen through a view.
type entry struct {
	row  *row
	hash scalar
	rng  scalar
}

func (e *entry) compare(other *entry) int {
	return cmp.Or(e.rng.compare(other.rng), e.row.hash.compare(other.row.hash), e.row.rng.compare(other.row.rng))
}

// entries are the rows of the view with both its keys, from the table or from the index as the lag has it.
func (t *keyedTable) entries(tgt view) []*entry {
	source := t.rows
	if tgt.index {
		source = t.indexed
	}

	out := make([]*entry, 0, len(source))

	for _, r := range source {
		hash, hashOK := parseScalar(r.attrs[tgt.hashKey])
		rng, rngOK := parseScalar(r.attrs[tgt.rangeKey])

		if hashOK && rngOK {
			out = append(out, &entry{row: r, hash: hash, rng: rng})
		}
	}

	return out
}

// project is the item of a row in the view: all of it, or its keys for a KEYS_ONLY index.
func (t *keyedTable) project(tgt view, r *row) (jsontext.Value, error) {
	if !tgt.keysOnly {
		return r.raw, nil
	}

	keep := map[string]jsontext.Value{}

	for _, attr := range []string{t.schema.HashKey, t.schema.RangeKey, tgt.hashKey, tgt.rangeKey} {
		keep[attr] = r.attrs[attr]
	}

	out, err := json.Marshal(keep, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("dynamofake: project: %w", err)
	}

	return out, nil
}

// startKey reads ExclusiveStartKey as a position in the view: the keys of the table and of the index, of their types,
// and in the partition of the query.
func (t *keyedTable) startKey(tgt view, start map[string]jsontext.Value, partition scalar) (*entry, error) {
	known := len(start) == tableKeys
	if tgt.index {
		known = len(start) == indexKeys || (len(start) == indexKeys-1 && tgt.hashKey == t.schema.HashKey)
	}

	pos := &entry{row: &row{}}
	oks := [4]bool{}

	pos.row.hash, oks[0] = parseKind(start[t.schema.HashKey], kindOf(t.schema.HashType))
	pos.row.rng, oks[1] = parseKind(start[t.schema.RangeKey], kindOf(t.schema.RangeType))
	pos.hash, oks[2] = parseKind(start[tgt.hashKey], tgt.hashKind)
	pos.rng, oks[3] = parseKind(start[tgt.rangeKey], tgt.rangeKind)

	if !known || slices.Contains(oks[:], false) {
		return nil, invalid("The provided starting key is invalid")
	}

	if pos.hash.compare(partition) != 0 {
		return nil, invalid("The provided starting key is invalid: The provided key element does not match the schema")
	}

	return pos, nil
}

// key is the LastEvaluatedKey of an entry: the keys of the table and of the view.
func (t *keyedTable) key(tgt view, e *entry) map[string]jsontext.Value {
	return map[string]jsontext.Value{
		t.schema.HashKey: e.row.hash.raw, t.schema.RangeKey: e.row.rng.raw,
		tgt.hashKey: e.hash.raw, tgt.rangeKey: e.rng.raw,
	}
}

// checkQuery validates a Query and reads its key condition, resolved against the view.
func checkQuery(table *keyedTable, req *input) (view, keyCondition, error) {
	if req.Select != "" || req.ProjectionExpression != "" || req.FilterExpression != "" {
		return view{}, keyCondition{}, notSupported("Select, ProjectionExpression or FilterExpression")
	}

	tgt, err := table.view(req.IndexName)
	if err != nil {
		return view{}, keyCondition{}, err
	}

	if tgt.index && req.ConsistentRead {
		return view{}, keyCondition{}, invalid("Consistent reads are not supported on global secondary indexes")
	}

	if req.Limit != nil && *req.Limit < 1 {
		return view{}, keyCondition{}, invalid("Limit must be greater than or equal to 1")
	}

	cond, err := conditionOf(req, tgt)

	return tgt, cond, err
}

// conditionOf reads the key condition of a request and checks it against the keys and the key types of the view.
func conditionOf(req *input, tgt view) (keyCondition, error) {
	scope := &exprScope{
		names: req.ExpressionAttributeNames, values: req.ExpressionAttributeValues,
		usedNames: map[string]bool{}, usedValues: map[string]bool{},
	}

	cond, err := parseKey(req.KeyConditionExpression, scope)
	if err != nil {
		return cond, err
	}

	err = scope.unused()
	if err != nil {
		return cond, err
	}

	if cond.hashName != tgt.hashKey || (cond.rngOp != "" && cond.rngName != tgt.rangeKey) {
		return cond, invalid("Query condition missed key schema element: %s", tgt.hashKey)
	}

	if cond.rngOp == opBeginsWith && tgt.rangeKind != 'S' {
		return cond, invalid("Incorrect operand type for operator or function; operator or function: begins_with, " +
			"operand type: N")
	}

	if cond.hash.kind != tgt.hashKind || (cond.rngOp != "" && cond.rng.kind != tgt.rangeKind) {
		return cond, invalid("One or more parameter values were invalid: Condition parameter type does not match " +
			"schema type")
	}

	return cond, nil
}

// query answers a Query on a keyed table or one of its indexes.
func (s *Server) query(req *input) (any, error) {
	table, found := s.keyed[req.TableName]
	if !found {
		return nil, notFound(req.TableName)
	}

	tgt, cond, err := checkQuery(table, req)
	if err != nil {
		return nil, err
	}

	return table.run(tgt, req, &queryPlan{cond: cond, size: s.pageItems})
}

// queryPlan is what a Query is run with.
type queryPlan struct {
	cond keyCondition
	size int
}

func (t *keyedTable) run(tgt view, req *input, plan *queryPlan) (any, error) {
	var matched []*entry

	for _, e := range t.entries(tgt) {
		if e.hash.compare(plan.cond.hash) == 0 && (plan.cond.rngOp == "" || plan.cond.matches(e.rng)) {
			matched = append(matched, e)
		}
	}

	forward := req.ScanIndexForward == nil || *req.ScanIndexForward

	slices.SortFunc(matched, func(a, b *entry) int {
		if forward {
			return a.compare(b)
		}

		return b.compare(a)
	})

	if len(req.ExclusiveStartKey) > 0 {
		pos, err := t.startKey(tgt, req.ExclusiveStartKey, plan.cond.hash)
		if err != nil {
			return nil, err
		}

		matched = slices.DeleteFunc(matched, func(e *entry) bool {
			if forward {
				return e.compare(pos) <= 0
			}

			return e.compare(pos) >= 0
		})
	}

	if tgt.index {
		defer t.ageIndex()
	}

	return t.page(tgt, matched, req.Limit, plan.size)
}

// page cuts the matches to one page: at most limit items when it is set, and the page cap of the fake.
func (t *keyedTable) page(tgt view, matched []*entry, limit *int, size int) (any, error) {
	take := size
	if limit != nil {
		take = min(take, *limit)
	}

	more := len(matched) > take
	matched = matched[:min(take, len(matched))]
	items := make([]jsontext.Value, 0, len(matched))

	for _, e := range matched {
		item, err := t.project(tgt, e.row)
		if err != nil {
			return nil, err
		}

		items = append(items, item)
	}

	out := map[string]any{fieldItems: items, fieldCount: len(items), "ScannedCount": len(items)}

	if len(matched) > 0 && (more || (limit != nil && len(matched) == *limit)) {
		out["LastEvaluatedKey"] = t.key(tgt, matched[len(matched)-1])
	}

	return out, nil
}
