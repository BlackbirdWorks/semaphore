package dynamofake

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// invalid is the ValidationException of the service with a message.
func invalid(format string, args ...any) error {
	return apiError{Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: fmt.Sprintf(format, args...)}}
}

const (
	widthPair       = 2
	msgNotSupported = "Query key condition not supported"
	opBeginsWith    = "begins_with"
	opBetween       = "between"
	maxConditions   = 2
	tableKeyAttrs   = 2
	indexKeyAttrs   = 4
)

// condition is one part of a key condition: name op operands.
type condition struct {
	name     string
	op       string
	operands []scalar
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
	if !strings.HasPrefix(token, ":") || !found {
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

func isIdent(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("_#:.-", c) >= 0
}

// comparisonWidth is the width of the operator that starts with < or >.
func comparisonWidth(char byte, rest string) int {
	if strings.HasPrefix(rest, "=") || (char == '<' && strings.HasPrefix(rest, ">")) {
		return widthPair
	}

	return 1
}

// identWidth is the width of the identifier that starts the text.
func identWidth(text string) int {
	width := 1
	for width < len(text) && isIdent(text[width]) {
		width++
	}

	return width
}

// tokenWidth is the width of the token that starts at the offset: 0 for blank space, -1 for a character that no token
// starts with.
func tokenWidth(expr string, offset int) int {
	char := expr[offset]

	switch {
	case strings.IndexByte(" \t\n", char) >= 0:
		return 0
	case strings.IndexByte("(),=", char) >= 0:
		return 1
	case char == '<' || char == '>':
		return comparisonWidth(char, expr[offset+1:])
	case isIdent(char):
		return identWidth(expr[offset:])
	default:
		return -1
	}
}

// tokenize splits a key condition into identifiers, names, values, operators and punctuation.
func tokenize(expr string) ([]string, error) {
	var tokens []string

	for offset := 0; offset < len(expr); {
		width := tokenWidth(expr, offset)

		switch {
		case width < 0:
			return nil, invalid("Invalid KeyConditionExpression: Syntax error; token: %q", string(expr[offset]))
		case width == 0:
			offset++
		default:
			tokens = append(tokens, expr[offset:offset+width])
			offset += width
		}
	}

	return tokens, nil
}

// keyParser reads the tokens of a key condition.
type keyParser struct {
	scope  *exprScope
	tokens []string
	pos    int
}

func (p *keyParser) next() string {
	if p.pos >= len(p.tokens) {
		return ""
	}

	p.pos++

	return p.tokens[p.pos-1]
}

func (p *keyParser) expect(want string) error {
	if got := p.next(); got != want {
		return invalid("Invalid KeyConditionExpression: Syntax error; token: %q, expected: %q", got, want)
	}

	return nil
}

func (p *keyParser) operand() (scalar, error) {
	return p.scope.value(p.next())
}

// condition reads one condition.
func (p *keyParser) condition() (condition, error) {
	first := p.next()

	if first == opBeginsWith {
		return p.beginsWith()
	}

	name, err := p.scope.name(first)
	if err != nil {
		return condition{}, err
	}

	oper := p.next()

	switch strings.ToLower(oper) {
	case "=", "<", "<=", ">", ">=":
		operand, operandErr := p.operand()

		return condition{name: name, op: oper, operands: []scalar{operand}}, operandErr
	case opBetween:
		return p.between(name)
	default:
		return condition{}, invalid(msgNotSupported)
	}
}

func (p *keyParser) between(name string) (condition, error) {
	low, err := p.operand()
	if err != nil {
		return condition{}, err
	}

	if and := p.next(); !strings.EqualFold(and, "and") {
		return condition{}, invalid("Invalid KeyConditionExpression: Syntax error; token: %q, expected: AND", and)
	}

	high, err := p.operand()

	return condition{name: name, op: opBetween, operands: []scalar{low, high}}, err
}

func (p *keyParser) beginsWith() (condition, error) {
	err := p.expect("(")
	if err != nil {
		return condition{}, err
	}

	name, err := p.scope.name(p.next())
	if err != nil {
		return condition{}, err
	}

	err = p.expect(",")
	if err != nil {
		return condition{}, err
	}

	operand, err := p.operand()
	if err != nil {
		return condition{}, err
	}

	if operand.kind != 'S' {
		return condition{}, invalid("Incorrect operand type for operator or function; operator or function: " +
			"begins_with, operand type: N")
	}

	return condition{name: name, op: opBeginsWith, operands: []scalar{operand}}, p.expect(")")
}

// keyCondition is a parsed key condition: a hash key equality and optionally one condition on the range key.
type keyCondition struct {
	hash     condition
	rng      condition
	hasRange bool
}

// parseKey reads a key condition: two conditions at most, in either order.
func parseKey(expr string, scope *exprScope) (keyCondition, error) {
	tokens, err := tokenize(expr)
	if err != nil {
		return keyCondition{}, err
	}

	parser := &keyParser{tokens: tokens, scope: scope}

	var conds []condition

	for {
		cond, condErr := parser.condition()
		if condErr != nil {
			return keyCondition{}, condErr
		}

		conds = append(conds, cond)

		if parser.pos >= len(tokens) {
			break
		}

		if !strings.EqualFold(parser.next(), "and") || len(conds) == maxConditions {
			return keyCondition{}, invalid(msgNotSupported)
		}
	}

	out := keyCondition{hash: conds[0]}
	if len(conds) == maxConditions {
		out.rng, out.hasRange = conds[1], true
	}

	return out, nil
}

// matches reports whether the value satisfies the condition.
func (c condition) matches(val scalar) bool {
	if val.kind != c.operands[0].kind {
		return false
	}

	order := val.compare(c.operands[0])

	switch c.op {
	case "=":
		return order == 0
	case "<":
		return order < 0
	case "<=":
		return order <= 0
	case ">":
		return order > 0
	case ">=":
		return order >= 0
	case opBeginsWith:
		return strings.HasPrefix(val.text, c.operands[0].text)
	default: // between
		return order >= 0 && val.compare(c.operands[1]) <= 0
	}
}

// view is the keys of one read target (the table or an index), and what it holds.
type view struct {
	hashKey  string
	rangeKey string
	keysOnly bool
	index    bool
}

func (t *keyedTable) view(name string) (view, error) {
	if name == "" {
		return view{hashKey: t.schema.HashKey, rangeKey: t.schema.RangeKey}, nil
	}

	for _, index := range t.schema.Indexes {
		if index.Name == name {
			return view{hashKey: index.HashKey, rangeKey: index.RangeKey, keysOnly: index.KeysOnly, index: true}, nil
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

// startKey reads ExclusiveStartKey as a position in the view.
func (t *keyedTable) startKey(tgt view, start map[string]jsontext.Value) (*entry, error) {
	known := len(start) == tableKeyAttrs
	if tgt.index {
		known = len(start) == indexKeyAttrs || (len(start) == indexKeyAttrs-1 && tgt.hashKey == t.schema.HashKey)
	}

	pos := &entry{row: &row{}}
	oks := [4]bool{}

	pos.row.hash, oks[0] = parseScalar(start[t.schema.HashKey])
	pos.row.rng, oks[1] = parseScalar(start[t.schema.RangeKey])
	pos.hash, oks[2] = parseScalar(start[tgt.hashKey])
	pos.rng, oks[3] = parseScalar(start[tgt.rangeKey])

	if !known || slices.Contains(oks[:], false) {
		return nil, invalid("The provided starting key is invalid")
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
		return view{}, keyCondition{}, invalid("The fake supports no Select, ProjectionExpression or FilterExpression")
	}

	tgt, err := table.view(req.IndexName)
	if err != nil {
		return view{}, keyCondition{}, err
	}

	if tgt.index && req.ConsistentRead {
		return view{}, keyCondition{}, invalid("Consistent reads are not supported on global secondary indexes")
	}

	if req.Limit < 0 {
		return view{}, keyCondition{}, invalid("Limit must be greater than or equal to 1")
	}

	cond, err := conditionOf(req, tgt)

	return tgt, cond, err
}

// conditionOf reads the key condition of a request and checks it against the keys of the view.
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

	if cond.hasRange && cond.hash.name == tgt.rangeKey && cond.rng.name == tgt.hashKey {
		cond.hash, cond.rng = cond.rng, cond.hash
	}

	if cond.hash.name != tgt.hashKey || cond.hash.op != "=" || (cond.hasRange && cond.rng.name != tgt.rangeKey) {
		return cond, invalid("Query condition missed key schema element: %s", tgt.hashKey)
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

	return table.run(tgt, req, &queryPlan{cond: cond, size: s.pageSize})
}

// queryPlan is what a Query is run with.
type queryPlan struct {
	cond keyCondition
	size int
}

func (t *keyedTable) run(tgt view, req *input, plan *queryPlan) (any, error) {
	var matched []*entry

	for _, e := range t.entries(tgt) {
		if plan.cond.hash.matches(e.hash) && (!plan.cond.hasRange || plan.cond.rng.matches(e.rng)) {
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
		pos, err := t.startKey(tgt, req.ExclusiveStartKey)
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

// page cuts the matches to one page: at most limit items when it is set, and the page size of the fake.
func (t *keyedTable) page(tgt view, matched []*entry, limit, size int) (any, error) {
	take := size
	if limit > 0 {
		take = min(take, limit)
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

	if len(matched) > 0 && (more || (limit > 0 && len(matched) == limit)) {
		out["LastEvaluatedKey"] = t.key(tgt, matched[len(matched)-1])
	}

	return out, nil
}
