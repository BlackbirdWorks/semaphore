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

// Error makes a refusal an error, so that the code that finds it can return it.
func (f Failure) Error() string { return f.Code + ": " + f.Message }

// invalid is the ValidationException of the service with a message.
func invalid(format string, args ...any) error {
	return Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: fmt.Sprintf(format, args...)}
}

const msgNotSupported = "Query key condition not supported"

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
		have []string
		what string
	}{
		{e.usedNames, mapKeys(e.names), "ExpressionAttributeNames"},
		{e.usedValues, mapKeys(e.values), "ExpressionAttributeValues"},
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

// tokenize splits a key condition into identifiers, names, values, operators and punctuation.
func tokenize(expr string) ([]string, error) {
	var tokens []string

	for i := 0; i < len(expr); {
		char := expr[i]
		width := 1

		switch {
		case char == ' ' || char == '\t' || char == '\n':
			i++

			continue
		case strings.IndexByte("(),=", char) >= 0:
		case char == '<' || char == '>':
			if i+1 < len(expr) && (expr[i+1] == '=' || (char == '<' && expr[i+1] == '>')) {
				width = 2
			}
		case isIdent(char):
			for i+width < len(expr) && isIdent(expr[i+width]) {
				width++
			}
		default:
			return nil, invalid("Invalid KeyConditionExpression: Syntax error; token: %q", string(char))
		}

		tokens = append(tokens, expr[i:i+width])
		i += width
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

func (p *keyParser) operands(count int) ([]scalar, error) {
	out := make([]scalar, 0, count)

	for range count {
		val, err := p.scope.value(p.next())
		if err != nil {
			return nil, err
		}

		out = append(out, val)
	}

	return out, nil
}

// condition reads one condition.
func (p *keyParser) condition() (condition, error) {
	first := p.next()

	if first == "begins_with" {
		return p.beginsWith()
	}

	name, err := p.scope.name(first)
	if err != nil {
		return condition{}, err
	}

	op := p.next()

	switch strings.ToLower(op) {
	case "=", "<", "<=", ">", ">=":
		operands, err := p.operands(1)

		return condition{name: name, op: op, operands: operands}, err
	case "between":
		low, err := p.operands(1)
		if err != nil {
			return condition{}, err
		}

		if and := p.next(); !strings.EqualFold(and, "and") {
			return condition{}, invalid("Invalid KeyConditionExpression: Syntax error; token: %q, expected: AND", and)
		}

		high, err := p.operands(1)

		return condition{name: name, op: "between", operands: append(low, high...)}, err
	default:
		return condition{}, invalid(msgNotSupported)
	}
}

func (p *keyParser) beginsWith() (condition, error) {
	if err := p.expect("("); err != nil {
		return condition{}, err
	}

	name, err := p.scope.name(p.next())
	if err != nil {
		return condition{}, err
	}

	if err = p.expect(","); err != nil {
		return condition{}, err
	}

	operands, err := p.operands(1)
	if err != nil {
		return condition{}, err
	}

	if operands[0].kind != 'S' {
		return condition{}, invalid("Incorrect operand type for operator or function; operator or function: " +
			"begins_with, operand type: N")
	}

	return condition{name: name, op: "begins_with", operands: operands}, p.expect(")")
}

// parseKey reads a key condition: a hash key equality, and optionally one condition on the range key, in either order.
func parseKey(expr string, scope *exprScope) (hash, rng condition, hasRange bool, err error) {
	tokens, err := tokenize(expr)
	if err != nil {
		return hash, rng, false, err
	}

	parser := &keyParser{tokens: tokens, scope: scope}

	var conds []condition

	for {
		cond, err := parser.condition()
		if err != nil {
			return hash, rng, false, err
		}

		conds = append(conds, cond)

		if parser.pos >= len(tokens) {
			break
		}

		if !strings.EqualFold(parser.next(), "and") || len(conds) == 2 {
			return hash, rng, false, invalid(msgNotSupported)
		}
	}

	hash = conds[0]
	if len(conds) == 2 {
		rng, hasRange = conds[1], true
	}

	return hash, rng, hasRange, nil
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
	case "begins_with":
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

func (e entry) compare(other entry) int {
	return cmp.Or(e.rng.compare(other.rng), e.row.hash.compare(other.row.hash), e.row.rng.compare(other.row.rng))
}

// entries are the rows of the view with both its keys, from the table or from the index as the lag has it.
func (t *keyedTable) entries(v view) []entry {
	source := t.rows
	if v.index {
		source = t.indexed
	}

	out := make([]entry, 0, len(source))

	for _, r := range source {
		hash, hashOK := parseScalar(r.attrs[v.hashKey])
		rng, rngOK := parseScalar(r.attrs[v.rangeKey])

		if hashOK && rngOK {
			out = append(out, entry{row: r, hash: hash, rng: rng})
		}
	}

	return out
}

// project is the item of a row in the view: all of it, or its keys for a KEYS_ONLY index.
func (t *keyedTable) project(v view, r *row) (jsontext.Value, error) {
	if !v.keysOnly {
		return r.raw, nil
	}

	keep := map[string]jsontext.Value{}

	for _, attr := range []string{t.schema.HashKey, t.schema.RangeKey, v.hashKey, v.rangeKey} {
		keep[attr] = r.attrs[attr]
	}

	out, err := json.Marshal(keep, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("dynamofake: project: %w", err)
	}

	return out, nil
}

// startKey reads ExclusiveStartKey as a position in the view.
func (t *keyedTable) startKey(v view, start map[string]jsontext.Value) (entry, error) {
	known := len(start) == 2
	if v.index {
		known = len(start) == 4 || (len(start) == 3 && v.hashKey == t.schema.HashKey)
	}

	pos := entry{row: &row{}}
	oks := [4]bool{}

	pos.row.hash, oks[0] = parseScalar(start[t.schema.HashKey])
	pos.row.rng, oks[1] = parseScalar(start[t.schema.RangeKey])
	pos.hash, oks[2] = parseScalar(start[v.hashKey])
	pos.rng, oks[3] = parseScalar(start[v.rangeKey])

	if !known || slices.Contains(oks[:], false) {
		return entry{}, invalid("The provided starting key is invalid")
	}

	return pos, nil
}

// key is the LastEvaluatedKey of an entry: the keys of the table and of the view.
func (t *keyedTable) key(v view, e entry) map[string]jsontext.Value {
	return map[string]jsontext.Value{
		t.schema.HashKey: e.row.hash.raw, t.schema.RangeKey: e.row.rng.raw,
		v.hashKey: e.hash.raw, v.rangeKey: e.rng.raw,
	}
}

// query answers a Query on a keyed table or one of its indexes.
func (s *Server) query(in *input) (any, error) {
	table, found := s.keyed[in.TableName]
	if !found {
		return nil, s.notFound(in.TableName)
	}

	if in.Select != "" || in.ProjectionExpression != "" || in.FilterExpression != "" {
		return nil, invalid("The fake supports no Select, ProjectionExpression or FilterExpression")
	}

	v, err := table.view(in.IndexName)
	if err != nil {
		return nil, err
	}

	if v.index && in.ConsistentRead {
		return nil, invalid("Consistent reads are not supported on global secondary indexes")
	}

	scope := &exprScope{
		names: in.ExpressionAttributeNames, values: in.ExpressionAttributeValues,
		usedNames: map[string]bool{}, usedValues: map[string]bool{},
	}

	hashCond, rangeCond, hasRange, err := parseKey(in.KeyConditionExpression, scope)
	if err != nil {
		return nil, err
	}

	if err = scope.unused(); err != nil {
		return nil, err
	}

	if hasRange && hashCond.name == v.rangeKey && rangeCond.name == v.hashKey {
		hashCond, rangeCond = rangeCond, hashCond
	}

	if hashCond.name != v.hashKey || hashCond.op != "=" || (hasRange && rangeCond.name != v.rangeKey) ||
		(hasRange && rangeCond.name == hashCond.name) {
		return nil, invalid("Query condition missed key schema element: %s", v.hashKey)
	}

	if in.Limit < 0 {
		return nil, invalid("Limit must be greater than or equal to 1")
	}

	return table.run(v, in, &queryPlan{hash: hashCond, rng: rangeCond, hasRange: hasRange, size: s.pageSize})
}

// queryPlan is what a Query is run with.
type queryPlan struct {
	hash     condition
	rng      condition
	size     int
	hasRange bool
}

func (t *keyedTable) run(v view, in *input, plan *queryPlan) (any, error) {
	var matched []entry

	for _, e := range t.entries(v) {
		if plan.hash.matches(e.hash) && (!plan.hasRange || plan.rng.matches(e.rng)) {
			matched = append(matched, e)
		}
	}

	forward := in.ScanIndexForward == nil || *in.ScanIndexForward

	slices.SortFunc(matched, func(a, b entry) int {
		if forward {
			return a.compare(b)
		}

		return b.compare(a)
	})

	if len(in.ExclusiveStartKey) > 0 {
		pos, err := t.startKey(v, in.ExclusiveStartKey)
		if err != nil {
			return nil, err
		}

		matched = slices.DeleteFunc(matched, func(e entry) bool {
			if forward {
				return e.compare(pos) <= 0
			}

			return e.compare(pos) >= 0
		})
	}

	if v.index {
		defer t.ageIndex()
	}

	return t.page(v, matched, in.Limit, plan.size)
}

// page cuts the matches to one page: at most limit items when it is set, and the page size of the fake.
func (t *keyedTable) page(v view, matched []entry, limit, size int) (any, error) {
	take := size
	if limit > 0 {
		take = min(take, limit)
	}

	more := len(matched) > take
	matched = matched[:min(take, len(matched))]
	items := make([]jsontext.Value, 0, len(matched))

	for _, e := range matched {
		item, err := t.project(v, e.row)
		if err != nil {
			return nil, err
		}

		items = append(items, item)
	}

	out := map[string]any{"Items": items, "Count": len(items), "ScannedCount": len(items)}

	if len(matched) > 0 && (more || (limit > 0 && len(matched) == limit)) {
		out["LastEvaluatedKey"] = t.key(v, matched[len(matched)-1])
	}

	return out, nil
}
