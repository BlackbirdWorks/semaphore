package dynamofake

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The errors of the Go side of the fake (seeding data).
var (
	errNoTable = errors.New("dynamofake: no such keyed table")
	errBadItem = errors.New("dynamofake: item does not fit the key schema")
)

// The types of a key attribute.
const (
	// TypeS is a string key. It is the type of a key whose type is not set.
	TypeS = "S"
	// TypeN is a number key.
	TypeN = "N"

	// maxDigits is the most significant digits of a number of DynamoDB.
	maxDigits = 38
)

// numberRE is a decimal number as DynamoDB reads it: a sign, digits, a fraction, an exponent.
var numberRE = regexp.MustCompile(`^[+-]?\d+(\.\d+)?([eE][+-]?\d+)?$`)

// kindOf is the kind byte of a key type.
func kindOf(keyType string) byte {
	if keyType == TypeN {
		return 'N'
	}

	return 'S'
}

// validNumber tells whether the text is a decimal number of at most 38 significant digits.
func validNumber(text string) bool {
	if !numberRE.MatchString(text) {
		return false
	}

	mantissa, _, _ := strings.Cut(strings.ToLower(text), "e")
	digits := strings.Trim(strings.NewReplacer("+", "", "-", "", ".", "").Replace(mantissa), "0")

	return len(digits) <= maxDigits
}

// inRange tells whether a number is zero or has a magnitude DynamoDB accepts: from 1E-130 to
// 9.9999999999999999999999999999999999999E+125.
func inRange(num *big.Rat) bool {
	if num.Sign() == 0 {
		return true
	}

	low, _ := new(big.Rat).SetString("1e-130")
	high, _ := new(big.Rat).SetString("9.9999999999999999999999999999999999999e125")
	mag := new(big.Rat).Abs(num)

	return mag.Cmp(low) >= 0 && mag.Cmp(high) <= 0
}

// Index is a global secondary index of a keyed table. Both keys are required. An item without both attributes is not
// in the index (a sparse index). The types of the keys are [TypeS] or [TypeN]; an empty one is [TypeS].
type Index struct {
	Name      string
	HashKey   string
	HashType  string
	RangeKey  string
	RangeType string
	// KeysOnly makes the index project the keys of the table and of the index and nothing else (KEYS_ONLY).
	KeysOnly bool
}

// Schema is the key schema of a keyed table: a hash key and a range key, with their types ([TypeS] or [TypeN]; an
// empty one is [TypeS]), and its indexes. A write whose key attribute has another type is refused, as the service
// refuses it, and so is a condition whose operand has another type.
type Schema struct {
	HashKey   string
	HashType  string
	RangeKey  string
	RangeType string
	Indexes   []Index
}

// scalar is a key value of type S or N.
type scalar struct {
	num  *big.Rat
	text string
	raw  jsontext.Value
	kind byte
}

// parseScalar reads an attribute value of type S or N.
func parseScalar(value jsontext.Value) (scalar, bool) {
	var typed map[string]jsontext.Value

	if json.Unmarshal(value, &typed, jsonkit.Lenient()) != nil || len(typed) != 1 {
		return scalar{}, false
	}

	for name, inner := range typed {
		var text string

		if (name != "S" && name != "N") || json.Unmarshal(inner, &text, jsonkit.Lenient()) != nil {
			return scalar{}, false
		}

		out := scalar{kind: name[0], text: text, raw: value}

		if name == "N" {
			num, ok := new(big.Rat).SetString(text)
			if !ok || !validNumber(text) || !inRange(num) {
				return scalar{}, false
			}

			out.num = num
		}

		return out, true
	}

	return scalar{}, false
}

// parseKind reads an attribute value that must be of the kind.
func parseKind(value jsontext.Value, kind byte) (scalar, bool) {
	val, ok := parseScalar(value)

	return val, ok && val.kind == kind
}

// canon is the text that makes two equal values the same: numbers are normalised.
func (v scalar) canon() string {
	if v.num != nil {
		return "N" + v.num.RatString()
	}

	return "S" + v.text
}

// compare orders values: of one kind by their order in DynamoDB (bytes of a string, value of a number), a number
// before a string.
func (v scalar) compare(other scalar) int {
	if v.kind != other.kind {
		return cmp.Compare(v.kind, other.kind)
	}

	if v.num != nil {
		return v.num.Cmp(other.num)
	}

	return strings.Compare(v.text, other.text)
}

// row is one item. A row is never changed once made.
type row struct {
	attrs map[string]jsontext.Value
	raw   jsontext.Value
	hash  scalar
	rng   scalar
}

// rowID is the identity of a row: its two canonical key values, kept apart so that no pair of keys can run together.
type rowID struct{ hash, rng string }

func (r *row) id() rowID { return rowID{hash: r.hash.canon(), rng: r.rng.canon()} }

// pending is a write that the indexes have not seen yet.
type pending struct {
	row  *row
	id   rowID
	left int
}

// keyedTable is a table with a key schema.
type keyedTable struct {
	rows    map[rowID]*row
	indexed map[rowID]*row
	schema  Schema
	queue   []pending
}

// sortRows orders rows by their table key.
func sortRows(rows []*row) []*row {
	slices.SortFunc(rows, func(a, b *row) int {
		return cmp.Or(a.hash.compare(b.hash), a.rng.compare(b.rng))
	})

	return rows
}

func (t *keyedTable) sorted() []*row {
	rows := make([]*row, 0, len(t.rows))
	for _, r := range t.rows {
		rows = append(rows, r)
	}

	return sortRows(rows)
}

// raws are the items in the order of their key, for Scan.
func (t *keyedTable) raws() []jsontext.Value {
	rows := t.sorted()
	out := make([]jsontext.Value, 0, len(rows))

	for _, r := range rows {
		out = append(out, r.raw)
	}

	return out
}

// drain applies the writes at the head of the queue whose wait is over, in order.
func (t *keyedTable) drain() {
	for len(t.queue) > 0 && t.queue[0].left <= 0 {
		head := t.queue[0]
		t.queue = t.queue[1:]

		if head.row == nil {
			delete(t.indexed, head.id)
		} else {
			t.indexed[head.id] = head.row
		}
	}
}

// CreateTable creates the table with the key schema, or replaces the table of the name with an empty one.
func (s *Server) CreateTable(name string, schema *Schema) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.tables, name)

	own := *schema
	own.Indexes = slices.Clone(schema.Indexes)

	s.keyed[name] = &keyedTable{schema: own, rows: map[rowID]*row{}, indexed: map[rowID]*row{}}
}

// Put writes an item (the JSON of its attributes in the typed form of the service) to a keyed table, and replaces the
// item with the same key. The write reaches the indexes as [Server.SetIndexLag] says.
func (s *Server) Put(name, item string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	table, found := s.keyed[name]
	if !found {
		return fmt.Errorf("%w: %s", errNoTable, name)
	}

	var attrs map[string]jsontext.Value

	if json.Unmarshal([]byte(item), &attrs, jsonkit.Lenient()) != nil {
		return fmt.Errorf("%w: not an item", errBadItem)
	}

	hash, hashOK := parseKind(attrs[table.schema.HashKey], kindOf(table.schema.HashType))
	rng, rngOK := parseKind(attrs[table.schema.RangeKey], kindOf(table.schema.RangeType))

	if !hashOK || !rngOK {
		return fmt.Errorf("%w: key attributes of %s", errBadItem, name)
	}

	for _, index := range table.schema.Indexes {
		for _, attr := range []struct {
			name string
			kind byte
		}{{index.HashKey, kindOf(index.HashType)}, {index.RangeKey, kindOf(index.RangeType)}} {
			if _, has := attrs[attr.name]; !has {
				continue
			}

			if _, ok := parseKind(attrs[attr.name], attr.kind); !ok {
				return fmt.Errorf("%w: index key %s has the wrong type or an invalid number", errBadItem, attr.name)
			}
		}
	}

	entry := &row{attrs: attrs, raw: jsontext.Value(item), hash: hash, rng: rng}
	table.rows[entry.id()] = entry
	s.enqueue(table, entry.id(), entry)

	return nil
}

// Delete removes the item with the key (the JSON of the two key attributes) from a keyed table, as DynamoDB does when
// its TTL expires an item. An absent item is no error.
func (s *Server) Delete(name, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	table, found := s.keyed[name]
	if !found {
		return fmt.Errorf("%w: %s", errNoTable, name)
	}

	var attrs map[string]jsontext.Value

	if json.Unmarshal([]byte(key), &attrs, jsonkit.Lenient()) != nil {
		return fmt.Errorf("%w: not a key", errBadItem)
	}

	entry, ok := keyOf(table, attrs)
	if !ok {
		return fmt.Errorf("%w: key attributes of %s", errBadItem, name)
	}

	delete(table.rows, entry.id())
	s.enqueue(table, entry.id(), nil)

	return nil
}

// keyOf reads a key (exactly the two key attributes) into a row that carries only the key.
func keyOf(table *keyedTable, attrs map[string]jsontext.Value) (*row, bool) {
	hash, hashOK := parseKind(attrs[table.schema.HashKey], kindOf(table.schema.HashType))
	rng, rngOK := parseKind(attrs[table.schema.RangeKey], kindOf(table.schema.RangeType))

	return &row{hash: hash, rng: rng}, hashOK && rngOK && len(attrs) == 2
}

// enqueue sends a write to the indexes after the lag. The caller holds the lock.
func (s *Server) enqueue(table *keyedTable, id rowID, entry *row) {
	table.queue = append(table.queue, pending{id: id, row: entry, left: s.indexLag})
	table.drain()
}

// SetIndexLag makes the indexes trail the table: a write made after this call reaches the indexes once reads of an
// index of the table have answered n times (a Query on an index counts, one on the table does not). Zero, the default,
// is no lag. Writes reach the indexes in the order they were made.
func (s *Server) SetIndexLag(reads int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.indexLag = reads
}

// ReleaseIndex brings the indexes of the table up to date at once, whatever the lag of the writes that wait.
func (s *Server) ReleaseIndex(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	table, found := s.keyed[name]
	if !found {
		return
	}

	for i := range table.queue {
		table.queue[i].left = 0
	}

	table.drain()
}

// ageIndex counts one answered read of an index against the waiting writes. The caller holds the lock.
func (t *keyedTable) ageIndex() {
	for i := range t.queue {
		t.queue[i].left--
	}

	t.drain()
}
