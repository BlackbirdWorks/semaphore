// Package nikunjycache keeps one parsed evaluator for each nikunjy query of the rules, and the keys that the rules
// that were validated use to find it.
package nikunjycache

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	// Rotation and shift distances of the query hash (xxhash like mixing).
	rotate0     = 29
	rotate1     = 31
	rotate2     = 33
	rotate3     = 37
	mixRotate1  = 11
	mixRotate2  = 23
	mixRotate3  = 47
	tailRotate  = 13
	finalShift1 = 32
	finalShift2 = 29
)

// Cache keeps one parsed *parser.Evaluator per query string. Parsing the
// query via ANTLR is the dominant cost of a nikunjy rule evaluation. An evaluator compiles
// its rule on the first Process and is then safe for concurrent use, so one evaluator per
// query serves every evaluation, and the garbage collector never drops it while the query
// is cached.
//
// An entry is evicted once no validated rule list contains its query. refs counts those
// rule lists per query: the cache is owned by a Service, which is shared by the flag
// sets that the same client reloads, so one reload must not evict a query another
// rule list still uses.
//
// Finding the entry of a query costs a hash of the whole query string, which is milliseconds
// for the megabytes of a large list, plus a comparison of its bytes. So the evaluation of a
// rule does not look its query up in entries. When a rule is validated, its query is hashed
// once and the hash is saved in the rule (Rule.QueryHash); byKey maps that hash to the
// evaluator, and evaluating the rule only reads byKey (see lookup).
type Cache struct {
	refs map[string]int
	// hash is the hash saved in the rules, see WithHash.
	hash func(string) uint64
	// parse parses a query that is not cached, see WithParser.
	parse   func(string) (*parser.Evaluator, error)
	keyRefs map[uint64]int // the validated rule lists that use each key, protected by keysMu
	entries sync.Map       // map[string]*parser.Evaluator
	// byKey maps a rule's QueryHash to the evaluator of the rule's query text. A key is
	// shared by the rules that have the same text, and is never shared by two different
	// texts: intern gives the second text of a hash another key.
	byKey sync.Map // map[uint64]*keyedEvaluator
	// epoch counts the resets. The cleanups of the rule lists that were retained before a reset must not
	// release anything from what was rebuilt after it, so each one remembers the epoch it was registered in.
	epoch atomic.Uint64
	// parsed is the number of queries parsed since the start. It moves only when a query is parsed, never when one is
	// read.
	parsed atomic.Uint64
	// keysMinQueryLen is the length from which a query is given a key. A short query is hashed and
	// compared by get faster than a key is saved, released and looked up: giving it a key would only
	// make loading slower and keep its evaluator in memory. See WithKeysMinQueryLen.
	keysMinQueryLen int
	refsMu          sync.Mutex
	keysMu          sync.Mutex
	// keysEnabled is whether index saves keys. It is not when the keys could not be released: the
	// rules are then evaluated through get, as rules that are not validated. See WithKeys.
	keysEnabled bool
}

// defaultKeysMinQueryLen is the default length from which a nikunjy query is given a key.
const defaultKeysMinQueryLen = 1024

// keyedEvaluator is the evaluator of a query text. Its key is only used for rules
// whose query is that text: lookup compares the text.
type keyedEvaluator struct {
	evaluator *parser.Evaluator
	query     string
}

// RuleQuery is the query of rule number rule of the retained rules.
type RuleQuery struct {
	raw     string
	trimmed string
	rule    int
	// hash is the hash of raw if known computed it already.
	hash   uint64
	hashed bool
}

// KnownQuery is what Known found for the query of a rule that qualifies for a key.
type KnownQuery struct {
	// Evaluator is the evaluator of a query whose text has a key already: the rule is validated
	// by it, with no lookup of its text in the evaluator cache.
	Evaluator *parser.Evaluator
	// hash is the hash of the text of a query that has no key yet.
	hash uint64
}

// hashQuery is a fast, non-cryptographic hash of the bytes of the query, that reads
// them 32 at a time. It does not rely on the runtime (no hash/maphash) and it has no seed, so
// the hash of a query is the same in every process. Its collisions are handled by intern.
func hashQuery(query string) uint64 {
	const (
		prime1 = 0x9E3779B185EBCA87
		prime2 = 0xC2B2AE3D27D4EB4F
		prime3 = 0x165667B19E3779F9
	)

	b := unsafe.Slice(
		unsafe.StringData(query),
		len(query),
	)

	hash0, hash1, hash2, hash3 := uint64(len(query))*prime3, uint64(prime1), uint64(prime2), uint64(prime3)
	for ; len(b) >= 32; b = b[32:] {
		hash0 = bits.RotateLeft64((hash0^binary.LittleEndian.Uint64(b))*prime1, rotate0)
		hash1 = bits.RotateLeft64((hash1^binary.LittleEndian.Uint64(b[8:]))*prime2, rotate1)
		hash2 = bits.RotateLeft64((hash2^binary.LittleEndian.Uint64(b[16:]))*prime3, rotate2)
		hash3 = bits.RotateLeft64((hash3^binary.LittleEndian.Uint64(b[24:]))*prime1, rotate3)
	}

	hashVal := hash0 ^ bits.RotateLeft64(hash1, mixRotate1) ^
		bits.RotateLeft64(hash2, mixRotate2) ^ bits.RotateLeft64(hash3, mixRotate3)
	for ; len(b) >= 8; b = b[8:] {
		hashVal = bits.RotateLeft64((hashVal^binary.LittleEndian.Uint64(b))*prime2, rotate1)
	}

	for _, byt := range b {
		hashVal = bits.RotateLeft64((hashVal^uint64(byt))*prime1, tailRotate)
	}

	hashVal ^= hashVal >> finalShift1
	hashVal *= prime2
	hashVal ^= hashVal >> finalShift2

	return hashVal
}

// Access is how the cache reads the rules of type R that it indexes. All the functions are required.
type Access[R any] struct {
	// Enabled reports whether the rule is evaluated: a disabled rule is not given a key.
	Enabled func(*R) bool
	// Query returns the pointer to the text of the query of the rule, nil if it has none. The cache replaces the text
	// of an indexed rule by another string with the same bytes, so that the rules with one text share its memory.
	Query func(*R) *string
	// Hash returns the pointer to the key that the cache saves in the rule, 0 for a rule that was not indexed.
	Hash func(*R) *uint64
	// IsNikunjy reports whether the query text is a nikunjy query (it is not when it is a JsonLogic query).
	IsNikunjy func(raw string) bool
}

// Option customizes the Cache that New creates.
type Option func(*Cache)

// WithHash sets the hash that gives the keys of the queries. A key is never shared by two texts, whatever the hash:
// the default one is fast and has no seed, this one lets a caller force collisions.
func WithHash(hash func(string) uint64) Option {
	return func(c *Cache) { c.hash = hash }
}

// WithKeysMinQueryLen sets the length from which a query is given a key (default 1024).
func WithKeysMinQueryLen(minLen int) Option {
	return func(c *Cache) { c.keysMinQueryLen = minLen }
}

// WithKeys sets whether the queries are given keys (default true). Without keys the rules are evaluated through
// Get, as the rules that were not validated are.
func WithKeys(enabled bool) Option {
	return func(c *Cache) { c.keysEnabled = enabled }
}

// WithParser sets the function that parses the queries that are not cached (default parser.NewEvaluator).
func WithParser(parse func(string) (*parser.Evaluator, error)) Option {
	return func(c *Cache) { c.parse = parse }
}

// New creates an empty Cache.
func New(opts ...Option) *Cache {
	cache := &Cache{
		refs:    map[string]int{},
		hash:    hashQuery,
		parse:   parser.NewEvaluator,
		keyRefs: map[uint64]int{},

		keysEnabled:     true,
		keysMinQueryLen: defaultKeysMinQueryLen,
	}
	for _, opt := range opts {
		opt(cache)
	}

	return cache
}

// Get returns the evaluator of the query, parsed once for every query text.
func (c *Cache) Get(query string) (*parser.Evaluator, error) {
	if v, ok := loadPtr[parser.Evaluator](&c.entries, query); ok {
		return v, nil
	}

	eval, err := c.parse(query)
	c.parsed.Add(1)

	if err != nil {
		return nil, fmt.Errorf("parsing the query: %w", err)
	}

	actual, _ := c.entries.LoadOrStore(query, eval)

	return ptrOr(actual, eval), nil
}

// Validate parses the query through the cache and evaluates it on an empty context. That
// first Process also compiles the rule, so its first evaluation does not pay for it. It returns the evaluator.
func (c *Cache) Validate(query string) (*parser.Evaluator, error) {
	evaluator, err := c.Get(query)
	if err != nil {
		return nil, fmt.Errorf("invalid query: %w", err)
	}

	if evaluator.HasSegments() {
		// the rule can only be evaluated with the segment states, and it was compiled by NewEvaluator
		return evaluator, nil
	}

	_, processErr := evaluator.Process(map[string]any{})
	if processErr != nil {
		return nil, fmt.Errorf("invalid query: %w", processErr)
	}

	return evaluator, nil
}

// Retain keeps the entries of the nikunjy queries in rules until rules is garbage
// collected. After a configuration reload, the rules of the previous configuration
// become unreachable, and the queries that no remaining rule list uses are evicted.
// The queries that known found are not retained: their keys keep them.
//
// It returns the queries of the rules, for index.
func Retain[R any](cache *Cache, access Access[R], rules *[]R, known []KnownQuery) []RuleQuery {
	if rules == nil {
		return nil
	}
	// The epoch is read before anything is counted: a reset in between makes the cleanup a no-op (the
	// entries are kept), never an eviction of what the rebuilt cache holds.
	epoch := cache.epoch.Load()
	queries := make([]string, 0, len(*rules))

	ruleQueries := make([]RuleQuery, 0, len(*rules))
	for i := range *rules {
		if len(known) > i && known[i].Evaluator != nil {
			continue
		}

		raw := ""
		if query := access.Query(&(*rules)[i]); query != nil {
			raw = *query
		}

		if !access.IsNikunjy(raw) {
			continue
		}

		trimmed := evalcore.StrTrim(raw)

		queries = append(queries, trimmed)
		if trimmed != "" {
			q := RuleQuery{rule: i, raw: raw, trimmed: trimmed}
			if len(known) > i && known[i].hash != 0 {
				q.hash, q.hashed = known[i].hash, true
			}

			ruleQueries = append(ruleQueries, q)
		}
	}

	if len(queries) == 0 {
		return nil
	}

	cache.refsMu.Lock()
	for _, q := range queries {
		cache.refs[q]++
	}
	cache.refsMu.Unlock()
	runtime.AddCleanup(rules, func(q []string) { cache.releaseAt(epoch, q) }, queries)

	return ruleQueries
}

// mayBeNikunjyQuery is false for a query that is surely not a nikunjy query, JsonLogic being
// the other format. It reads the start of the query only.
func mayBeNikunjyQuery(query string) bool {
	trimmed := strings.TrimLeft(query, " \t\n\r")

	return !strings.HasPrefix(trimmed, "{") && !strings.HasPrefix(trimmed, "null")
}

// Known looks up the queries of the enabled rules that qualify for a key by their hash, before
// the rules are validated. A query whose text has a key already was validated, and its evaluator
// is kept: the rule is then validated without looking its text up in the evaluator cache, and
// the text is read once, to hash it and to compare it with the text of the key, as it is for the
// queries of the previous load. The keys it finds are released once rules is garbage collected.
// For the other queries it saves the hash, for index. It returns nil if no query qualifies.
func Known[R any](cache *Cache, access Access[R], rules *[]R) []KnownQuery {
	if rules == nil || !cache.keysEnabled {
		return nil
	}

	epoch := cache.epoch.Load() // before the references are counted, see retain

	var (
		found []KnownQuery
		keys  []uint64
	)

	for i := range *rules {
		r := &(*rules)[i]
		if !qualifiesForKnown(cache, access, r) {
			continue
		}

		if found == nil {
			found = make([]KnownQuery, len(*rules))
		}

		key, entry, hash := knownEntry(cache, access, r)
		if entry == nil {
			found[i].hash = hash

			continue
		}

		found[i].Evaluator = entry.evaluator

		keys = append(keys, key)
		// The rule shares the bytes of the text of its key: see index.
		query := access.Query(r)
		if unsafe.StringData(*query) != unsafe.StringData(entry.query) {
			*query = entry.query
		}
	}

	if len(keys) > 0 {
		runtime.AddCleanup(rules, func(k []uint64) { cache.unindexAt(epoch, k) }, keys)
	}

	return found
}

// qualifiesForKnown is true for an enabled rule whose query may be a nikunjy query long enough
// to have a key.
func qualifiesForKnown[R any](cache *Cache, access Access[R], r *R) bool {
	query := access.Query(r)

	return access.Enabled(r) && query != nil && len(*query) >= cache.keysMinQueryLen && mayBeNikunjyQuery(*query)
}

// knownEntry finds the entry of the query of r. A rule that was validated before has its key and
// text already. Otherwise the query is hashed, the hash is returned so that index does not hash
// it again, and the key is saved in r if the query has one. It returns a nil entry if the query
// has no key.
func knownEntry[R any](cache *Cache, access Access[R], r *R) (uint64, *keyedEvaluator, uint64) {
	raw := *access.Query(r)
	hashField := access.Hash(r)

	key := *hashField
	if entry := cache.referenceEntry(key, raw); entry != nil {
		return key, entry, 0
	}

	hash := cache.hash(raw)

	key, entry := cache.find(hash, raw)
	if entry != nil {
		*hashField = key
	}

	return key, entry, hash
}

// Index saves the hash of the queries in their rules, so that evaluating a rule finds its
// evaluator without hashing the query. It must run once the queries are validated, and only for
// the queries that retain returned for rules; evaluators[i] is the evaluator that validated the
// query of rules[i]. The keys it adds are removed once rules is garbage collected. It is the only
// code that writes QueryHash and the Query of a rule (with known), so rules must not be
// evaluated while they are indexed for the first time: a configuration is validated before it is
// served.
func Index[R any](cache *Cache, access Access[R], rules *[]R, queries []RuleQuery, evaluators []*parser.Evaluator) {
	if !cache.keysEnabled {
		return
	}

	epoch := cache.epoch.Load() // before the references are counted, see retain

	keys := make([]uint64, 0, len(queries))
	for _, query := range queries {
		evaluator := evaluators[query.rule]

		r := &(*rules)[query.rule]
		text := access.Query(r)

		if evaluator == nil || len(query.raw) < cache.keysMinQueryLen || text == nil || *text != query.raw {
			continue // not validated, short, or changed while the rules were validated
		}

		hash := query.hash
		if !query.hashed {
			hash = cache.hash(query.raw)
		}

		key, entry := cache.intern(query.raw, hash, evaluator)
		keys = append(keys, key)
		*access.Hash(r) = key
		// The rule shares the bytes of the text of its key. The text is the same, but the
		// evaluation of the rule recognizes it without reading its bytes, and the memory of the
		// copies that every flag holds is released.
		if unsafe.StringData(query.raw) != unsafe.StringData(entry.query) {
			*text = entry.query
		}
	}

	if len(keys) > 0 {
		runtime.AddCleanup(rules, func(k []uint64) { cache.unindexAt(epoch, k) }, keys)
	}
}

// Lookup returns the evaluator of a validated rule from the key saved in it, or nil when
// the rule has no key or the key does not lead to its query, in which case the caller uses
// get. It compares raw, the query of the rule, with the text that the key was given for:
// so a rule whose query was changed after its validation, or whose key was copied or
// guessed wrong, never gets the evaluator of another query. The comparison is cheap
// when the texts share their bytes, which they do for the rules that were validated (index
// makes them share), as the runtime sees that the two strings are the same memory before it reads them.
func (c *Cache) Lookup(key uint64, raw string) *parser.Evaluator {
	if key == 0 {
		return nil
	}

	e, ok := loadPtr[keyedEvaluator](&c.byKey, key)
	if !ok || e.query != raw {
		return nil
	}

	return e.evaluator
}

// Reset drops every evaluator and key. The rule lists that were validated keep working: a key that
// no longer leads to an evaluator falls back to get, and the reference counts restart from zero. The
// cleanups of the rule lists retained before the reset are ignored (see epoch), so they cannot evict what
// the rule lists validated after it retain.
func (c *Cache) Reset() {
	c.refsMu.Lock()
	c.keysMu.Lock()
	c.epoch.Add(1)
	c.keysMu.Unlock()
	c.refsMu.Unlock()
	c.entries.Clear()
	c.byKey.Clear()
	c.refsMu.Lock()
	clear(c.refs)
	c.refsMu.Unlock()
	c.keysMu.Lock()
	clear(c.keyRefs)
	c.keysMu.Unlock()
}

// Len is the number of parsed queries that the cache holds. It counts the entries, so it is exact whatever runs beside
// it, and it takes time in proportion to their number: read it for a view of the cache, not on the evaluation path.
func (c *Cache) Len() int {
	count := 0

	c.entries.Range(func(any, any) bool {
		count++

		return true
	})

	return count
}

// Parsed is the number of queries that the cache parsed since it was created: a query that is read from the cache is
// not parsed again.
func (c *Cache) Parsed() uint64 { return c.parsed.Load() }

// loadPtr loads the value of key from m if it is a *T.
func loadPtr[T any](m *sync.Map, key any) (*T, bool) {
	v, ok := m.Load(key)
	if !ok {
		return nil, false
	}

	typed, ok := v.(*T)
	if !ok {
		return nil, false
	}

	return typed, true
}

// ptrOr is v as a *T, or fallback when it is not one.
func ptrOr[T any](v any, fallback *T) *T {
	typed, ok := v.(*T)
	if !ok {
		return fallback
	}

	return typed
}

// referenceEntry counts a reference to key and returns its entry if it is the key of the text
// raw, and returns nil otherwise.
func (c *Cache) referenceEntry(key uint64, raw string) *keyedEvaluator {
	if key == 0 {
		return nil
	}

	c.keysMu.Lock()
	defer c.keysMu.Unlock()

	entry, ok := loadPtr[keyedEvaluator](&c.byKey, key)
	if !ok || entry.query != raw {
		return nil
	}

	c.keyRefs[key]++

	return entry
}

// find counts a reference to the entry of the text raw, whose hash is hash, and returns its key
// and the entry. It returns a nil entry if there is none. The keys are probed as intern does.
func (c *Cache) find(hash uint64, raw string) (uint64, *keyedEvaluator) {
	c.keysMu.Lock()
	defer c.keysMu.Unlock()

	for key := hash; ; key++ {
		if key == 0 { // 0 is the key of rules that are not validated
			continue
		}

		entry, ok := loadPtr[keyedEvaluator](&c.byKey, key)
		if !ok {
			return 0, nil
		}

		if entry.query == raw {
			c.keyRefs[key]++

			return key, entry
		}
	}
}

// intern returns the key and the entry of the query text raw, whose hash is hash, and counts a
// reference to them. The key is the hash of raw, unless another text has it: the keys are then
// probed linearly until one is free or has the text raw. So a key never leads to the evaluator of
// another text. Texts are compared in full, once for each rule that is validated, never while
// comparing queries while evaluating. evaluator is stored when the key has no entry yet.
func (c *Cache) intern(
	raw string,
	hash uint64,
	evaluator *parser.Evaluator,
) (uint64, *keyedEvaluator) {
	c.keysMu.Lock()
	defer c.keysMu.Unlock()

	for key := hash; ; key++ {
		if key == 0 { // 0 is the key of rules that are not validated
			continue
		}

		entry, ok := loadPtr[keyedEvaluator](&c.byKey, key)
		if !ok {
			entry = &keyedEvaluator{query: raw, evaluator: evaluator}
			c.byKey.Store(key, entry)
			c.keyRefs[key]++

			return key, entry
		}

		if entry.query == raw {
			c.keyRefs[key]++

			return key, entry
		}
	}
}

// unindexAt releases the keys of a collected rule list that was indexed in epoch (it does nothing once the
// cache was reset). A rule that still has a key that was removed falls back to get, which is slower but
// returns the same evaluator.
func (c *Cache) unindexAt(epoch uint64, keys []uint64) {
	c.keysMu.Lock()
	defer c.keysMu.Unlock()

	if c.epoch.Load() != epoch {
		return
	}

	for _, key := range keys {
		c.keyRefs[key]--
		if c.keyRefs[key] <= 0 {
			delete(c.keyRefs, key)
			c.byKey.Delete(key)
		}
	}
}

// releaseAt releases the queries of a collected rule list that was retained in epoch (it does nothing once the
// cache was reset).
func (c *Cache) releaseAt(epoch uint64, queries []string) {
	c.refsMu.Lock()
	defer c.refsMu.Unlock()

	if c.epoch.Load() != epoch {
		return
	}

	for _, q := range queries {
		c.refs[q]--
		if c.refs[q] <= 0 {
			delete(c.refs, q)

			c.entries.Delete(q)
		}
	}
}
