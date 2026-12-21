package corehttp_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"hash"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	parityContexts = 150
	// parityPerContext is how many flags each context is asked for one by one, on OFREP and on the legacy route.
	parityPerContext = 6
	// parityEventSample is how many exporter events the golden file keeps in full.
	parityEventSample = 25
	// parityShapeBodies is how many of the first bodies of the number corpus (the shapes that are not a context) keep
	// their answers in full.
	parityShapeBodies = 7
	paritySegments    = "paritypeople"
	// parityNoKey stands for a context that carries no targeting key.
	parityNoKey    = `"-"`
	parityFlagsObj = "parity-flags"
)

// parityFlagsYAML is a flag for every way that the evaluation context is read: the queries of the engine on every
// type, JSONLogic, the segments, the bucketing key, and the dated strategies.
const parityFlagsYAML = `
q-tier:
  trackEvents: true
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {team: core}
q-num:
  variations: {hit: hit, miss: miss, other: other}
  targeting:
    - {name: five, query: 'n eq 5', variation: hit}
    - {name: frac, query: 'n gt 4.5 and n lt 6', variation: other}
  defaultRule: {name: default, variation: miss}
q-big:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: big, query: 'big eq 9007199254740993', variation: hit}
    - {name: huge, query: 'big gt 1000000000000', variation: hit}
  defaultRule: {name: default, variation: miss}
q-in:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: tiers, query: 'tier in ["vip", "gold", "5"]', variation: hit}
    - {name: ns, query: 'n in [1, 2, 5]', variation: hit}
  defaultRule: {name: default, variation: miss}
q-pr:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: present, query: 'opt pr', variation: hit}
  defaultRule: {name: default, variation: miss}
q-nest:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: nested, query: 'obj.k eq "v"', variation: hit}
    - {name: deeper, query: 'obj.a.b eq 1', variation: hit}
  defaultRule: {name: default, variation: miss}
q-key:
  trackEvents: true
  variations: {hit: hit, miss: miss, alt: alt}
  targeting:
    - {name: tk, query: 'targetingKey eq "u1"', variation: hit}
    - {name: k, query: 'key eq "u2"', variation: alt}
  defaultRule: {name: default, variation: miss}
q-anon:
  trackEvents: true
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: anon, query: 'anonymous eq true', variation: hit}
  defaultRule: {name: default, variation: miss}
q-bool:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: on, query: 'on eq true', variation: hit}
    - {name: empty, query: 's eq ""', variation: hit}
  defaultRule: {name: default, variation: miss}
q-str:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: str, query: 'tier co "ip" or tier sw "go"', variation: hit}
  defaultRule: {name: default, variation: miss}
jl-tier:
  variations: {on: true, off: false}
  targeting:
    - name: jl
      query: '{"or": [{"==": [{"var": "tier"}, "vip"]}, {"in": [{"var": "n"}, [1, 2, 5]]}]}'
      variation: on
  defaultRule: {name: default, variation: off}
jl-key:
  variations: {on: true, off: false}
  targeting:
    - {name: jlk, query: '{"in": [{"var": "targetingKey"}, ["u1", "u2"]]}', variation: on}
    - {name: jla, query: '{"==": [{"var": "anonymous"}, true]}', variation: on}
  defaultRule: {name: default, variation: off}
seg-key:
  variations: {on: true, off: false}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
seg-attr:
  variations: {on: true, off: false}
  targeting:
    - {name: tierseg, query: 'tier in segment("beta")', variation: on}
    - {name: teamseg, query: 'team in segment("beta") and n gt 1', variation: on}
  defaultRule: {name: default, variation: off}
seg-json:
  variations: {on: true, off: false}
  targeting:
    - {name: segj, query: '{"inSegment": [{"var": "targetingKey"}, "beta"]}', variation: on}
  defaultRule: {name: default, variation: off}
pct-key:
  trackEvents: true
  variations: {a: a, b: b}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
pct-attr:
  variations: {a: a, b: b, c: c}
  bucketingKey: team
  defaultRule: {name: default, percentage: {a: 34, b: 33, c: 33}}
pct-rule:
  variations: {a: a, b: b}
  bucketingKey: team
  targeting:
    - {name: vip, query: 'tier eq "vip"', percentage: {a: 30, b: 70}}
  defaultRule: {name: default, variation: a}
progressive-flag:
  variations: {a: a, b: b}
  bucketingKey: team
  defaultRule:
    name: default
    progressiveRollout:
      initial: {variation: a, date: 2025-06-14T00:00:00Z}
      end: {variation: b, date: 2025-06-16T00:00:00Z}
scheduled-flag:
  variations: {old: old, new: new}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: old}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-01T00:00:00Z
      defaultRule: {name: default, percentage: {old: 50, new: 50}}
    - date: 2030-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
experiment-flag:
  variations: {a: a, b: b}
  bucketingKey: team
  experimentation:
    start: 2025-06-01T00:00:00Z
    end: 2025-07-01T00:00:00Z
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
experiment-over-flag:
  variations: {a: a, b: b}
  experimentation:
    start: 2020-06-01T00:00:00Z
    end: 2020-07-01T00:00:00Z
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
static-flag:
  variations: {a: alpha, b: beta}
  defaultRule: {name: default, variation: a}
`

// parityEnrichment is merged into every context of the enriched rig: it wins over a request attribute of its name.
const parityEnrichment = "evaluation:\n  environment: prod\n" +
	"  contextEnrichment: {tier: gold, team: eu, n: 7, anonymous: true, enriched: 1.5}\n"

const parityBetaSegments = segHeaderYAML +
	"  - name: beta\n    members: [u1, u3, vip, gold, eu, alice, \"5\"]\n"

// parityValueTable is the JSON text of the values that a generated attribute takes, one line for each attribute (its
// name, then its values, split by a bar): every type of value that a client can send, the numbers that decode as an
// integer and the ones that do not, and the values of the reserved names. The values are not string literals of
// their own, so that they do not count as repeated literals of the package.
const parityValueTable = `
tier|"vip"|"gold"|"basic"|""|5|5.0|null|true|["vip"]|{"k":"vip"}|"VIP"|"vıp"
n|5|5.0|5.5|4.5|1|2|0|-0|-5|1e3|5e0|9007199254740993|1e30|"5"|null|true|5.000000000000001
big|9007199254740993|9007199254740992|9007199254740994|1e15|1e16|12345678901234567890|3.5
opt|null|""|0|false|"x"|[]|{}
obj|{"k":"v"}|{"k":"w"}|{"a":{"b":1}}|{"a":{"b":1.0}}|{"a":"b"}|[1,2]|"v"|null|{}
team|"eu"|"us"|"a"|""|7|7.5|true|null|["eu"]|"\u65e5\u672c"|"u1"
anonymous|true|false|"true"|1|null|"yes"
on|true|false|"true"|1|null
s|""|"x"|null
\u65e5\u672c|"x"|"y"|1
ключ|"v"|null|""
key|"u2"|"u1"|5|null|""|{"a":1}
enrich|"x"
semaphore|{"currentDateTime":"2025-06-15T12:00:00Z"}
|{"currentDateTime":"2020-01-01T00:00:00Z"}
|{"currentDateTime":"2031-01-01T00:00:00Z"}
|{"currentDateTime":"not a date"}
|{"flagList":["q-tier","q-key","static-flag","nope"]}
|{"flagList":[]}
|{"flagList":["pct-key"],"exporterMetadata":{"a":"b","n":1}}|"text"|null
gofeatureflag|{"currentDateTime":"2031-01-01T00:00:00Z"}
|{"flagList":["q-num","q-in"]}
|{"flagList":["q-tier"]}
|{"exporterMetadata":{"legacy":true}}
Tier|"vip"
`

// parityNumberFlagsYAML reads the numbers of a context in every way: the comparisons of the engine, the same in
// JSONLogic, a nested path, the reserved names, and a numeric bucketing key.
const parityNumberFlagsYAML = `
n-eq:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: eq, query: 'n eq 5', variation: hit}
    - {name: eqk, query: 'n eq 1000', variation: hit}
  defaultRule: {name: default, variation: miss}
n-lt:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: lt, query: 'n lt 6', variation: hit}
  defaultRule: {name: default, variation: miss}
n-gt:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: gt, query: 'n gt 4.5', variation: hit}
  defaultRule: {name: default, variation: miss}
n-in:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: in, query: 'n in [1, 5, 1000]', variation: hit}
  defaultRule: {name: default, variation: miss}
n-str:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: str, query: 'n eq "5"', variation: hit}
  defaultRule: {name: default, variation: miss}
n-big:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: big, query: 'n eq 9007199254740993', variation: hit}
    - {name: huge, query: 'n gt 9007199254740995', variation: hit}
  defaultRule: {name: default, variation: miss}
j-eq:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: eq, query: '{"==": [{"var": "n"}, 5]}', variation: hit}
    - {name: eqk, query: '{"==": [{"var": "n"}, 1000]}', variation: hit}
  defaultRule: {name: default, variation: miss}
j-lt:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: lt, query: '{"<": [{"var": "n"}, 6]}', variation: hit}
    - {name: gt, query: '{">": [{"var": "n"}, 4.5]}', variation: hit}
  defaultRule: {name: default, variation: miss}
j-in:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: in, query: '{"in": [{"var": "n"}, [1, 5, 1000]]}', variation: hit}
    - {name: nested, query: '{"==": [{"var": "obj.a.b"}, 1]}', variation: hit}
  defaultRule: {name: default, variation: miss}
n-nest:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: plan, query: 'obj.plan eq "pro"', variation: hit}
    - {name: deep, query: 'obj.a.b eq 1', variation: hit}
    - {name: arr, query: 'tags co "x"', variation: hit}
  defaultRule: {name: default, variation: miss}
n-key:
  variations: {hit: hit, miss: miss, alt: alt}
  targeting:
    - {name: k, query: 'key eq "u1"', variation: hit}
    - {name: tk, query: 'targetingKey eq "x"', variation: alt}
    - {name: anon, query: 'anonymous eq true', variation: alt}
    - {name: gff, query: 'gofeatureflag pr', variation: alt}
  defaultRule: {name: default, variation: miss}
n-bucket:
  trackEvents: true
  variations: {a: a, b: b}
  bucketingKey: n
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
n-bucket-big:
  trackEvents: true
  variations: {a: a, b: b}
  bucketingKey: big
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
`

// parityAttr is one attribute of a request context: a name and the JSON text of its value.
type parityAttr struct{ name, raw string }

// parityCase is one generated request context.
type parityCase struct {
	// key is the JSON text of the targeting key, "" when it is not sent.
	key string
	// name is the targeting key as the legacy request carries it (a string, empty when the key is not one).
	name string
	// attrs are the attributes in the order that they are sent, duplicates included.
	attrs []parityAttr
}

// parityRecord is one answer kept in full in the golden file.
type parityRecord struct {
	ETag        string `json:"etag,omitzero"`
	ContentType string `json:"contentType"`
	Body        string `json:"body"`
	Status      int    `json:"status"`
}

// parityGolden is the golden file: every answer of a context is in the digest of the context, and one answer of
// each kind (route, flag, status, reason) is kept in full to read.
type parityGolden struct {
	Contexts map[string]string       `json:"contexts"`
	Bodies   map[string]parityRecord `json:"bodies"`
	Events   parityEventsGolden      `json:"events"`
}

// parityEventsGolden is the digest of the events that the exporters were given, and the first of them.
type parityEventsGolden struct {
	SHA256 string   `json:"sha256"`
	First  []string `json:"first"`
	Count  int      `json:"count"`
}

// parityLog collects the answers of a run into a parityGolden.
type parityLog struct {
	t       testing.TB
	digests map[string]hash.Hash
	seen    map[string]bool
	answers map[string][]string
	golden  parityGolden
}

// parityEvents collects the feature events that the exporters of the rig are given.
type parityEvents struct {
	done chan struct{}
	list []string
	mu   sync.Mutex
}

// parityValues are the values by attribute name.
func parityValues() map[string][]string {
	values := map[string][]string{}

	for line := range strings.SplitSeq(strings.ReplaceAll(strings.TrimSpace(parityValueTable), "\n|", "|"), "\n") {
		fields := strings.Split(line, "|")

		name, err := strconv.Unquote(`"` + fields[0] + `"`)
		if err != nil {
			name = fields[0]
		}

		values[name] = fields[1:]
	}

	return values
}

// parityKeys are the values of the targeting key (its JSON text); "-" is an absent key.
func parityKeys() []string {
	return strings.Split(
		`"u1"|"u2"|"u3"|"vip"|"alice"|"user-%d"|""|"-"|5|null|true|{"a":1}|"\u65e5\u672c"|"u1"|"u2"`, "|")
}

func generateParityCases(seed uint64) []parityCase {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	pool, keys := parityValues(), parityKeys()
	names := make([]string, 0, len(pool))

	for name := range pool {
		names = append(names, name)
	}

	slices.Sort(names)

	cases := make([]parityCase, 0, parityContexts)

	for i := range parityContexts {
		var current parityCase

		count := rng.IntN(len(names)/2 + 1)
		if i%25 == 0 {
			count = 0
		}

		for range count {
			name := names[rng.IntN(len(names))]
			values := pool[name]
			current.attrs = append(current.attrs, parityAttr{name: name, raw: values[rng.IntN(len(values))]})
		}

		// a fifth of the contexts send an attribute twice, and one sends the reserved names of the engine
		if i%5 == 0 && len(current.attrs) > 0 {
			dup := current.attrs[rng.IntN(len(current.attrs))]
			current.attrs = append(current.attrs, parityAttr{name: dup.name, raw: pool[dup.name][0]})
		}

		if i%11 == 0 {
			shadow := strings.Split(`targetingKey|"shadow"|key|"u1"`, "|")
			current.attrs = append(current.attrs,
				parityAttr{name: shadow[0], raw: shadow[1]}, parityAttr{name: shadow[2], raw: shadow[3]})
		}

		key := strings.Replace(keys[rng.IntN(len(keys))], "%d", strconv.Itoa(i), 1)
		if key != parityNoKey {
			current.key = key
		}

		if strings.HasPrefix(key, `"`) && key != parityNoKey {
			//nolint:errcheck // test helper parses controlled fixture input
			current.name, _ = strconv.Unquote(key)
		}

		cases = append(cases, current)
	}

	return cases
}

func (c parityCase) fields() []string {
	fields := make([]string, 0, len(c.attrs)+1)
	if c.key != "" {
		fields = append(fields, `"targetingKey":`+c.key)
	}

	for _, attr := range c.attrs {
		fields = append(fields, strconv.Quote(attr.name)+":"+attr.raw)
	}

	return fields
}

// ofrep is the body of the OFREP requests.
func (c parityCase) ofrep() string { return `{"context":{` + strings.Join(c.fields(), ",") + `}}` }

// v1 is the body of the legacy evaluation requests.
func (c parityCase) v1() string {
	custom := make([]string, 0, len(c.attrs))
	for _, attr := range c.attrs {
		custom = append(custom, strconv.Quote(attr.name)+":"+attr.raw)
	}

	return `{"evaluationContext":{"key":` + strconv.Quote(c.name) + `,"custom":{` + strings.Join(custom, ",") +
		`}},"defaultValue":false}`
}

func newParityLog(tb testing.TB) *parityLog {
	tb.Helper()

	return &parityLog{
		t:       tb,
		digests: map[string]hash.Hash{}, seen: map[string]bool{}, answers: map[string][]string{},
		golden: parityGolden{
			Contexts: map[string]string{}, Bodies: map[string]parityRecord{}, Events: parityEventsGolden{},
		},
	}
}

// add records an answer of the context named group under label. full keeps the answer in full the first time that its
// kind (label without the context, status and reason) is seen; the digest of the context covers every answer.
func (l *parityLog) add(group, label, kind string, rec *httptest.ResponseRecorder, err error, full bool) {
	// The JSON library words one error text at random for each process: normalise before the text is recorded and
	// hashed, with the rule that fixture.Assert applies to the final output.
	body := fixture.Normalize(rec.Body.String())
	if err != nil {
		body += fixture.Normalize(" | error: " + err.Error())
	}

	answer := parityRecord{
		ETag: rec.Header().Get("ETag"), ContentType: rec.Header().Get(contentType), Body: body, Status: rec.Code,
	}

	digest, ok := l.digests[group]
	if !ok {
		digest = sha256.New()
		l.digests[group] = digest
	}

	l.answers[group] = append(
		l.answers[group],
		fmt.Sprintf("%s: status %d, etag %q: %s", label, rec.Code, answer.ETag, body),
	)

	text, marshalErr := json.Marshal(answer, jsonkit.Wire())
	require.NoError(l.t, marshalErr)

	_, _ = digest.Write(append([]byte(label+"\n"), text...))

	reason := regexp.MustCompile(`"(?:errorCode|reason)":"[A-Z_]*"`).FindString(body)
	class := fmt.Sprintf("%s %d %s", kind, rec.Code, reason)

	if full || rec.Code != http.StatusOK {
		if !l.seen[class] {
			l.seen[class] = true
			l.golden.Bodies[group+" "+label] = answer
		}
	}
}

// finish returns the golden file of the answers and the events.
func (l *parityLog) finish(events []string) []byte {
	for group, digest := range l.digests {
		l.golden.Contexts[group] = hex.EncodeToString(digest.Sum(nil))
	}

	sum := sha256.Sum256([]byte(strings.Join(events, "\n")))
	l.golden.Events = parityEventsGolden{
		SHA256: hex.EncodeToString(sum[:]), First: events[:min(len(events), parityEventSample)], Count: len(events),
	}

	raw, err := json.Marshal(l.golden, jsonkit.Indented("  "))
	require.NoError(l.t, err)

	return append(raw, '\n')
}

// check compares the answers of the run with the golden file name and, for the first context whose digest differs,
// logs every answer of this run and the answers that the golden file keeps in full, so that a mismatch names the
// context, the route and the flag that differ and not only a digest. It compares nothing when the fixtures are being
// rewritten.
//
// The golden files are recorded from the code of origin/main, never from the head of a branch: make a scratch
// worktree of origin/main, copy this file and the fixture helper into it, run
// UPDATE_FIXTURES=1 go test -run TestContextParity ./internal/relay/corehttp/ there, and copy the fixtures back.
func (l *parityLog) check(t *testing.T, name string, events []string) {
	t.Helper()

	got := l.finish(events)

	if os.Getenv(fixture.UpdateEnv) == "" {
		want := fixture.JSON[parityGolden](t, fixturesFS, name)

		for _, group := range slices.Sorted(maps.Keys(l.golden.Contexts)) {
			if want.Contexts[group] == l.golden.Contexts[group] {
				continue
			}

			assert.Fail(t, "the parity corpus differs from the golden file",
				"the first context that differs from %s is %s; answers of this run:\n%s",
				name, group, strings.Join(l.answers[group], "\n"))

			for key, rec := range want.Bodies {
				if strings.HasPrefix(key, group+" ") {
					assert.Fail(t, "golden answer", "%q: status %d, etag %q: %s", key, rec.Status, rec.ETag, rec.Body)
				}
			}

			break
		}
	}

	fixture.Assert(t, fixturesFS, name, got)
}

func startParityEvents(rig *v2) *parityEvents {
	collector := &parityEvents{done: make(chan struct{}), list: nil, mu: sync.Mutex{}}

	go func() {
		defer close(collector.done)

		for event := range rig.events.got {
			event.CreationDate = 0

			text, err := json.Marshal(event, jsonkit.Wire())
			if err != nil {
				text = []byte("marshal error: " + err.Error())
			}

			collector.mu.Lock()
			collector.list = append(collector.list, string(text))
			collector.mu.Unlock()
		}
	}()

	return collector
}

// finish stops the exporters of the rig and returns the events in a fixed order.
func (e *parityEvents) finish(t *testing.T, rig *v2) []string {
	t.Helper()

	require.NoError(t, rig.core.Shutdown(t.Context()))
	close(rig.events.got)
	<-e.done

	e.mu.Lock()
	defer e.mu.Unlock()

	slices.Sort(e.list)

	return e.list
}

func newParityRig(tb testing.TB, flagsYAML, extra string) *v2 {
	tb.Helper()

	rig := newV2With(tb, &v2Options{flags: flagsYAML, extra: extra})
	rig.segments = map[string][]byte{paritySegments: []byte(parityBetaSegments)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{paritySegments},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(tb)
	rig.poll(tb)

	return rig
}

// The answers of the evaluation endpoints for a context are the same whatever the code does with the context between
// the request and the rules: variation, value, reason, error code, metadata and the events of the exporters, for the
// contexts of every shape (types, big numbers, nulls, nested objects, reserved names, duplicates, a missing or
// non-string targeting key, the dates and the flag list of the reserved attribute), with and without the enrichment of
// the flag set. The golden files were recorded with the code before the context was shared between the request and
// the rules.
func TestContextParity_SameAnswersAsMain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  string
		extra string
	}{
		{name: "plain", want: "parity_plain.json", extra: ""},
		{name: "enriched", want: "parity_enriched.json", extra: parityEnrichment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newParityRig(t, parityFlagsYAML, tt.extra)
			collector := startParityEvents(rig)
			ends := newEndpoints(corehttp.NewAdapter(rig.source))
			flags := flagNames(parityFlagsYAML)
			cases := generateParityCases(20261205)

			log := newParityLog(t)

			for i, current := range cases {
				group := fmt.Sprintf("[%03d]", i)

				rec := httptest.NewRecorder()
				ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, current.ofrep()))
				log.add(group, "ofrep bulk", "ofrep bulk", rec, nil, false)

				rec = httptest.NewRecorder()
				err := ends.all.Handler(rec, postBody(t, pathAllFlags, current.v1()))
				log.add(group, "v1 all", "v1 all", rec, err, false)

				for j := range parityPerContext {
					flag := flags[(i*parityPerContext+j)%len(flags)]

					req := postBody(t, pathOFREPOne+flag, current.ofrep())
					req.SetPathValue("flagKey", flag)

					rec = httptest.NewRecorder()
					err = ends.one.Evaluate(rec, req)
					log.add(group, "ofrep "+flag, "ofrep "+flag, rec, err, true)

					req = postBody(t, fmt.Sprintf(pathEval, flag), current.v1())
					req.SetPathValue("flagKey", flag)

					rec = httptest.NewRecorder()
					err = ends.eval.Handler(rec, req)
					log.add(group, "v1 "+flag, "v1 "+flag, rec, err, true)
				}
			}

			require.Len(t, log.digests, len(cases))

			log.check(t, "parity/"+tt.want, collector.finish(t, rig))
		})
	}
}

// The context of a request is only read by the evaluation of a flag: the answer of a flag in a bulk request is the
// answer of the single request for it, whatever the other flags of the request did before it, for 50 flags of the
// request in a row and for the same context asked again.
func TestContextParity_BulkEqualsSingles(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, parityFlagsYAML, "")
	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	flags := flagNames(parityFlagsYAML)

	// 50 flags: the flag set's own, then more of the same
	list := make([]string, 0, 50)
	for i := range 50 {
		list = append(list, flags[i%len(flags)])
	}

	list = slices.Compact(slices.Sorted(slices.Values(list)))

	tests := []struct {
		name string
		body string
	}{
		{
			name: "mixed",
			body: `{"tier":"vip","n":5,"team":"eu","big":9007199254740993,"obj":{"k":"v"},"anonymous":true}`,
		},
		{name: "floats", body: `{"tier":"gold","n":5.5,"team":7.5,"opt":null,"key":"u2"}`},
		{name: "no attributes", body: `{}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			withKey := `{"context":{"targetingKey":"u1",` + strings.TrimPrefix(tt.body, "{")
			if tt.name == "no attributes" {
				withKey = `{"context":{"targetingKey":"u1"}}`
			} else {
				withKey += `}`
			}

			for round := range 2 {
				rec := httptest.NewRecorder()
				ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, withKey))
				require.Equal(t, http.StatusOK, rec.Code, "round %d", round)

				var bulk struct {
					Flags []struct {
						Value  any    `json:"value"`
						Key    string `json:"key"`
						Reason string `json:"reason"`
					} `json:"flags"`
				}

				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &bulk, jsonkit.Lenient()))
				require.GreaterOrEqual(t, len(bulk.Flags), len(list)-1)

				for _, item := range bulk.Flags {
					req := postBody(t, pathOFREPOne+item.Key, withKey)
					req.SetPathValue("flagKey", item.Key)

					one := httptest.NewRecorder()
					require.NoError(t, ends.one.Evaluate(one, req))

					var single struct {
						Value  any    `json:"value"`
						Reason string `json:"reason"`
					}

					require.NoError(t, json.Unmarshal(one.Body.Bytes(), &single, jsonkit.Lenient()))
					assert.Equal(t, single.Value, item.Value, "%s value", item.Key)
					assert.Equal(t, single.Reason, item.Reason, "%s reason", item.Key)
				}
			}
		})
	}
}

// Requests that carry the same context and run at once get the answers of a request that runs alone, and the exporters
// get one identical event for each evaluation of a tracked flag, while they read the events (the event of a flag keeps
// the exporter metadata of the context and outlives the request): with -race, a write to the context that other flags
// of the request read, or to the metadata that an event holds, fails the test.
func TestContextParity_ConcurrentRequests(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, parityFlagsYAML, "")
	collector := startParityEvents(rig)
	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	body := `{"context":{"targetingKey":"u1","tier":"vip","n":5,"big":9007199254740993,"team":"eu","obj":{"k":"v"},` +
		`"semaphore":{"exporterMetadata":{"run":"a","count":1}}}}`

	ask := func() string {
		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, body))

		single := httptest.NewRecorder()
		req := postBody(t, pathOFREPOne+"q-tier", body)
		req.SetPathValue("flagKey", "q-tier")
		//nolint:errcheck // error ignored; test checks state, report, or logs
		_ = ends.one.Evaluate(single, req)

		return rec.Body.String() + "|" + single.Body.String()
	}

	want := ask()

	const (
		workers  = 8
		requests = 10
	)

	var group sync.WaitGroup

	for range workers {
		group.Go(func() {
			for range requests {
				assert.Equal(t, want, ask())
			}
		})
	}

	group.Wait()

	counts := map[string]int{}
	for _, event := range collector.finish(t, rig) {
		counts[event]++
	}

	require.NotEmpty(t, counts)

	for event, count := range counts {
		assert.Equal(t, workers*requests+1, count, event)
	}
}

// parityNumberBodies are request bodies of the shapes that the generated corpus does not reach: a context that is
// not an object, and the spellings of one number in the attribute that the rules compare.
func parityNumberBodies() []string {
	bodies := strings.Split(`{"context":null}|{}|{"context":"x"}|{"context":[]}|{"context":{}}|[]|null`, "|")

	numbers := `5|5.0|5e0|5E0|0.5e1|1000|1e3|1.0e3|1000.0|1|1.0|0|-0|-0.0|5.5|4.5|6|6.0|5.999999999999999` +
		`|5.0000000000000001|9007199254740992|9007199254740993|9007199254740994|1e15|1e16|1e30|1e300|1e308|-1e308|1e400` +
		`|-5|"5"|"5.0"|"1e3"|null|true|[5]|{"v":5}`

	for raw := range strings.SplitSeq(numbers, "|") {
		bodies = append(bodies,
			`{"context":{"targetingKey":"u1","n":`+raw+`,"big":`+raw+`,"obj":{"plan":"pro","a":{"b":`+raw+`}},`+
				`"tags":["x",`+raw+`]}}`,
			`{"context":{"n":`+raw+`}}`)
	}

	for raw := range strings.SplitSeq(`"u1"|"x"|5|5.0|null|true|{"a":1}|""`, "|") {
		bodies = append(bodies,
			`{"context":{"targetingKey":"u9","key":`+raw+`,"anonymous":`+raw+`,"gofeatureflag":`+raw+`}}`,
			`{"context":{"key":`+raw+`,"targetingKey":`+raw+`,"n":5}}`,
			`{"context":{"targetingKey":"x","anonymous":`+raw+`,"semaphore":`+raw+`,"obj":`+raw+`}}`)
	}

	return bodies
}

// v1Of is the legacy request of an OFREP body: its context object as the custom attributes (none for an
// object that has no context).
func v1Of(t *testing.T, body string) string {
	t.Helper()

	var parsed struct {
		Context map[string]jsontext.Value `json:"context"`
	}

	err := json.Unmarshal([]byte(body), &parsed, jsonkit.Lenient())
	if err != nil {
		return `{"evaluationContext":{"key":"u1","custom":` + body + `},"defaultValue":false}`
	}

	custom := make([]string, 0, len(parsed.Context))
	for name, raw := range parsed.Context {
		custom = append(custom, strconv.Quote(name)+":"+string(raw))
	}

	slices.Sort(custom)

	return `{"evaluationContext":{"key":"u1","custom":{` + strings.Join(custom, ",") + `}},"defaultValue":false}`
}

// The numbers of a context mean the same to every rule, the bucketing and the events whatever their spelling (5, 5.0,
// 5e0, 1e3 and 1000, a fraction, a negative zero, more than 2^53, an exponent too large for a float, a number as a
// string), a nested value and a reserved name of any type are read as before, and a context that is null or absent is
// refused with the same answer. The answers, the ETags of the bulk requests and the events were recorded with the
// code before the context was shared.
func TestContextParity_NumbersAndShapes(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, parityNumberFlagsYAML, "")
	collector := startParityEvents(rig)
	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	flags := flagNames(parityNumberFlagsYAML)
	log := newParityLog(t)

	for i, body := range parityNumberBodies() {
		group := fmt.Sprintf("[%03d] %s", i, body)

		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, body))
		log.add(group, "ofrep bulk", "ofrep bulk", rec, nil, i < parityShapeBodies)

		rec = httptest.NewRecorder()
		err := ends.all.Handler(rec, postBody(t, pathAllFlags, v1Of(t, body)))
		log.add(group, "v1 all", "v1 all", rec, err, false)

		for _, flag := range flags {
			req := postBody(t, pathOFREPOne+flag, body)
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err = ends.one.Evaluate(rec, req)
			log.add(group, "ofrep "+flag, "ofrep "+flag, rec, err, i < parityShapeBodies)

			req = postBody(t, fmt.Sprintf(pathEval, flag), v1Of(t, body))
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err = ends.eval.Handler(rec, req)
			log.add(group, "v1 "+flag, "v1 "+flag, rec, err, false)
		}
	}

	log.check(t, "parity/parity_numbers.json", collector.finish(t, rig))
}

// The same context sent as 1 and as 1.0 gets the same ETag from the bulk endpoint, and the second request that
// carries the tag of the first is answered with 304.
func TestContextParity_NumberSpellingsShareETag(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, parityNumberFlagsYAML, "")
	ends := newEndpoints(corehttp.NewAdapter(rig.source))

	tests := []struct{ name, first, second string }{
		{name: "one and one point zero", first: `1`, second: `1.0`},
		{name: "thousand", first: `1000`, second: `1e3`},
		{name: "zero", first: `0`, second: `0.0`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, `{"context":{"targetingKey":"u1","n":`+tt.first+`}}`))
			require.Equal(t, http.StatusOK, rec.Code)

			tag := rec.Header().Get("ETag")
			require.NotEmpty(t, tag)

			req := postBody(t, pathOFREPBulk, `{"context":{"targetingKey":"u1","n":`+tt.second+`}}`)
			req.Header.Set("If-None-Match", tag)

			again := httptest.NewRecorder()
			ends.bulk.ServeHTTP(again, req)
			assert.Equal(t, http.StatusNotModified, again.Code)
			assert.Equal(t, tag, again.Header().Get("ETag"))
		})
	}
}
