package relayapp_test

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// wireFlags is a flag file whose encodings carry what differs between JSON implementations by default: nil and empty
// lists and maps, HTML characters, line separators, big and fractional numbers, null, empty strings behind pointers,
// and keys that sort in several ways.
const wireFlags = `
bool-flag:
  variations:
    "on": true
    "off": false
  targeting:
    - name: rule<1>&
      query: key eq "a&b<c>"
      variation: "on"
  defaultRule:
    variation: "off"
  trackEvents: true
  metadata:
    zeta: 1
    alpha: "<b>&amp;"
    mid:
      - 3
      - ["x", null]
    empty: {}
    none: []
    flt: 1.50
    big: 12345678901234567890
obj-flag:
  variations:
    a:
      list: []
      nothing: null
      html: "<script>alert('x')&</script>"
      sep: "line\u2028para\u2029"
      num: 1e21
      small: 0.000001
      zero: 0
      text: ""
    b:
      arr: [1, 2.5, "three", true, null]
    c:
      plain: "x"
  defaultRule:
    variation: a
str-flag:
  variations:
    html: "<a href=\"x\">&</a>"
    uni: "caf\u00e9 \U0001F600"
  defaultRule:
    percentage:
      html: 40
      uni: 60
  bucketingKey: team
empty-lists-flag:
  variations:
    v: 1
    w: 2
  targeting: []
  defaultRule:
    variation: v
  metadata: {}
  version: ""
  disable: false
  trackEvents: false
disabled-flag:
  variations:
    v: 1
  defaultRule:
    variation: v
  disable: true
scheduled-flag:
  variations:
    "on": true
    "off": false
  defaultRule:
    variation: "off"
  scheduledRollout:
    - date: 2022-08-01T00:00:00.1+02:00
      targeting:
        - name: base
          query: beta eq "true"
          percentage:
            "on": 100
            "off": 0
          disable: false
    - date: 2022-09-01T00:00:00Z
      defaultRule:
        variation: "on"
progressive-flag:
  variations:
    "on": true
    "off": false
  defaultRule:
    name: ramp
    progressiveRollout:
      initial:
        variation: "off"
        percentage: 0
        date: 2022-01-01T00:00:00Z
      end:
        variation: "on"
        percentage: 100
        date: 2022-02-01T00:00:00Z
`

const (
	extJSON        = "json"
	pathBulk       = "/ofrep/v1/evaluate/flags"
	pathAllFlags   = "/v1/allflags"
	pathChange     = "/v1/flag/change"
	pathConfig     = "/v1/flag/configuration"
	pathCollector  = "/v1/data/collector"
	pathValidate   = "/admin/v1/flags/validate"
	pathEvalObject = "/v1/feature/obj-flag/eval"
	etagHeader     = "If-None-Match"
)

// wireRequest is one request of the wire golden test.
type wireRequest struct {
	headers http.Header
	name    string
	method  string
	path    string
	body    string
	ops     bool
}

// numberLiteral is a number as a flag file spells it.
type numberLiteral struct {
	name string
	text string
	// noTOML marks a spelling that TOML cannot hold, and the relay refuses the others it can not type (an integer
	// beyond int64): those are pinned through the validate endpoint only.
	noTOML bool
}

func wireGet(name, path string, hdr http.Header, ops bool) wireRequest {
	return wireRequest{name: name, method: http.MethodGet, path: path, headers: hdr, ops: ops}
}

func wirePost(name, path, body string, hdr http.Header, ops bool) wireRequest {
	return wireRequest{name: name, method: http.MethodPost, path: path, body: body, headers: hdr, ops: ops}
}

func wireRequests() []wireRequest {
	keyed := func(extra ...string) http.Header {
		h := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}
		for i := 0; i+1 < len(extra); i += 2 {
			h.Set(extra[i], extra[i+1])
		}

		return h
	}
	admin := http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}}
	ctx := `{"context":{"targetingKey":"u1","team":"t","beta":"true","k":"a&b<c>"}}`
	collectorEvents := `{"meta":{"app":"x"},"events":[` +
		`{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"bool-flag",` +
		`"variation":"on","value":true,"default":false},` +
		`{"kind":"tracking","contextKind":"user","userKey":"u","creationDate":2,"key":"bool-flag",` +
		`"evaluationContext":{"k":"<>"},"trackingEventDetails":{"a":1}}]}`
	collectorCase := `{"Meta":{"app":"x"},"Events":[{"Kind":"feature","ContextKind":"user","UserKey":"u",` +
		`"CreationDate":1,"Key":"bool-flag","Variation":"on","Value":true,"Default":false}]}`
	badKey := http.Header{
		headerAPIKey:      {testsecret.Decode("MzMzMzMzMzMtMzMzMy00MzMzLTgzMzMtMzMzMzMzMzMzMzMz")},
		headerContentType: {mimeJSON},
	}

	return []wireRequest{
		wirePost("ofrep_bulk", pathBulk, ctx, keyed(), false),
		wirePost("ofrep_bulk_scoped", pathBulk, `{"context":{"key":"a&b<c>"}}`, keyed(), false),
		wirePost("ofrep_bulk_not_modified", pathBulk, ctx, keyed(etagHeader, "{etag:ofrep_bulk}"), false),
		wirePost("ofrep_bulk_bad_body", pathBulk, `{`, keyed(), false),
		wirePost("ofrep_missing_flag", pathBulk+"/nope", ctx, keyed(), false),
		wirePost("ofrep_no_context", pathBulk+"/bool-flag", `{}`, keyed(), false),
		wirePost("ofrep_bad_key", pathBulk+"/bool-flag", ctx, badKey, false),
		wirePost(
			"all_flags",
			pathAllFlags,
			`{"evaluationContext":{"key":"u1","team":"t","beta":"true"}}`,
			keyed(),
			false,
		),
		wireGet("flag_change", pathChange, keyed(), false),
		wireGet("flag_change_etag", pathChange, keyed(etagHeader, "{etag:flag_change}"), false),
		wirePost("flag_configuration_all", pathConfig, `{}`, keyed(), false),
		wirePost("flag_configuration_some", pathConfig, `{"flags":["bool-flag","nope","obj-flag"]}`, keyed(), false),
		wirePost("flag_configuration_bad", pathConfig, `{"flags":3}`, keyed(), false),
		wirePost("collector_ok", pathCollector, collectorEvents, keyed(), false),
		wirePost("collector_bad", pathCollector, `{"events":[{"kind":"feature","creationDate":"x"}]}`, keyed(), false),
		wirePost("collector_wrong_case", pathCollector, collectorCase, keyed(), false),
		wirePost("collector_duplicate_keys", pathCollector,
			`{"meta":{"app":"x"},"meta":{"app":"y"},"events":[]}`, keyed(), false),
		wirePost(
			"collector_invalid_utf8",
			pathCollector,
			"{\"meta\":{\"app\":\"x\xff\"},\"events\":[]}",
			keyed(),
			false,
		),
		wirePost("collector_unknown_fields", pathCollector,
			`{"meta":{"app":"x"},"events":[],"extra":1}`, keyed(), false),
		wirePost("collector_events_null", pathCollector, `{"meta":null,"events":null}`, keyed(), false),
		wirePost("feature_eval", pathEvalObject,
			`{"evaluationContext":{"key":"u1"},"defaultValue":{"d":[]}}`, keyed(), false),
		wirePost("feature_eval_str", "/v1/feature/str-flag/eval",
			`{"evaluationContext":{"key":"u1","team":"<t>"},"defaultValue":"x"}`, keyed(), false),
		wirePost("feature_eval_wrong_case", pathEvalObject,
			`{"EvaluationContext":{"Key":"u1"},"DefaultValue":1}`, keyed(), false),
		wirePost("feature_eval_unknown_flag", "/v1/feature/nope/eval",
			`{"evaluationContext":{"key":"u1"},"defaultValue":1}`, keyed(), false),
		wirePost("feature_eval_bad_body", pathEvalObject, `[1`, keyed(), false),
		wireGet("info", "/info", http.Header{headerAccept: {mimeJSON}}, true),
		wireGet("manifest", "/openfeature/v0/manifest", keyed(), true),
		wirePost(
			"validate_ok",
			pathValidate,
			`{"f":{"variations":{"v":1},"defaultRule":{"variation":"v"}}}`,
			admin,
			true,
		),
		wirePost(
			"validate_bad",
			pathValidate,
			`{"f":{"variations":{"v":1},"defaultRule":{"variation":"x"}}}`,
			admin,
			true,
		),
		wirePost("validate_wrong_case", pathValidate,
			`{"f":{"Variations":{"v":1},"DefaultRule":{"Variation":"v"}}}`, admin, true),
		wirePost("validate_duplicate_keys", pathValidate,
			`{"f":{"variations":{"v":1},"variations":{"w":2},"defaultRule":{"variation":"w"}}}`, admin, true),
		wirePost("validate_unknown_field", pathValidate,
			`{"f":{"variations":{"v":1},"defaultRule":{"variation":"v"},"bogus":true}}`, admin, true),
		wirePost("validate_invalid_utf8", pathValidate,
			"{\"f\":{\"variations\":{\"v\":\"a\xff\"},\"defaultRule\":{\"variation\":\"v\"}}}", admin, true),
		wirePost("validate_numbers", pathValidate,
			`{"f":{"variations":{"v":12345678901234567890,"w":1e400},"defaultRule":{"variation":"v"}}}`, admin, true),
		wireGet("readyz", "/readyz", nil, true),
		wireGet("not_found", "/no/such/path", nil, false),
	}
}

// wireTime matches the wall-clock timestamps of /info, which no test can pin.
func wireTime() *regexp.Regexp {
	return regexp.MustCompile(`"20\d\d-\d\d-\d\dT[0-9:.]+(?:Z|[+-]\d\d:\d\d)"`)
}

// wireHeaders are the headers of an answer that the golden keeps.
func wireHeaders() []string {
	return []string{"Content-Type", "Etag", "Cache-Control"}
}

func wireSend(t *testing.T, rig *relayRig, req *wireRequest, etags map[string]string) string {
	t.Helper()

	base := rig.url
	if req.ops {
		base = rig.opsURL
	}

	body := req.body
	headers := req.headers.Clone()

	for key, vals := range headers {
		for i, val := range vals {
			if name, ok := strings.CutPrefix(strings.TrimSuffix(val, "}"), "{etag:"); ok {
				headers[key][i] = etags[name]
			}
		}
	}

	httpReq, err := http.NewRequestWithContext(t.Context(), req.method, base+req.path, strings.NewReader(body))
	require.NoError(t, err)

	maps.Copy(httpReq.Header, headers)

	resp, err := testclient.New(t).Do(httpReq)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	etags[req.name] = resp.Header.Get("ETag")

	var out strings.Builder

	fmt.Fprintf(&out, "%s %s\nbody sent: %q\n", req.method, req.path, body)
	fmt.Fprintf(&out, "status: %d\n", resp.StatusCode)

	for _, name := range wireHeaders() {
		fmt.Fprintf(&out, "%s: %s\n", name, resp.Header.Get(name))
	}

	_, _ = out.WriteString("\n")
	_, _ = out.Write(data)

	text := wireTime().ReplaceAllString(out.String(), "<time>")
	if req.path == "/info" {
		text = wirePassCounters(t, text)
	}

	return text
}

// wirePassCounters takes the two counters of polling rounds out of the answer of /info and asserts what holds whatever
// the scheduling: the flag data has handled the end of every pass (passesSeen equals passes) and there was one. Their
// values depend on how many rounds the reader ran before the test asked, so the golden does not pin them.
//
// The count of applied reloads is taken out too. The engine takes the bootstrap file and the first content in one round
// when both are waiting and in two rounds when the content arrives after the engine took the file (the admin keys make
// that round a change of its own), so after the same two generations the count is 2 or 3. What holds whatever the
// scheduling: a round that applies content raises the generation, so there are at most generation of them, plus at
// most one round of the bootstrap file, and there was at least one. No other field is touched.
func wirePassCounters(t *testing.T, text string) string {
	t.Helper()

	counters := regexp.MustCompile(`"(passes|passesSeen)":(\d+)`)
	seen := map[string]string{}

	for _, match := range counters.FindAllStringSubmatch(text, -1) {
		seen[match[1]] = match[2]
	}

	assert.Equal(t, seen["passes"], seen["passesSeen"], "the end of every pass was handled")
	assert.NotEqual(t, "0", seen["passes"], "a pass ended")
	assert.NotEmpty(t, seen["passes"])

	wireAppliedReloads(t, text)

	text = counters.ReplaceAllString(text, `"$1":<count>`)

	return regexp.MustCompile(`"reloads":\{"applied":\d+`).ReplaceAllString(text, `"reloads":{"applied":<count>`)
}

// wireAppliedReloads asserts the relation between the applied reloads and the generation of /info that holds for every
// interleaving of the rounds of the engine.
func wireAppliedReloads(t *testing.T, text string) {
	t.Helper()

	applied := regexp.MustCompile(`"reloads":\{"applied":(\d+)`).FindStringSubmatch(text)
	generation := regexp.MustCompile(`"generation":(\d+)`).FindStringSubmatch(text)

	require.Len(t, applied, 2, "/info reports the applied reloads")
	require.Len(t, generation, 2, "/info reports the generation")

	count, err := strconv.Atoi(applied[1])
	require.NoError(t, err)

	running, err := strconv.Atoi(generation[1])
	require.NoError(t, err)

	// Minimum 2: generation 1 is awaited as a round of its own before generation 2 is published, and a content round
	// raises the generation strictly. Maximum generation+1: one round per generation, plus the bootstrap file alone.
	assert.GreaterOrEqual(t, running, 2, "the test ran to the second generation")
	assert.GreaterOrEqual(t, count, 2, "one applied reload per content generation, the bootstrap file merged or not")
	assert.LessOrEqual(t, count, running+1, "at most one applied reload per generation, plus the bootstrap file")
}

// Every answer of the relay that a client reads is pinned byte for byte, headers and ETags included: the fixtures were
// written by the code that used encoding/json (v1), and the move to encoding/json/v2 must not change one of them.
func TestWireGolden_Relay(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(
		[]flagspec.FlagSet{{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}},
		map[string]string{flagsObject: wireFlags},
	)
	rig.poll()
	rig.awaitPassesHandled(adminKey)

	etags := map[string]string{}

	var all strings.Builder

	for _, req := range wireRequests() {
		_, _ = all.WriteString("==== " + req.name + "\n")
		_, _ = all.WriteString(wireSend(t, rig, &req, etags))
		_, _ = all.WriteString("\n")
	}

	fixture.Assert(t, fixturesFS, "json_wire/relay.txt", all.String())

	assert.NotEmpty(t, etags["ofrep_bulk"])
}

// The messages of the change streams carry ids that are hashes of encodings: SSE ids, event data and WebSocket
// messages are pinned byte for byte.
// streamText prints an SSE event; the modification time is the wall clock, so it is replaced.
func streamText(ev wireEvent) string {
	return fmt.Sprintf("id: %s\nevent: %s\ndata: %s\n", ev.id, ev.event,
		wireModified().ReplaceAllString(ev.data, "\"lastModified\":<time>"))
}

func wireModified() *regexp.Regexp { return regexp.MustCompile(`"lastModified":\d+`) }

func TestWireGolden_Streams(t *testing.T) {
	t.Parallel()

	// the golden websocket message carries the definition of the flag: the relay serves definitions (inProcess)
	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	sets := []flagspec.FlagSet{{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}}
	rig.store.publishDocs(sets, map[string]string{
		flagsObject: strings.Replace(
			wireFlags,
			"disabled-flag:\n  variations:\n    v: 1",
			"disabled-flag:\n  variations:\n    v: 0",
			1,
		),
	})
	rig.poll()

	// The witness is a socket that is open before the flags of the golden files are published. The websocket worker
	// of the relay announces a change after the state is served, in a lane of its own, so a socket that joins right
	// after the state is served may still be given the diff of that state (a socket is given the diff of the swap it
	// joins at: it may not have it). The witness reads a message that leaves it in the golden state (the worker merges
	// the changes that wait together, so that may be one message or two), and the worker announces the changes in
	// order: a socket that joins after that is in front of no diff but the next one. No stream counter says that the
	// worker is idle, and a counter that the test alone read would be an API made for it: the state the witness holds
	// is the observable.
	witness := dialWebsocket(t, rig.url, tenantKey)

	rig.store.publishDocs(sets, map[string]string{flagsObject: wireFlags})
	rig.pollNext(rig.store.gen)

	deadline := time.NewTimer(waitBound)
	defer deadline.Stop()

	for seen := false; !seen; {
		select {
		case msg := <-witness.events:
			// the message leaves the witness in the golden state: the diff over the seed names the new value of the
			// flag that differs, and the change worker may have merged it with the seed's own diff, which then adds
			// the flag with that value
			seen = strings.Contains(msg, `"new_value":{"variations":{"v":1}`) ||
				strings.Contains(msg, `"disabled-flag":{"variations":{"v":1}`)
		case <-deadline.C:
			require.FailNow(t, "the witness got no diff of the golden flags")
		}
	}

	behind := dialResume(t, testclient.New(t), rig.url, tenantKey, "behind")
	defer behind.close()

	first := behind.next(t)

	fixture.Assert(t, fixturesFS, "json_wire/stream_sse_behind.txt",
		streamText(first))

	live := dialResume(t, testclient.New(t), rig.url, tenantKey, first.id)
	defer live.close()

	live.awaitConnected(t)

	sock := dialWebsocket(t, rig.url, tenantKey)

	rig.store.publishDocs(sets, map[string]string{
		flagsObject: strings.Replace(
			wireFlags,
			"disabled-flag:\n  variations:\n    v: 1",
			"disabled-flag:\n  variations:\n    v: 2",
			1,
		),
	})
	rig.pollNext(rig.store.gen)

	changed := live.nextNot(t, first.id)

	fixture.Assert(t, fixturesFS, "json_wire/stream_sse_change.txt",
		streamText(changed))

	select {
	case msg := <-sock.events:
		fixture.Assert(
			t,
			fixturesFS,
			"json_wire/stream_ws_change.txt",
			wireModified().ReplaceAllString(msg, "\"lastModified\":<time>")+"\n",
		)
	case <-time.After(waitBound):
		require.FailNow(t, "no websocket message")
	}
}

func numberLiterals() []numberLiteral {
	return []numberLiteral{
		{name: "int", text: "1"},
		{name: "zero_fraction", text: "1.0"},
		{name: "exp_lower", text: "1e3"},
		{name: "exp_upper", text: "1E3"},
		{name: "minus_zero", text: "-0"},
		{name: "trailing_zero", text: "0.10"},
		{name: "over_int64", text: "12345678901234567890", noTOML: true},
		{name: "float_max", text: "1.7976931348623157e308"},
		{name: "digits40", text: "1234567890123456789012345678901234567890", noTOML: true},
		{name: "long_fraction", text: "0.1234567890123456789012345"},
		{name: "negative", text: "-12.50"},
		{name: "fraction_exp", text: "2.5e-3"},
	}
}

// numberFile writes a flag file of one flag for each literal, in the format of the extension.
func numberFile(ext string) string {
	var out strings.Builder

	for _, lit := range numberLiterals() {
		if lit.noTOML {
			continue
		}

		switch ext {
		case "yaml":
			fmt.Fprintf(
				&out,
				"y-%s:\n  variations:\n    v: %s\n    w: %s\n  defaultRule:\n    variation: v\n",
				lit.name,
				lit.text,
				lit.text,
			)
		case extJSON:
			if out.Len() == 0 {
				_, _ = out.WriteString("{")
			} else {
				_, _ = out.WriteString(",")
			}

			fmt.Fprintf(
				&out,
				`"j-%s":{"variations":{"v":%s,"w":%s},"defaultRule":{"variation":"v"}},`+
					`"jo-%s":{"variations":{"v":{"n":[%s,{"deep":%s}]},"w":{"n":[]}},"defaultRule":{"variation":"v"}}`,
				lit.name,
				lit.text,
				lit.text,
				lit.name,
				lit.text,
				lit.text,
			)
		case "toml":
			fmt.Fprintf(
				&out,
				"[t-%s]\n[t-%s.variations]\nv = %s\nw = %s\n[t-%s.defaultRule]\nvariation = \"v\"\n",
				lit.name,
				lit.name,
				lit.text,
				lit.text,
				lit.name,
			)
		}
	}

	if ext == extJSON {
		_, _ = out.WriteString("}")
	}

	return out.String()
}

// The number of a variation travels from the flag file to every answer: its spelling in each format and on each
// endpoint is pinned.
func TestWireGolden_Numbers(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(
		[]flagspec.FlagSet{{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}},
		map[string]string{flagsObject: numberFile("yaml")},
	)
	rig.store.put("flags/nums.json", []byte(numberFile(extJSON)))
	rig.store.put("flags/nums.toml", []byte(numberFile("toml")))
	rig.store.put("flagsets/"+tenantSet+".yaml", []byte("name: "+tenantSet+"\napiKeys: ["+tenantKey+"]\nflags:\n"+
		"  - {key: flags/"+flagsObject+".yaml}\n  - {key: flags/nums.json}\n  - {key: flags/nums.toml}\n"))
	rig.poll()

	etags := map[string]string{}
	ctx := `{"context":{"targetingKey":"u1"}}`
	keyed := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}

	reqs := []wireRequest{
		{name: "bulk", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags", body: ctx, headers: keyed},
		{
			name:    "allflags",
			method:  http.MethodPost,
			path:    "/v1/allflags",
			body:    `{"evaluationContext":{"key":"u1"}}`,
			headers: keyed,
		},
		{name: "configuration", method: http.MethodPost, path: "/v1/flag/configuration", body: `{}`, headers: keyed},
	}

	for _, prefix := range []string{"y", "j", "jo", "t"} {
		for _, lit := range numberLiterals() {
			if lit.noTOML {
				continue
			}

			key := prefix + "-" + lit.name
			reqs = append(
				reqs,
				wireRequest{
					name:    "ofrep_" + key,
					method:  http.MethodPost,
					path:    "/ofrep/v1/evaluate/flags/" + key,
					body:    ctx,
					headers: keyed,
				},
				wireRequest{
					name:    "eval_" + key,
					method:  http.MethodPost,
					path:    "/v1/feature/" + key + "/eval",
					body:    `{"evaluationContext":{"key":"u1"},"defaultValue":0}`,
					headers: keyed,
				},
			)
		}
	}

	for _, lit := range numberLiterals() {
		reqs = append(reqs, wireRequest{
			name: "validate_" + lit.name, method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"variations":{"v":` + lit.text + `},"defaultRule":{"variation":"v"}}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		})
	}

	var all strings.Builder

	for _, req := range reqs {
		_, _ = all.WriteString(wireSend(t, rig, &req, etags))
		_, _ = all.WriteString("\n----\n")
	}

	fixture.Assert(t, fixturesFS, "json_wire/numbers.txt", all.String())
	assert.NotEmpty(t, etags["bulk"])
}
