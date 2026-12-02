package relayapp_test

import (
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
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

// wireRequest is one request of the wire golden test.
type wireRequest struct {
	name    string
	method  string
	path    string
	body    string
	headers http.Header
	// ops says that the ops listener serves the path.
	ops bool
}

func wireRequests() []wireRequest {
	keyed := func(extra ...string) http.Header {
		h := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}
		for i := 0; i+1 < len(extra); i += 2 {
			h.Set(extra[i], extra[i+1])
		}

		return h
	}

	ctx := `{"context":{"targetingKey":"u1","team":"t","beta":"true","k":"a&b<c>"}}`
	reqs := []wireRequest{
		{name: "ofrep_bulk", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags", body: ctx, headers: keyed()},
		{
			name: "ofrep_bulk_scoped", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags",
			body: `{"context":{"key":"a&b<c>"}}`, headers: keyed(),
		},
		{
			name: "ofrep_bulk_not_modified", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags", body: ctx,
			headers: keyed("If-None-Match", "{etag:ofrep_bulk}"),
		},
		{name: "ofrep_bulk_bad_body", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags", body: `{`, headers: keyed()},
		{name: "ofrep_missing_flag", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/nope", body: ctx, headers: keyed()},
		{name: "ofrep_no_context", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/bool-flag", body: `{}`, headers: keyed()},
		{name: "ofrep_bad_key", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/bool-flag", body: ctx,
			headers: http.Header{headerAPIKey: {"33333333-3333-4333-8333-333333333333"}, headerContentType: {mimeJSON}}},
		{name: "all_flags", method: http.MethodPost, path: "/v1/allflags", body: `{"evaluationContext":{"key":"u1","team":"t","beta":"true"}}`, headers: keyed()},
		{name: "flag_change", method: http.MethodGet, path: "/v1/flag/change", headers: keyed()},
		{name: "flag_change_etag", method: http.MethodGet, path: "/v1/flag/change", headers: keyed("If-None-Match", "{etag:flag_change}")},
		{name: "flag_configuration_all", method: http.MethodPost, path: "/v1/flag/configuration", body: `{}`, headers: keyed()},
		{name: "flag_configuration_some", method: http.MethodPost, path: "/v1/flag/configuration", body: `{"flags":["bool-flag","nope","obj-flag"]}`, headers: keyed()},
		{name: "flag_configuration_bad", method: http.MethodPost, path: "/v1/flag/configuration", body: `{"flags":3}`, headers: keyed()},
		{name: "collector_ok", method: http.MethodPost, path: "/v1/data/collector", body: `{"meta":{"app":"x"},"events":[{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"bool-flag","variation":"on","value":true,"default":false},{"kind":"tracking","contextKind":"user","userKey":"u","creationDate":2,"key":"bool-flag","evaluationContext":{"k":"<>"},"trackingEventDetails":{"a":1}}]}`, headers: keyed()},
		{name: "collector_bad", method: http.MethodPost, path: "/v1/data/collector", body: `{"events":[{"kind":"feature","creationDate":"x"}]}`, headers: keyed()},
		{name: "collector_wrong_case", method: http.MethodPost, path: "/v1/data/collector", body: `{"Meta":{"app":"x"},"Events":[{"Kind":"feature","ContextKind":"user","UserKey":"u","CreationDate":1,"Key":"bool-flag","Variation":"on","Value":true,"Default":false}]}`, headers: keyed()},
		{name: "collector_duplicate_keys", method: http.MethodPost, path: "/v1/data/collector", body: `{"meta":{"app":"x"},"meta":{"app":"y"},"events":[]}`, headers: keyed()},
		{name: "collector_invalid_utf8", method: http.MethodPost, path: "/v1/data/collector", body: "{\"meta\":{\"app\":\"x\xff\"},\"events\":[]}", headers: keyed()},
		{name: "collector_unknown_fields", method: http.MethodPost, path: "/v1/data/collector", body: `{"meta":{"app":"x"},"events":[],"extra":1}`, headers: keyed()},
		{name: "collector_events_null", method: http.MethodPost, path: "/v1/data/collector", body: `{"meta":null,"events":null}`, headers: keyed()},
		{name: "feature_eval", method: http.MethodPost, path: "/v1/feature/obj-flag/eval", body: `{"evaluationContext":{"key":"u1"},"defaultValue":{"d":[]}}`, headers: keyed()},
		{name: "feature_eval_str", method: http.MethodPost, path: "/v1/feature/str-flag/eval", body: `{"evaluationContext":{"key":"u1","team":"<t>"},"defaultValue":"x"}`, headers: keyed()},
		{name: "feature_eval_wrong_case", method: http.MethodPost, path: "/v1/feature/obj-flag/eval", body: `{"EvaluationContext":{"Key":"u1"},"DefaultValue":1}`, headers: keyed()},
		{name: "feature_eval_unknown_flag", method: http.MethodPost, path: "/v1/feature/nope/eval", body: `{"evaluationContext":{"key":"u1"},"defaultValue":1}`, headers: keyed()},
		{name: "feature_eval_bad_body", method: http.MethodPost, path: "/v1/feature/obj-flag/eval", body: `[1`, headers: keyed()},
		{name: "info", method: http.MethodGet, path: "/info", headers: http.Header{headerAccept: {mimeJSON}}, ops: true},
		{name: "manifest", method: http.MethodGet, path: "/openfeature/v0/manifest", headers: keyed(), ops: true},
		{
			name: "validate_ok", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"variations":{"v":1},"defaultRule":{"variation":"v"}}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{
			name: "validate_bad", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"variations":{"v":1},"defaultRule":{"variation":"x"}}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{
			name: "validate_wrong_case", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"Variations":{"v":1},"DefaultRule":{"Variation":"v"}}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{
			name: "validate_duplicate_keys", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"variations":{"v":1},"variations":{"w":2},"defaultRule":{"variation":"w"}}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{
			name: "validate_unknown_field", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"variations":{"v":1},"defaultRule":{"variation":"v"},"bogus":true}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{
			name: "validate_invalid_utf8", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    "{\"f\":{\"variations\":{\"v\":\"a\xff\"},\"defaultRule\":{\"variation\":\"v\"}}}",
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{
			name: "validate_numbers", method: http.MethodPost, path: "/admin/v1/flags/validate", ops: true,
			body:    `{"f":{"variations":{"v":12345678901234567890,"w":1e400},"defaultRule":{"variation":"v"}}}`,
			headers: http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}},
		},
		{name: "readyz", method: http.MethodGet, path: "/readyz", ops: true},
		{name: "not_found", method: http.MethodGet, path: "/no/such/path"},
	}

	return reqs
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

	for key, vals := range headers {
		httpReq.Header[key] = vals
	}

	resp, err := testclient.New(t).Do(httpReq)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	etags[req.name] = resp.Header.Get("Etag")

	var out strings.Builder

	fmt.Fprintf(&out, "%s %s\nbody sent: %q\n", req.method, req.path, body)
	fmt.Fprintf(&out, "status: %d\n", resp.StatusCode)

	for _, name := range wireHeaders() {
		fmt.Fprintf(&out, "%s: %s\n", name, resp.Header.Get(name))
	}

	out.WriteString("\n")
	out.Write(data)

	return wireTime().ReplaceAllString(out.String(), "<time>")
}

// Every answer of the relay that a client reads is pinned byte for byte, headers and ETags included: the fixtures were
// written by the code that used encoding/json (v1), and the move to encoding/json/v2 must not change one of them.
func TestWireGolden_Relay(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(
		[]controlplane.FlagSet{{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}},
		map[string]string{flagsObject: wireFlags},
	)
	rig.poll()

	etags := map[string]string{}

	var all strings.Builder

	for _, req := range wireRequests() {
		all.WriteString("==== " + req.name + "\n")
		all.WriteString(wireSend(t, rig, &req, etags))
		all.WriteString("\n")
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

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	sets := []controlplane.FlagSet{{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}}
	rig.store.publishDocs(sets, map[string]string{flagsObject: wireFlags})
	rig.poll()

	behind := dialResume(t, testclient.New(t), rig.url, tenantKey, "behind")
	defer behind.close()

	first := behind.next(t)

	fixture.Assert(t, fixturesFS, "json_wire/stream_sse_behind.txt",
		streamText(first))

	live := dialResume(t, testclient.New(t), rig.url, tenantKey, first.id)
	defer live.close()

	live.awaitConnected(t)

	ws := dialWebsocket(t, rig.url, tenantKey)

	rig.store.publishDocs(sets, map[string]string{
		flagsObject: strings.Replace(wireFlags, "disabled-flag:\n  variations:\n    v: 1", "disabled-flag:\n  variations:\n    v: 2", 1),
	})
	rig.pollNext(rig.store.gen)

	changed := live.nextNot(t, first.id)

	fixture.Assert(t, fixturesFS, "json_wire/stream_sse_change.txt",
		streamText(changed))

	select {
	case msg := <-ws.events:
		fixture.Assert(t, fixturesFS, "json_wire/stream_ws_change.txt", wireModified().ReplaceAllString(msg, "\"lastModified\":<time>")+"\n")
	case <-time.After(waitBound):
		require.FailNow(t, "no websocket message")
	}
}

// numberLiteral is a number as a flag file spells it.
type numberLiteral struct {
	name string
	text string
	// noTOML marks a spelling that TOML cannot hold, and the relay refuses the others it can not type (an integer
	// beyond int64): those are pinned through the validate endpoint only.
	noTOML bool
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
			fmt.Fprintf(&out, "y-%s:\n  variations:\n    v: %s\n    w: %s\n  defaultRule:\n    variation: v\n", lit.name, lit.text, lit.text)
		case "json":
			if out.Len() == 0 {
				out.WriteString("{")
			} else {
				out.WriteString(",")
			}

			fmt.Fprintf(&out, `"j-%s":{"variations":{"v":%s,"w":%s},"defaultRule":{"variation":"v"}},"jo-%s":{"variations":{"v":{"n":[%s,{"deep":%s}]},"w":{"n":[]}},"defaultRule":{"variation":"v"}}`, lit.name, lit.text, lit.text, lit.name, lit.text, lit.text)
		case "toml":
			fmt.Fprintf(&out, "[t-%s]\n[t-%s.variations]\nv = %s\nw = %s\n[t-%s.defaultRule]\nvariation = \"v\"\n", lit.name, lit.name, lit.text, lit.text, lit.name)
		}
	}

	if ext == "json" {
		out.WriteString("}")
	}

	return out.String()
}

// The number of a variation travels from the flag file to every answer: its spelling in each format and on each
// endpoint is pinned.
func TestWireGolden_Numbers(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(
		[]controlplane.FlagSet{{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}},
		map[string]string{flagsObject: numberFile("yaml")},
	)
	rig.store.put("flags/nums.json", []byte(numberFile("json")))
	rig.store.put("flags/nums.toml", []byte(numberFile("toml")))
	rig.store.put("flagsets/"+tenantSet+".yaml", []byte("name: "+tenantSet+"\napiKeys: ["+tenantKey+"]\nflags:\n"+
		"  - {key: flags/"+flagsObject+".yaml}\n  - {key: flags/nums.json}\n  - {key: flags/nums.toml}\n"))
	rig.poll()

	etags := map[string]string{}
	ctx := `{"context":{"targetingKey":"u1"}}`
	keyed := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}

	reqs := []wireRequest{
		{name: "bulk", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags", body: ctx, headers: keyed},
		{name: "allflags", method: http.MethodPost, path: "/v1/allflags", body: `{"evaluationContext":{"key":"u1"}}`, headers: keyed},
		{name: "configuration", method: http.MethodPost, path: "/v1/flag/configuration", body: `{}`, headers: keyed},
	}

	for _, prefix := range []string{"y", "j", "jo", "t"} {
		for _, lit := range numberLiterals() {
			if lit.noTOML {
				continue
			}

			key := prefix + "-" + lit.name
			reqs = append(reqs,
				wireRequest{name: "ofrep_" + key, method: http.MethodPost, path: "/ofrep/v1/evaluate/flags/" + key, body: ctx, headers: keyed},
				wireRequest{name: "eval_" + key, method: http.MethodPost, path: "/v1/feature/" + key + "/eval", body: `{"evaluationContext":{"key":"u1"},"defaultValue":0}`, headers: keyed},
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
		all.WriteString(wireSend(t, rig, &req, etags))
		all.WriteString("\n----\n")
	}

	fixture.Assert(t, fixturesFS, "json_wire/numbers.txt", all.String())
	assert.NotEmpty(t, etags["bulk"])
}
