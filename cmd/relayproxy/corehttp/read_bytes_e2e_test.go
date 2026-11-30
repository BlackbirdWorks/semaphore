package corehttp_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	// digestFrom is the size of a body from which a fixture keeps its length and SHA-256 instead of the bytes.
	digestFrom = 4096
	// staleTag is a tag of the form of the flag change endpoint that no answer has.
	staleTag = `"1-0000000000000000000000000000000000000000"`
	// staleConfigTag is a tag of the form of the configuration endpoint that no answer has.
	staleConfigTag = `"cfg-0000000000000000"`
	// oddKeysYAML is flags whose keys the JSON encoding escapes or writes as they are.
	oddKeysYAML = "\"odd<&>flag\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
		"\"caf\u00e9-\\u2028-flag\":\n  variations: {on: \"a<b&c\"}\n  defaultRule: {variation: on}\n" +
		"\"\U0001F600-emoji\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
		"\"\uff5e-high-bmp\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n" +
		"plain:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n  trackEvents: true\n"
	enrichmentExtra = "evaluation:\n  environment: prod\n" +
		"  contextEnrichment: {env: from-file, region: eu, \"a<b\": \"x&y\", nested: {n: [1, 2]}}\n"
	enrichmentOnlyEnv = "evaluation:\n  environment: prod\n"
	noSuchFlag        = "no-such-flag"
	boolFlag          = "bool-flag"
	heldWeak          = "weak"
	heldTagList       = "list"
)

// readCase is a relay with flags, and the headers of the client that reads them.
type readCase struct {
	build   func(tb testing.TB) *v2
	headers http.Header
	name    string
	// first, second and unknown are the names of flags of the flag set (and one it does not hold) for the lists.
	first, second, unknown string
}

func readCases() []readCase {
	many := func(count int) func(tb testing.TB) *v2 {
		return func(tb testing.TB) *v2 {
			tb.Helper()

			return newV2With(tb, &v2Options{flags: loadtest.ManyFlagsYAML(count)})
		}
	}

	manyNames := func(name string, count int) readCase {
		return readCase{
			name: name, build: many(count), headers: keyHeader(tenantKey),
			first: "flag-0", second: fmt.Sprintf("flag-%d", min(count-1, 1)), unknown: "flag-absent",
		}
	}

	return []readCase{
		{
			name: "default-flags.txt", build: newV2, headers: keyHeader(tenantKey),
			first: boolFlag, second: changeTenantFlag, unknown: noSuchFlag,
		},
		manyNames("flags-1.txt", 1),
		manyNames("flags-100.txt", 100),
		manyNames("flags-1000.txt", 1000),
		{
			name: "other-flag-set.txt", headers: keyHeader(otherKey),
			first: "added-flag", second: boolFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				rig := newV2(tb)
				rig.flags[otherSetName] = []byte(addedFlagYAML + flagsYAML)
				rig.sets = append(rig.sets, controlplane.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
				rig.publish(tb)
				rig.poll(tb)

				return rig
			},
		},
		{
			name: "public-flag-set.txt", headers: withJSON(http.Header{}),
			first: "open-a", second: "open-b", unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				rig := newV2(tb)
				rig.flags[changeOpenObject] = []byte(changeOpenYAML)
				rig.sets = append(
					rig.sets,
					controlplane.FlagSet{Name: changeOpenSet, Sources: []string{changeOpenObject}},
				)
				rig.publish(tb)
				rig.poll(tb)

				return rig
			},
		},
		{
			name: "odd-keys.txt", headers: keyHeader(tenantKey),
			first: "odd<&>flag", second: "plain", unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				return newV2With(tb, &v2Options{flags: oddKeysYAML})
			},
		},
		{
			name: "enrichment.txt", headers: keyHeader(tenantKey),
			first: boolFlag, second: changeTenantFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				return newV2With(tb, &v2Options{extra: enrichmentExtra})
			},
		},
		{
			name: "environment-only.txt", headers: keyHeader(tenantKey),
			first: boolFlag, second: changeTenantFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				return newV2With(tb, &v2Options{extra: enrichmentOnlyEnv})
			},
		},
		{
			name: "segments.txt", headers: keyHeader(tenantKey),
			first: "beta-flag", second: boolFlag, unknown: noSuchFlag,
			build: func(tb testing.TB) *v2 {
				tb.Helper()

				rig := newV2With(tb, &v2Options{connections: deadConnection(tb)})
				rig.flags[segFlagsObject] = []byte(segFlagsYAML)
				rig.segments = map[string][]byte{segObjectName: []byte(segDocOne)}
				rig.sets = []controlplane.FlagSet{
					{
						Name:           setName,
						Sources:        []string{flagsObject, segFlagsObject},
						SegmentSources: []string{segObjectName},
						APIKeys:        []string{tenantKey},
					},
				}
				rig.publish(tb)
				rig.poll(tb)

				return rig
			},
		},
	}
}

// renderRead is the fixture form of an answer of the read endpoints: the status, the contract headers, the length the
// body has, and the body (for a large one its SHA-256).
func renderRead(status int, header http.Header, body []byte) string {
	var out strings.Builder

	fmt.Fprintf(&out, "status: %d\n", status)

	for _, name := range append(contractHeaders(), "Content-Length", "Content-Encoding") {
		for _, value := range header.Values(name) {
			fmt.Fprintf(&out, "%s: %s\n", name, value)
		}
	}

	fmt.Fprintf(&out, "body-bytes: %d\n\n", len(body))

	if len(body) >= digestFrom {
		sum := sha256.Sum256(body)

		fmt.Fprintf(&out, "sha256: %s\n", hex.EncodeToString(sum[:]))

		return out.String()
	}

	out.Write(body)

	return out.String()
}

// readRequest is one request of a scenario: the endpoint, the body, and which tag the request holds.
type readRequest struct {
	name   string
	method string
	path   string
	body   string
	// holds is "" for no If-None-Match, "current" for the tag that the same request got, or the value itself.
	holds string
	// wantStatus is the status of the answer: 304 for a tag that is the current one (or *), a full answer for any
	// other value of If-None-Match, a refusal for a body that is not JSON.
	wantStatus int
}

func readRequests(scenario *readCase) []readRequest {
	list := fmt.Sprintf(`{"flags":[%q]}`, scenario.first)
	messy := fmt.Sprintf(`{"flags":[%q,%q,%q,%q]}`, scenario.unknown, scenario.second, scenario.first, scenario.first)
	json := func(name, body, holds string, wantStatus int) readRequest {
		return readRequest{
			name: name, method: http.MethodPost, path: pathConfig, body: body, holds: holds, wantStatus: wantStatus,
		}
	}
	change := func(name, holds string, wantStatus int) readRequest {
		return readRequest{name: name, method: http.MethodGet, path: pathChange, holds: holds, wantStatus: wantStatus}
	}

	const (
		full     = http.StatusOK
		notFresh = http.StatusNotModified
		refused  = http.StatusBadRequest
	)

	return []readRequest{
		change("change", "", full),
		change("change-current", "current", notFresh),
		change("change-weak-current", heldWeak, notFresh),
		change("change-stale", staleTag, full),
		change("change-malformed", "not a tag", full),
		change("change-star", "*", notFresh),
		change("change-list-of-tags", heldTagList, notFresh),
		json("configuration", `{}`, "", full),
		json("configuration-current", `{}`, "current", notFresh),
		json("configuration-weak-current", `{}`, heldWeak, notFresh),
		json("configuration-stale", `{}`, staleConfigTag, full),
		json("configuration-malformed", `{}`, "not a tag", full),
		json("configuration-star", `{}`, "*", notFresh),
		json("configuration-list", list, "", full),
		json("configuration-list-current", list, "current", notFresh),
		json("configuration-list-stale", list, staleConfigTag, full),
		json("configuration-messy-list", messy, "", full),
		json("configuration-messy-list-current", messy, "current", notFresh),
		json("configuration-empty-list", `{"flags":[]}`, "", full),
		json("configuration-unknown-only", fmt.Sprintf(`{"flags":[%q]}`, scenario.unknown), "", full),
		json("configuration-null-list", `{"flags":null}`, "", full),
		json("configuration-no-body-fields", `{"other":1}`, "", full),
		json("configuration-invalid", `{`, "", refused),
	}
}

// The flag change and flag configuration answers are the same bytes, with the same headers, as the ones the relay gave
// before they were served from stored encodings: the fixtures under testdata/fixtures/reads were captured from the
// relay that built them for each request. A scenario is one relay; the requests of a scenario run in order, and a
// request that holds a tag holds the tag that the same request got without one.
func TestE2E_ReadAnswersAreByteIdentical(t *testing.T) {
	t.Parallel()

	for _, scenario := range readCases() {
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			rig := scenario.build(t)

			var doc strings.Builder

			tags := map[string]string{}

			for _, req := range readRequests(&scenario) {
				headers := scenario.headers.Clone()

				switch req.holds {
				case "":
				case "current", heldWeak, heldTagList:
					base := strings.TrimSuffix(strings.TrimSuffix(req.name, "-current"), "-weak")
					base = strings.TrimSuffix(base, "-list-of-tags")
					tag := tags[base]
					require.NotEmpty(t, tag, "the tag of %s", base)

					switch req.holds {
					case heldWeak:
						tag = "W/" + tag
					case heldTagList:
						tag = `"x", ` + tag + `, "y"`
					}

					headers.Set("If-None-Match", tag)
				default:
					headers.Set("If-None-Match", req.holds)
				}

				status, header, body := do(t, req.method, rig.url+req.path, req.body, headers)

				assert.Equal(t, req.wantStatus, status, req.name)

				if req.holds == "" {
					tags[req.name] = header.Get("ETag")
				}

				fmt.Fprintf(&doc, "=== %s\n%s\n", req.name, renderRead(status, header, body))
			}

			fixture.Assert(t, fixturesFS, path.Join("reads", scenario.name), doc.String())
		})
	}
}
