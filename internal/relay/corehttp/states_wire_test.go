package corehttp_test

import (
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http/httptest"
	"path"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	// statesUser and statesOtherTier name the contexts of the fixtures.
	statesUser      = "user-1"
	statesOtherTier = "basic"
)

// statesExtraYAML are flags that the other sets lack: numbers above 2^53 and exponents as the whole value, text with
// escapes and non-ASCII, metadata of several kinds, and the two settings of trackEvents.
const statesExtraYAML = `
bigint-flag:
  variations: {A: 9007199254740993, B: 1}
  defaultRule: {variation: A}
exp-flag:
  variations: {A: 1e21, B: 0.5}
  defaultRule: {variation: A}
unicode-flag:
  variations: {A: "h\u00e9llo \u65e5\u672c \U0001F600 <&>\u2028\"q\"", B: "b"}
  defaultRule: {variation: A}
meta-flag:
  trackEvents: false
  variations: {A: on, B: off}
  defaultRule: {variation: A}
  metadata: {team: "équipe", count: 3, ratio: 0.25, big: 9007199254740993, on: true, nested: {k: [1, 2]}}
tracked-flag:
  trackEvents: true
  variations: {A: 1, B: 2}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: B}
  defaultRule: {variation: A}
  metadata: {description: tracked}
`

// statesAnswer is an answer of the endpoints, as the fixtures hold it.
type statesAnswer struct {
	ETag        string `json:"etag"`
	ContentType string `json:"contentType"`
	// Body is the answer; Digest and Length stand for it in the fixtures of large flag sets.
	Body   string `json:"body,omitzero"`
	Digest string `json:"sha256,omitzero"`
	Length int    `json:"length,omitzero"`
	Status int    `json:"status"`
}

func compactAnswer(got answer, compact bool) statesAnswer {
	out := statesAnswer{
		ETag: got.etag, ContentType: got.contentType, Status: got.status, Body: "", Digest: "", Length: 0,
	}

	if !compact {
		out.Body = got.body

		return out
	}

	sum := sha256.Sum256([]byte(got.body))
	out.Digest, out.Length = hex.EncodeToString(sum[:]), len(got.body)

	return out
}

// The answers of the endpoints that encode the states of many flags (version 1 all flags and the OFREP bulk
// evaluation) are the bytes, the tags and the headers that the code before the states were handed to the encoder by
// pointer gave, for flag sets of every kind of value, of one flag, of none and of 1,000 flags.
func TestStatesWire_SameBytesAsMain(t *testing.T) {
	t.Parallel()

	genYAML, _ := generated(t, 7)

	tests := []struct {
		name    string
		yaml    string
		want    string
		raw     bool
		compact bool
	}{
		{name: "default", want: "default.json", yaml: flagsYAML},
		{name: "rich", want: "rich.json", yaml: richFlagsYAML, raw: true},
		{name: "extra", want: "extra.json", yaml: statesExtraYAML},
		{name: "generated", want: "generated.json", yaml: genYAML},
		{
			name: "single", want: "single.json",
			yaml: "only-flag:\n  variations: {A: true, B: false}\n  defaultRule: {variation: A}\n",
		},
		{name: "empty", want: "empty.json", yaml: "{}\n"},
		{name: "many-100", want: "many-100.json", yaml: loadtest.ManyFlagsYAML(100), compact: true},
		{name: "many-1000", want: "many-1000.json", yaml: loadtest.ManyFlagsYAML(1000), compact: true},
	}

	contexts := []evalContext{{key: statesUser, tier: tierVIP}, {key: "user-2", tier: statesOtherTier}, {}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{flags: tt.yaml, raw: tt.raw})
			ends := newEndpoints(corehttp.NewAdapter(rig.source))
			flags := flagNames(tt.yaml)

			list := flags[:min(len(flags), 3)]
			if len(flags) > 0 {
				list = append(slices.Clip(list), "no-such-flag")
			}

			got := map[string]statesAnswer{}

			for _, user := range contexts {
				prefix := fmt.Sprintf("[%s|%s] ", user.key, user.tier)

				rec := httptest.NewRecorder()
				ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, user.ofrep(nil)))
				got[prefix+"ofrep bulk"] = compactAnswer(record(rec), tt.compact)

				// the client that holds the tag of the answer: 304 with the tag and no body
				if tag := got[prefix+"ofrep bulk"].ETag; tag != "" {
					req := postBody(t, pathOFREPBulk, user.ofrep(nil))
					req.Header.Set("If-None-Match", tag)

					rec = httptest.NewRecorder()
					ends.bulk.ServeHTTP(rec, req)
					got[prefix+"ofrep bulk revalidated"] = compactAnswer(record(rec), false)

					// the two 304 paths of the handler differ in the Content-Type they send: the row does not pin it
					revalidated := got[prefix+"ofrep bulk revalidated"]
					revalidated.ContentType = ""
					got[prefix+"ofrep bulk revalidated"] = revalidated
				}

				rec = httptest.NewRecorder()
				ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, user.ofrep(list)))
				got[prefix+"ofrep bulk list"] = compactAnswer(record(rec), false)

				rec = httptest.NewRecorder()
				require.NoError(t, ends.all.Handler(rec, postBody(t, pathAllFlags, user.v1(nil))))
				got[prefix+"v1 all"] = compactAnswer(record(rec), tt.compact)

				rec = httptest.NewRecorder()
				require.NoError(t, ends.all.Handler(rec, postBody(t, pathAllFlags, user.v1(list))))
				got[prefix+"v1 all list"] = compactAnswer(record(rec), false)
			}

			raw, err := jsonv2.Marshal(got, jsonkit.Indented("  "))
			require.NoError(t, err)

			fixture.Assert(t, fixturesFS, path.Join("states", tt.want), append(raw, '\n'))
			require.NotContains(t, string(raw), `"status": 500`, "no answer is an error")
		})
	}
}

// Requests that run at once on one generation get the bytes of a request that runs alone: the states of an answer are
// the request's own (the value and metadata maps that they share with the flags are only read), so with -race a write
// to anything shared fails the test.
func TestStatesWire_ConcurrentRequests(t *testing.T) {
	t.Parallel()

	const (
		workers  = 8
		requests = 10
	)

	rig := newV2With(t, &v2Options{flags: richFlagsYAML, raw: true})
	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	user := evalContext{key: statesUser, tier: tierVIP}

	ask := func() (answer, answer, error) {
		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, user.ofrep(nil)))
		bulk := record(rec)

		rec = httptest.NewRecorder()
		err := ends.all.Handler(rec, postBody(t, pathAllFlags, user.v1(nil)))

		return bulk, record(rec), err
	}

	wantBulk, wantAll, err := ask()
	require.NoError(t, err)
	require.NotEmpty(t, wantBulk.body)
	require.NotEmpty(t, wantAll.body)

	var group sync.WaitGroup

	for range workers {
		group.Go(func() {
			for range requests {
				bulk, all, askErr := ask()

				assert.Equal(t, []any{wantBulk, wantAll, error(nil)}, []any{bulk, all, askErr})
			}
		})
	}

	group.Wait()
}

// The states of the flags that a store that is down left unknown carry the health of the segment lookups in their
// metadata (the path of the answer that writes it, see AllFlags.sent): the answers of version 1 all flags and the OFREP
// bulk evaluation of a flag set with a dynamic segment whose store is unreachable. The flag that does not look at the
// store has no status.
func TestStatesWire_SegmentStatusIsSent(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[dynFlagsObject] = []byte(dynFlagsYAML)
	rig.segments = map[string][]byte{segObjectName: []byte(segDocGood)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	got := map[string]statesAnswer{}

	for _, user := range []evalContext{{key: statesUser}, {key: "nobody"}} {
		prefix := fmt.Sprintf("[%s] ", user.key)

		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, user.ofrep(nil)))
		got[prefix+"ofrep bulk"] = compactAnswer(record(rec), false)

		rec = httptest.NewRecorder()
		require.NoError(t, ends.all.Handler(rec, postBody(t, pathAllFlags, user.v1(nil))))
		got[prefix+"v1 all"] = compactAnswer(record(rec), false)
	}

	raw, err := jsonv2.Marshal(got, jsonkit.Indented("  "))
	require.NoError(t, err)

	assert.Contains(t, string(raw), "semaphore_segmentStatus", "the status of the lookups is sent")
	fixture.Assert(t, fixturesFS, path.Join("states", "segment-status.json"), append(raw, '\n'))
}
