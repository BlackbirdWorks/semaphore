package corehttp_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// segMember is the onError that counts an id as a member.
const segMember = "member"

// jsonLines is the output of the JSON handler of a relay.
type jsonLines struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *jsonLines) Write(chunk []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, err := l.buf.Write(chunk)
	if err != nil {
		return n, fmt.Errorf("write a line: %w", err)
	}

	return n, nil
}

// find returns the first line whose message has the prefix, nil when there is none.
func (l *jsonLines) find(t *testing.T, prefix string) map[string]any {
	t.Helper()

	l.mu.Lock()
	defer l.mu.Unlock()

	for line := range strings.SplitSeq(l.buf.String(), "\n") {
		if line == "" {
			continue
		}

		var fields map[string]any

		// assert: it also runs in the condition of Eventually, which is off the test goroutine
		err := jsonkit.Unmarshal([]byte(line), &fields)
		if err != nil {
			assert.Fail(t, "a line that is not JSON", "%q: %v", line, err)

			continue
		}

		if text, ok := fields["msg"].(string); ok && strings.HasPrefix(text, prefix) {
			return fields
		}
	}

	return nil
}

// lookupRig is a relay with one lookup segment "audience" on a connection that refuses.
func lookupRig(t *testing.T, logger *slog.Logger, extra, segment string) *v2 {
	t.Helper()

	rig := newV2With(t, &v2Options{
		logger: logger, extra: extra, cold: true,
		connections: "  audiences: {type: redis, addresses: [\"" + testhelpers.RefusedAddr(t) +
			"\"], lookupTimeout: 150ms}\n",
	})
	rig.flags[dynFlagsObject] = []byte(joinFlags)
	rig.segments = map[string][]byte{
		segObjectName: []byte(segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: lookup\n" +
			segment),
	}
	rig.sets = valkeyRigSets()

	rig.publish(t)
	rig.poll(t)

	return rig
}

// The line of a breaker that opens goes to the logger of the relay, in its format and at its level.
func TestE2E_BreakerLineGoesToTheRelayLogger(t *testing.T) {
	t.Parallel()

	const opened = "the circuit breaker of a segment opened"

	tests := []struct {
		name  string
		level slog.Level
		want  bool
	}{
		{name: "at info", level: slog.LevelInfo, want: true},
		{name: "above the level of the line", level: slog.LevelError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			lines := &jsonLines{}
			logger := slog.New(slog.NewJSONHandler(lines, &slog.HandlerOptions{Level: tt.level}))
			rig := lookupRig(t, logger, "segments:\n  resolver:\n    default: {breaker: {failures: 1}}\n", "")

			ofrepValue(t, rig, "one-flag", "alice")

			if !tt.want {
				assert.Equal(t, "open", rig.core.Status().Segments.Sets[setName].Lookups["audience"].Breaker)
				assert.Nil(t, lines.find(t, opened))

				return
			}

			require.Eventually(t, func() bool { return lines.find(t, opened) != nil }, waitBound, time.Millisecond)

			line := lines.find(t, opened)
			assert.Equal(t, "WARN", line["level"])
			assert.Equal(t, "audience", line["segment"])
			assert.Equal(t, staleConnectionName, line["connection"])
			assert.Equal(t, "segments", line["component"])
		})
	}
}

// /info tells the breaker in force of each lookup segment: the bootstrap file and the override of the segment.
func TestE2E_InfoShowsTheBreakerOfEachLookupSegment(t *testing.T) {
	t.Parallel()

	const defaults = "segments:\n  resolver:\n    default: {breaker: {failures: 7, cooldown: 20s}}\n"

	tests := []struct {
		name    string
		extra   string
		segment string
		want    model.SegmentBreakerInfo
	}{
		{
			name: "defaults",
			want: model.SegmentBreakerInfo{Enabled: true, Failures: 5, Cooldown: "10s"},
		},
		{
			name: "bootstrap", extra: defaults,
			want: model.SegmentBreakerInfo{Enabled: true, Failures: 7, Cooldown: "20s"},
		},
		{
			name: "segment override", extra: defaults, segment: "    breaker: {failures: 2}\n",
			want: model.SegmentBreakerInfo{Enabled: true, Failures: 2, Cooldown: "20s"},
		},
		{name: "breaker turned off", segment: "    breaker: {enabled: false}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := lookupRig(t, nil, tt.extra, tt.segment)
			info := infoOf(t, rig)

			require.NotNil(t, info.SegmentBindings)
			assert.Equal(t, []model.SegmentLookupCacheInfo{
				{Connection: staleConnectionName, Name: "audience", Breaker: tt.want},
			}, info.SegmentBindings.Lookups)
		})
	}
}

// A lookup over segments.resolver.default.concurrency.limit does not wait: it follows the onError of its segment with
// STORE_ERROR, and is not sent to the store.
func TestE2E_LookupOverTheConcurrencyLimitFollowsOnError(t *testing.T) {
	t.Parallel()

	answer := func(flag string, value bool, variant, rule string) string {
		meta := `{"semaphore_defaultRule":true,"semaphore_segmentStatus":"STORE_ERROR"}`
		if rule != "" {
			meta = `{"evaluatedRuleName":"` + rule + `","semaphore_segmentStatus":"STORE_ERROR"}`
		}

		return fmt.Sprintf(`{"key":%q,"value":%t,"reason":"TARGETING_MATCH","variant":%q,"metadata":%s}`,
			flag, value, variant, meta)
	}

	tests := []struct {
		name    string
		onError string
		flag    string
		want    string
	}{
		{name: "default is not a member", flag: parityDynFlag, want: answer(parityDynFlag, false, "off", "")},
		{name: "member", onError: segMember, flag: parityDynFlag, want: answer(parityDynFlag, true, "on", "audience")},
		{
			name: "unknown skips the rule", onError: unknownKey, flag: parityDynFlag,
			want: answer(parityDynFlag, false, "off", ""),
		},
		{
			name: "unknown with a rule that matches on error", onError: unknownKey, flag: "match-flag",
			want: answer("match-flag", true, "on", "audience"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newHungStore(t)
			lines := &jsonLines{}
			doc := segHeaderYAML + "  - name: audience\n    connection: audiences\n    mode: lookup\n"

			if tt.onError != "" {
				doc += "    onError: " + tt.onError + "\n"
			}

			rig := newV2With(t, &v2Options{
				connections: "  audiences: {type: redis, addresses: [\"" + store.address + "\"], lookupTimeout: 2s, " +
					"timeouts: {connect: 1m, read: 1m, write: 1m}}\n",
				extra: "segments:\n  resolver:\n    default: {concurrency: {limit: 1}, breaker: {failures: 2}}\n",
				flags: onErrorFlags, cold: true,
				logger: slog.New(slog.NewJSONHandler(lines, nil)),
			})
			rig.segments = map[string][]byte{segObjectName: []byte(doc)}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)
			require.Eventually(t, func() bool {
				stores := rig.core.Status().Segments.Stores

				return len(stores) == 1 && stores[0].State == storeConnected
			}, waitBound, time.Millisecond)

			var first sync.WaitGroup

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, rig.url+pathOFREPOne+tt.flag,
				strings.NewReader(`{"context":{"targetingKey":"alice"}}`))
			require.NoError(t, err)
			maps.Copy(req.Header, keyHeader(tenantKey))

			client := testClient(t)

			first.Go(func() {
				resp, doErr := client.Do(req)
				if assert.NoError(t, doErr) {
					assert.NoError(t, resp.Body.Close())
				}
			})
			defer first.Wait()

			select {
			case <-store.held:
			case <-time.After(waitBound):
				require.FailNow(t, "the first lookup did not reach the store", store.dump())
			}

			_, body := ofrepValue(t, rig, tt.flag, "bob")

			assert.JSONEq(t, tt.want, string(body))
			assert.Empty(t, store.held, "the second lookup was not sent")
			assert.Equal(t, "closed", rig.core.Status().Segments.Sets[setName].Lookups["audience"].Breaker)

			line := lines.find(t, "segment lookups are over the concurrency limit")
			require.NotNil(t, line, "the line goes to the logger of the relay")
			assert.Equal(t, "WARN", line["level"])
			assert.Equal(t, staleConnectionName, line["connection"])
			assert.Equal(t, "segments", line["component"])

			capped, _ := series(t, rig, "semaphore_segment_unknown_total", "reason", "concurrency_limit")
			assert.InDelta(t, 1, capped, 0)

			failed, _ := series(t, rig, "semaphore_segment_unknown_total", "reason", "store")
			assert.Zero(t, failed, "a refusal of the limit is no error of the store")
		})
	}
}
