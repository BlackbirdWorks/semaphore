package corehttp_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	eventually = 8 * time.Second
	poll       = 25 * time.Millisecond

	// The types of the stores of the segment connections.
	kindValkey = "valkey"
	kindRedis  = "redis"

	// The clock of this package is frozen: no breaker (its cooldown is read from the clock) and cached answers that
	// never expire, so only the version key can change an answer.
	resolverSection = "segments:\n  resolver:\n    callTimeout: 1s\n    default: {breaker: {enabled: false}}\n"
)

var errNotOK = errors.New("the status is not 200")

func valkeyRigSets() []flagspec.FlagSet {
	return []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject, dynFlagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}
}

// tryEval is an evaluation that reports failures as errors, for the loops that wait.
func tryEval(rig *v2, flag, key string) (_ evalBody, err error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, rig.url+pathOFREPOne+flag,
		strings.NewReader(`{"context":{"targetingKey":"`+key+`"}}`))
	if err != nil {
		return evalBody{}, fmt.Errorf("request: %w", err)
	}

	req.Header.Set(xAPIKey, tenantKey)
	req.Header.Set(contentType, "application/json")

	resp, err := rig.client.Do(req)
	if err != nil {
		return evalBody{}, fmt.Errorf("evaluate: %w", err)
	}

	defer func() {
		closeErr := resp.Body.Close()
		if closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close: %w", closeErr))
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return evalBody{}, fmt.Errorf("read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return evalBody{}, fmt.Errorf("status %d: %s: %w", resp.StatusCode, body, errNotOK)
	}

	var got evalBody

	err = json.Unmarshal(body, &got, jsonkit.Lenient())
	if err != nil {
		return got, fmt.Errorf("unmarshal: %w", err)
	}

	return got, nil
}

func awaitEval(t *testing.T, rig *v2, key string, want func(evalBody) bool, msg string) evalBody {
	t.Helper()

	return awaitEvalWithin(t, rig, key, want, msg, eventually)
}

// awaitEvalWithin is awaitEval for a change that the relay sees at its next read of a store at an interval of its own:
// the wait must cover that interval, however slow the machine.
func awaitEvalWithin(
	t *testing.T,
	rig *v2,
	key string,
	want func(evalBody) bool,
	msg string,
	within time.Duration,
) evalBody {
	t.Helper()

	var last atomic.Pointer[evalBody]

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := tryEval(rig, "dyn-flag", key)
		if !assert.NoError(collect, err, msg) {
			return
		}

		last.Store(&got)
		assert.True(
			collect,
			want(got),
			"%s: last answer %+v, resolver %+v",
			msg,
			got,
			rig.core.Status().Segments.Resolver,
		)
	}, within, poll, msg)

	return *last.Load()
}

func isMember(b evalBody) bool {
	return b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == nil
}

func isStale(b evalBody) bool {
	return b.Value && b.Metadata[flagruntime.MetadataSegmentStatus] == "STALE"
}
