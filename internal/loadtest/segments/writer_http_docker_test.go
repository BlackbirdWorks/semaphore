//go:build docker

package segments_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

const (
	httpSegment    = "vip"
	httpFlag       = "vip-only"
	httpMember     = "alice"
	httpNonMember  = "mallory"
	httpSegmentDoc = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: vip, connection: " + connName + "}\n"
	httpFlags      = httpFlag + ":\n  variations: {member: member-answer, other: other-answer}\n" +
		"  targeting:\n    - {name: vip, query: 'targetingKey in segment(\"vip\")', variation: member}\n" +
		"  defaultRule: {name: default, variation: other}\n"
)

// segmentSide is one adapter pair: the store that the writer SDK writes to, and the connection line that the relay is
// built with for the same store.
type segmentSide struct {
	backend    segments.Store
	lookupEnv  func(string) (string, bool)
	connection string
}

// A flag whose rule names a segment is evaluated over HTTP (OFREP) by a relay that reads the segment from the store
// that the writer SDK wrote the members to: the member gets one variation, a non-member the other. One row for each
// adapter pair that the relay can be configured with.
func TestWriterToRelayOverHTTP(t *testing.T) {
	t.Parallel()

	tests := map[string]func(t *testing.T) *segmentSide{
		"valkey": func(t *testing.T) *segmentSide {
			t.Helper()

			srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			backend, err := valkeystore.New(client)
			require.NoError(t, err)

			return &segmentSide{
				backend:    backend,
				connection: `{type: valkey, addresses: ["` + srv.Addrs[0] + `"], forceSingleClient: true}`,
			}
		},
		"redis": func(t *testing.T) *segmentSide {
			t.Helper()

			srv := segmenttest.StartServer(t, segmenttest.RedisImage)
			client := redis.NewUniversalClient(srv.RedisOptions())

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = client.Close() })

			backend, err := redisstore.New(client)
			require.NoError(t, err)

			return &segmentSide{backend: backend, connection: `{type: redis, addresses: ["` + srv.Addrs[0] + `"]}`}
		},
		"dynamodb": func(t *testing.T) *segmentSide {
			t.Helper()

			srv := gopherstack.Connect(t)
			client, table := srv.CreateSegmentTable(t, "http")

			backend, err := dynamodbstore.New(client, table)
			require.NoError(t, err)

			env := map[string]string{"DDB_AK": gopherstack.AccessKey, "DDB_SK": gopherstack.SecretKey}

			return &segmentSide{
				backend: backend,
				connection: "{type: dynamodb, region: " + gopherstack.Region + ", endpoint: \"" + srv.Endpoint +
					"\", table: " + table + ", credentials: {type: static, accessKeyId: {fromEnv: DDB_AK}, " +
					"secretAccessKey: {fromEnv: DDB_SK}}}",
				lookupEnv: func(name string) (string, bool) {
					value, ok := env[name]

					return value, ok
				},
			}
		},
	}

	for name, build := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			side := build(t)

			writer, err := segments.New(side.backend, []segments.Definition{{Name: httpSegment}})
			require.NoError(t, err)

			_, err = writer.Set(t.Context(), httpSegment, []string{httpMember})
			require.NoError(t, err)

			r, err := relay.StartWithStore(
				&relay.Options{FlagsYAML: loadtest.FlagsYAML() + httpFlags, Listen: true},
				&relay.StoreOptions{
					SegmentsDoc: httpSegmentDoc,
					Connections: "  " + connName + ": " + side.connection + "\n",
					LookupEnv:   side.lookupEnv,
				})
			require.NoError(t, err)
			t.Cleanup(r.Close)

			// the first answers can come before the segment is loaded: wait for the member to be seen
			require.Eventually(t, func() bool {
				got, evalErr := evalOverHTTP(t.Context(), r.BaseURL, httpMember)

				return evalErr == nil && got == "member-answer"
			}, waitFor, tick, "the member is not served the member variation")

			got, err := evalOverHTTP(t.Context(), r.BaseURL, httpNonMember)
			require.NoError(t, err)
			assert.Equal(t, "other-answer", got, "a non-member")

			got, err = evalOverHTTP(t.Context(), r.BaseURL, httpMember)
			require.NoError(t, err)
			assert.Equal(t, "member-answer", got, "the member")
		})
	}
}

// evalOverHTTP evaluates the flag for a targeting key through the OFREP route of the relay and returns the value.
func evalOverHTTP(ctx context.Context, baseURL, key string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, clientBound)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/ofrep/v1/evaluate/flags/"+httpFlag,
		strings.NewReader(`{"context":{"targetingKey":"`+key+`"}}`))
	if err != nil {
		return "", fmt.Errorf("evaluate: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", relay.APIKey)

	resp, err := (&http.Client{Timeout: clientBound}).Do(req)
	if err != nil {
		return "", fmt.Errorf("evaluate: %w", err)
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("evaluate: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%w: status %d", errEval, resp.StatusCode)
	}

	var out struct {
		Value string `json:"value"`
	}

	err = json.Unmarshal(raw, &out, jsonkit.Lenient())
	if err != nil {
		return "", fmt.Errorf("unmarshal: %w", err)
	}

	return out.Value, nil
}
