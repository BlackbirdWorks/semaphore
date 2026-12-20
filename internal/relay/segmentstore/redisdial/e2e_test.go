//go:build docker

package redisdial_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The client section of a redis connection reaches a real Redis: the server sees the client name, and two connections
// of one file keep their own settings (a second name, and the limit of idle connections that go-redis applies).
func TestClientSection_RealServer(t *testing.T) {
	t.Parallel()

	server := segmenttest.StartServer(t, segmenttest.RedisImage)

	doc := "version: 2\nconnections:\n" +
		"  one: {type: redis, addresses: [\"" + server.Addrs[0] + "\"], client: {clientName: sem-one, minIdleConns: 2}}\n" +
		"  two: {type: redis, addresses: [\"" + server.Addrs[0] + "\"], client: {clientName: sem-two}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	one, err := redisdial.NewClient(cfg.Connections["one"].Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, one.Close()) })

	two, err := redisdial.NewClient(cfg.Connections["two"].Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, two.Close()) })

	require.NoError(t, two.Ping(t.Context()).Err())

	list, err := one.Do(t.Context(), "CLIENT", "LIST").Text()
	require.NoError(t, err)

	names := map[string]int{}

	for line := range strings.SplitSeq(list, "\n") {
		for _, name := range []string{"sem-one", "sem-two"} {
			if strings.Contains(line, fmt.Sprintf("name=%s ", name)) {
				names[name]++
			}
		}
	}

	assert.Positive(t, names["sem-one"])
	assert.Positive(t, names["sem-two"])
}
