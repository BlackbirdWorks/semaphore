//go:build docker

package redisretriever_test

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testcontainerredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/redisretriever"
)

const (
	flag1Json = "flag1.json"
	flag2Json = "flag2.json"
)

func Test_Redis_Retrieve(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     assert.ErrorAssertionFunc
		name        string
		prefix      string
		flagsToLoad []string
	}{
		{
			name:        "flags with prefix",
			flagsToLoad: []string{flag1Json, flag2Json},
			prefix:      goffPrefix,
			wantErr:     assert.NoError,
		},
		{
			name:        "flags without prefix",
			flagsToLoad: []string{flag1Json, flag2Json},
			prefix:      "",
			wantErr:     assert.NoError,
		},
		{
			name:        "flags with invalid json",
			flagsToLoad: []string{flag1Json, flag2Json, "invalid-json.json"},
			prefix:      "",
			wantErr:     assert.Error,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			options := startRedisAndAddData(t, tt.flagsToLoad, tt.prefix)

			ret := redisretriever.Retriever{
				Options: options,
				Prefix:  tt.prefix,
			}

			err := ret.Init(logctx.With(context.TODO(), slog.New(slog.DiscardHandler)), nil)
			require.NoError(t, err)

			defer func() {
				shutdownErr := ret.Shutdown(context.TODO())
				assert.NoError(t, shutdownErr)
			}()

			got, err := ret.Retrieve(context.Background())
			tt.wantErr(t, err)

			if err == nil {
				flagStr := "{"

				var flagStrSb69 strings.Builder

				for index, file := range tt.flagsToLoad {
					flagName, content := readFile(t, file)
					flagStrSb69.WriteString(`"` + flagName + `":` + string(content))

					if index < len(tt.flagsToLoad)-1 {
						flagStrSb69.WriteString(",")
					}
				}

				flagStr += flagStrSb69.String()
				flagStr += "}"
				assert.JSONEq(t, string(got), flagStr)
			}
		})
	}
}

// startRedisAndAddData starts a Redis container, terminated when the test ends, and seeds it with the flag files.
func startRedisAndAddData(t *testing.T, files []string, prefix string) *redis.Options {
	t.Helper()

	ctx := context.TODO()

	redisContainer, err := testcontainerredis.Run(
		ctx,
		"docker.io/redis:8",
		testcontainerredis.WithSnapshotting(10, 1),
		testcontainerredis.WithLogLevel(testcontainerredis.LogLevelVerbose),
		testcontainerredis.WithConfigFile(filepath.Join("testdata", "redis.conf")),
	)
	testcontainers.CleanupContainer(t, redisContainer)
	require.NoError(t, err)

	address, err := redisContainer.Endpoint(ctx, "")
	require.NoError(t, err)

	options := &redis.Options{
		Addr: address,
	}

	rdb := redis.NewClient(options)
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = rdb.Close() }()

	for _, file := range files {
		flagName, content := readFile(t, file)
		_, errAdd := rdb.Set(ctx, prefix+flagName, string(content), 0).Result()
		require.NoError(t, errAdd)
	}

	return options
}

func Test_Redis_Retrieve_ScanError(t *testing.T) {
	t.Parallel()

	options := startRedisAndAddData(t, []string{flag1Json}, "")

	ret := redisretriever.Retriever{Options: options}

	err := ret.Init(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), nil)
	require.NoError(t, err)

	defer func() {
		assert.NoError(t, ret.Shutdown(context.Background()))
	}()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = ret.Retrieve(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "error iterating through Redis keys")
}

func TestRedisStatus(t *testing.T) {
	t.Parallel()

	t.Run("should return NotReady for nil receiver", func(t *testing.T) {
		t.Parallel()

		var ret *redisretriever.Retriever
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("should return NotReady for uninitialized retriever", func(t *testing.T) {
		t.Parallel()

		ret := &redisretriever.Retriever{}
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})
}

func TestRedisShutdown(t *testing.T) {
	t.Parallel()

	options := startRedisAndAddData(t, []string{flag1Json}, "")

	t.Run("should close connection successfully", func(t *testing.T) {
		t.Parallel()

		ret := &redisretriever.Retriever{
			Options: options,
		}

		err := ret.Init(logctx.With(context.TODO(), slog.New(slog.DiscardHandler)), nil)
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverReady, ret.Status())

		err = ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("should succeed when called before init", func(t *testing.T) {
		t.Parallel()

		ret := &redisretriever.Retriever{
			Options: options,
		}

		err := ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("allow multiple calls idempotently", func(t *testing.T) {
		t.Parallel()

		ret := &redisretriever.Retriever{
			Options: options,
		}

		err := ret.Init(logctx.With(context.TODO(), slog.New(slog.DiscardHandler)), nil)
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverReady, ret.Status())

		// First shutdown
		err = ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())

		// Second shutdown should also succeed
		err = ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("should handle nil retriever gracefully", func(t *testing.T) {
		t.Parallel()

		var ret *redisretriever.Retriever

		err := ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("should handle nil client gracefully", func(t *testing.T) {
		t.Parallel()

		ret := &redisretriever.Retriever{
			Options: options,
		}

		err := ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("should handle shutdown when retriever is in error state", func(t *testing.T) {
		t.Parallel()

		// Create retriever with invalid options to force error state
		badOptions := &redis.Options{
			Addr: "invalid-address:6379",
		}
		ret := &redisretriever.Retriever{
			Options: badOptions,
		}

		// Init should fail and set error status
		err := ret.Init(logctx.With(context.TODO(), slog.New(slog.DiscardHandler)), nil)
		require.Error(t, err)
		assert.Equal(t, retriever.RetrieverError, ret.Status())

		// Shutdown should still work even in error state
		err = ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})

	t.Run("should verify status is set to not ready after shutdown", func(t *testing.T) {
		t.Parallel()

		ret := &redisretriever.Retriever{
			Options: options,
		}

		err := ret.Init(logctx.With(context.TODO(), slog.New(slog.DiscardHandler)), nil)
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverReady, ret.Status())

		err = ret.Shutdown(context.TODO())
		require.NoError(t, err)
		assert.Equal(t, retriever.RetrieverNotReady, ret.Status())
	})
}

func Test_Redis_OutputFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
	}{
		{
			name: "returns json format hint for manager parser selection",
			want: "json",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := redisretriever.Retriever{}
			assert.Equal(t, tt.want, r.OutputFormat())
		})
	}
}

func readFile(t *testing.T, file string) (string, []byte) {
	t.Helper()

	content, err := os.ReadFile(filepath.Join("testdata", file))
	require.NoError(t, err)

	flagName := file[:len(file)-5]

	return flagName, content
}
