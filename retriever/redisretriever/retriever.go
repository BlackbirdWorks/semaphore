package redisretriever

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

var (
	errRedisClientIsNot = errors.New("redis client is not initialized")
)

var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Retriever is the interface to fetch the flags from Redis.
type Retriever struct {
	// Options to connect to Redis
	Options *redis.Options
	client  *redis.Client
	// Prefix is the prefix of the keys in Redis, it is used to filter
	// the keys to retrieve in redis. If empty, no prefix is used.
	// Your flag names will be returned without the prefix.
	Prefix string
	status retriever.Status
	// generation increments on Shutdown so an in-flight Init cannot install a stale client or flip status back to ready.
	generation uint64
	// mu guards client, status, and generation: Shutdown can run while Init or Retrieve is in flight.
	mu sync.Mutex
}

// Init is initializing the retriever to start fetching the flags configuration.
func (r *Retriever) Init(ctx context.Context, _ *string) error {
	r.mu.Lock()
	gen := r.generation
	r.status = retriever.RetrieverNotReady
	r.mu.Unlock()

	client := redis.NewClient(r.Options)

	_, err := client.Ping(ctx).Result()
	if err != nil {
		// the client holds its connection pool: a client that is not kept is closed
		//nolint:errcheck // best-effort close during teardown or error rollback
		//nolint:errcheck // best-effort close of stale client after generation change
		_ = client.Close()

		r.mu.Lock()
		if r.generation == gen {
			r.status = retriever.RetrieverError
		}
		r.mu.Unlock()

		return fmt.Errorf("ping Redis: %w", err)
	}

	r.mu.Lock()
	if r.generation != gen {
		r.mu.Unlock()

		//nolint:errcheck // best-effort close of stale client after generation change
		_ = client.Close()

		return nil
	}

	previous := r.client
	r.client = client
	r.status = retriever.RetrieverReady
	r.mu.Unlock()

	if previous != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = previous.Close()
	}

	return nil
}

// Status is the function returning the internal state of the retriever.
func (r *Retriever) Status() retriever.Status {
	if r == nil {
		return retriever.RetrieverNotReady
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.status == "" {
		return retriever.RetrieverNotReady
	}

	return r.status
}

// Shutdown gracefully shutdown the provider and set the status as not ready.
func (r *Retriever) Shutdown(_ context.Context) error {
	if r == nil {
		return nil
	}

	r.mu.Lock()
	r.generation++
	client := r.client
	r.client = nil
	r.status = retriever.RetrieverNotReady
	r.mu.Unlock()

	if client == nil {
		return nil
	}

	err := client.Close()
	if err != nil && !errors.Is(err, redis.ErrClosed) {
		r.mu.Lock()
		r.status = retriever.RetrieverError
		r.mu.Unlock()

		return fmt.Errorf("close Redis client: %w", err)
	}

	return nil
}

// Retrieve is the function in charge of fetching the flag configuration.
//
// The keys are listed with SCAN, then read with one pipeline: one round trip whatever the number of flags.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.mu.Lock()
	client := r.client
	r.mu.Unlock()

	if client == nil {
		return nil, errRedisClientIsNot
	}

	var keys []string

	iter := client.Scan(ctx, 0, r.Prefix+"*", 0).Iterator()
	for key := range iter.Vals(ctx) {
		keys = append(keys, key)
	}

	err := iter.Err()
	if err != nil {
		return nil, fmt.Errorf("error iterating through Redis keys: %w", err)
	}

	flagsData, err := r.readFlags(ctx, client, keys)
	if err != nil {
		return nil, err
	}

	content, err := json.Marshal(flagsData, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("error marshalling flags data: %w", err)
	}

	return content, nil
}

// OutputFormat declares that this retriever always returns JSON-encoded data,
// so the manager can pick the JSON parser regardless of the global FileFormat.
func (*Retriever) OutputFormat() string {
	return "json"
}

// readFlags reads the values of the keys in one pipeline, one round trip for any number of keys, and returns the flag
// documents by name without the prefix. MGET would also do on a single node; a pipeline keeps the error of each key,
// so the error names the key that failed.
func (r *Retriever) readFlags(
	ctx context.Context, client *redis.Client, keys []string,
) (map[string]jsontext.Value, error) {
	flagsData := make(map[string]jsontext.Value, len(keys))
	if len(keys) == 0 {
		return flagsData, nil
	}

	pipe := client.Pipeline()
	gets := make([]*redis.StringCmd, len(keys))

	for i, key := range keys {
		gets[i] = pipe.Get(ctx, key)
	}

	// the error of Exec is the first error of a command: each one is read below, with the name of its key
	//nolint:errcheck // each pipelined command error is inspected individually below
	_, _ = pipe.Exec(ctx)

	for i, key := range keys {
		value, err := gets[i].Result()
		if err != nil {
			return nil, fmt.Errorf("error retrieving flag '%s': %w", key, err)
		}

		document, err := shared.FlagDocument([]byte(value), false)
		if err != nil {
			return nil, fmt.Errorf("error unmarshalling flag '%s': %w", key, err)
		}

		flagsData[strings.Replace(key, r.Prefix, "", 1)] = document
	}

	return flagsData, nil
}
