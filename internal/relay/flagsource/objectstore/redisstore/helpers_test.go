package redisstore_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/redisstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// limit is the size limit of the reads of the tests.
const limit = 1 << 20

// The prefixes and keys that several tests use.
const (
	prefixGOFF = "goff:"
	prefixSets = "sets/"
	keyFlagsA  = "flags/a.yaml"
	keyFlagsB  = "flags/b.yaml"
	keyStar    = "a*b.yaml"
	keyQuery   = "a?c.yaml"
	keyBracket = "a[bc].yaml"
	keyMeta    = "*?[]x.yaml"
	keyCaret   = "^-x.yaml"
	keyUml     = "ü a/k.yaml"
	keyGJSON   = "g.json"
)

// The answers of a server that refuses, or cannot serve, a command.
const (
	replyNoPerm  = "-NOPERM this user has no permissions to run the 'get' command\r\n"
	replyLoading = "-LOADING Redis is loading the dataset in memory\r\n"
	// replyReadOnly is the conformance transient fault: a server error that is not a loading server, retryable.
	replyReadOnly = "-READONLY You can't write against a read only replica.\r\n"
)

// connBound is the dial and read bound of the test client. It only ends a hang: a test that asserts a timeout sets its
// own short bound. A loopback read must never fail on it, even when the CI runner starves the process: a 16 MiB value
// that a loaded runner reads in over a second turned a page into "cannot be reached" under a 1 s bound.
const connBound = 30 * time.Second

// clientOn is a go-redis client of the address with no retry of its own, so that every test sees one command for one
// call.
func clientOn(address string, mod func(*redis.UniversalOptions)) *redis.Client {
	opts := &redis.UniversalOptions{
		Addrs: []string{address}, ContextTimeoutEnabled: true, MaxRetries: -1, DisableIdentity: true,
		ReadTimeout: connBound, DialTimeout: connBound,
	}
	if mod != nil {
		mod(opts)
	}

	return redis.NewClient(opts.Simple())
}

// storeOn builds a store on a client of the address; mod adjusts the setting of the client, cfg the store.
func storeOn(
	t *testing.T, address string, mod func(*redis.UniversalOptions), cfg func(*redisstore.Config),
) *redisstore.Store {
	t.Helper()

	conf := &redisstore.Config{Client: clientOn(address, mod)}
	if cfg != nil {
		cfg(conf)
	}

	store, err := redisstore.New(conf)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	return store
}

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store objectstore.ObjectStore, key, etag string) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// backend arranges the keys of a stub for the conformance suites.
type backend struct{ stub *dialtest.Stub }

func (b backend) Put(key string, content []byte) error {
	b.stub.Put(key, string(content))

	return nil
}

func (b backend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b backend) Delete(key string) error {
	b.stub.Delete(key)

	return nil
}

func (b backend) Fail(key string, fault storetest.Fault) error {
	switch fault {
	case storetest.FaultDenied:
		b.stub.FailKey(key, replyNoPerm)
	case storetest.FaultTransient:
		b.stub.FailKey(key, replyReadOnly)
	case storetest.FaultNone:
		b.stub.FailKey(key, "")
	case storetest.FaultThrottled:
		return storetest.ErrUnsupported
	}

	return nil
}

func (b backend) Hang(key string) (*storetest.Hang, error) {
	hang := storetest.NewHang()

	b.stub.HoldKey(key, func(ctx context.Context) { _ = hang.Block(ctx) })

	return hang, nil
}

func (b backend) HangBody(key string) (*storetest.Hang, error) {
	hang := storetest.NewHang()

	b.stub.StallKey(key, func(ctx context.Context) { _ = hang.Block(ctx) })

	return hang, nil
}

func (backend) PutVersion(string, []byte) (string, error) { return "", storetest.ErrUnsupported }

// hashHex is the ETag of a value.
func hashHex(value string) string {
	sum := sha256.Sum256([]byte(value))

	return hex.EncodeToString(sum[:])
}

// errorAs returns the FetchError of an error.
func errorAs(err error) (*objectstore.FetchError, bool) {
	return errors.AsType[*objectstore.FetchError](err)
}

// lower is the commands with their names in lower case.
func lower(commands [][]string) [][]string {
	out := make([][]string, 0, len(commands))

	for _, args := range commands {
		out = append(out, append([]string{strings.ToLower(args[0])}, args[1:]...))
	}

	return out
}

// pad is a number of four digits.
func pad(i int) string { return fmt.Sprintf("%04d", i) }

// sorted is the strings in order.
func sorted(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)

	return out
}

// errListLoop is the cause of a listing that repeats its cursor.
func errListLoop() error { return storekit.ErrListLoop }

// slotsReply is the CLUSTER SLOTS answer of one primary at addr that holds the given ranges of slots.
func slotsReply(addr string, ranges [][2]int) string {
	host, port, _ := net.SplitHostPort(addr)

	var out strings.Builder

	fmt.Fprintf(&out, "*%d\r\n", len(ranges))

	for _, span := range ranges {
		fmt.Fprintf(&out, "*3\r\n:%d\r\n:%d\r\n", span[0], span[1])
		fmt.Fprintf(&out, "*3\r\n$%d\r\n%s\r\n:%s\r\n$4\r\nnode\r\n", len(host), host, port)
	}

	return out.String()
}
