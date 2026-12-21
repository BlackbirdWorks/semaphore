package valkeystore_test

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

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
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
	// replyReadOnly is a server error that valkey-go does not retry: the conformance transient fault. A LOADING reply is
	// retried until the deadline of the read, so whether the case ends in a server error or in a timeout depends on
	// which of the retry delay and the deadline comes first, and a loaded machine decides it.
	replyReadOnly = "-READONLY You can't write against a read only replica.\r\n"
)

// connBound is the dial and write bound of the test client. It only ends a hang: a test that asserts a timeout sets its
// own short bound. A loopback dial or write must never fail on it, even when the CI runner starves the process (a 1 s
// bound turned a refused command into "cannot be reached" there).
const connBound = 30 * time.Second

// backend arranges the keys of a stub for the conformance suites.
type backend struct{ stub *dialtest.Stub }

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store objectstore.ObjectStore, key, etag string) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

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

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	b.stub.HoldKey(key, func(ctx context.Context) { _ = hang.Block(ctx) })

	return hang, nil
}

func (b backend) HangBody(key string) (*storetest.Hang, error) {
	hang := storetest.NewHang()

	//nolint:errcheck // test checks concurrency or faults; return error not under test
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

// optionOn is the valkey-go option of the address with no retry of its own, so that every test sees one command for one
// call.
func optionOn(address string, mod func(*valkey.ClientOption)) valkey.ClientOption {
	return optionsOn([]string{address}, mod)
}

// optionsOn is the option of several addresses.
func optionsOn(addresses []string, mod func(*valkey.ClientOption)) valkey.ClientOption {
	opt := valkey.ClientOption{
		InitAddress: addresses, DisableRetry: true, DisableCache: true, ForceSingleClient: true,
		ConnWriteTimeout: connBound, Dialer: net.Dialer{Timeout: connBound},
	}
	if mod != nil {
		mod(&opt)
	}

	return opt
}

// storeOn builds a store on a client of the address; mod adjusts the option of the client, cfg the store.
func storeOn(
	t *testing.T, address string, mod func(*valkey.ClientOption), cfg func(*valkeystore.Config),
) *valkeystore.Store {
	t.Helper()

	return storeWith(t, []string{address}, mod, cfg)
}

// storeWith builds a store on a client of the addresses.
func storeWith(
	t *testing.T, addresses []string, mod func(*valkey.ClientOption), cfg func(*valkeystore.Config),
) *valkeystore.Store {
	t.Helper()

	opt := optionsOn(addresses, mod)
	conf := &valkeystore.Config{Dial: func() (valkey.Client, error) { return valkey.NewClient(opt) }}

	if cfg != nil {
		cfg(conf)
	}

	store, err := valkeystore.New(conf)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	return store
}

// slotsReply is the CLUSTER SLOTS answer of one primary at addr that holds the given ranges of slots.
func slotsReply(addr string, ranges [][2]int) string {
	//nolint:errcheck // test helper parses controlled fixture input
	host, port, _ := net.SplitHostPort(addr)

	var out strings.Builder

	fmt.Fprintf(&out, "*%d\r\n", len(ranges))

	for _, span := range ranges {
		fmt.Fprintf(&out, "*3\r\n:%d\r\n:%d\r\n", span[0], span[1])
		fmt.Fprintf(&out, "*3\r\n$%d\r\n%s\r\n:%s\r\n$4\r\nnode\r\n", len(host), host, port)
	}

	return out.String()
}
