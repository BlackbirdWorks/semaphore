package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/replycode"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// provesConnect is what the check of a connection that only reads, or only sends PING, shows.
const provesConnect = "connect"

// Check is the startup check of the connection of an exporter: one round trip through the client and the settings
// that the exporter itself flushes with. It proves what Proves says and nothing more: the write commands are proven by
// the first flush (see the line "the exporter delivered its first batch" and the failure lines).
type Check struct {
	// Run is the round trip. It honours its context; its error is read by [connectcheck.ClassOf].
	Run func(ctx context.Context) error
	// Connection and Kind are the name and the type of the connection, Endpoint its address (never a URL with
	// credentials).
	Connection string
	Kind       string
	Endpoint   string
	// Proves is what a pass shows: "connect" (reachable and logged in) or "connect,transactions" (and MULTI/DISCARD
	// allowed).
	Proves string
	// NotChecked says why the exporter has no check; Run is nil then, and the start says so in place of a result.
	NotChecked string
	// Bound is the longest the check may take; zero takes [connectcheck.DefaultBound].
	Bound time.Duration
	// pending is true from the time the targets are built until the check wrote its line: the failure lines of the
	// flushes stay quiet meanwhile, as the check still retries the same failure.
	pending atomic.Bool
}

// checkTargets turns the checks of the definitions into targets of [connectcheck.Run], in name order: the one of the
// connection of an exporter, then the one of its readConnection. An exporter with no check ([Check.NotChecked]) gives a
// target without one.
func checkTargets(defs []ExporterDef) []connectcheck.Target {
	var out []connectcheck.Target

	for i := range defs {
		for _, check := range []*Check{defs[i].Check, defs[i].ReadCheck} {
			if check == nil {
				continue
			}

			out = append(out, checkTarget(&defs[i], check))
		}
	}

	return out
}

func checkTarget(def *ExporterDef, check *Check) connectcheck.Target {
	return connectcheck.Target{
		Started: func() { check.pending.Store(true) },
		Settled: func() { check.pending.Store(false) },
		Name:    check.Connection, Kind: check.Kind, Endpoint: check.Endpoint, Check: check.Run, Bound: check.Bound,
		NotChecked: check.NotChecked,
		Attrs:      checkAttrs(def, check),
	}
}

func checkAttrs(def *ExporterDef, check *Check) []slog.Attr {
	attrs := []slog.Attr{
		slog.String("use", "exporter"),
		slog.String("exporter", def.Name),
		slog.String("exporterKind", def.Kind),
	}

	if check.Proves != "" {
		attrs = append(attrs, slog.String("checked", check.Proves))
	}

	return attrs
}

// CheckTargets returns the startup checks of the exporters that the last reload built, as targets of
// [connectcheck.Run].
func (r *Runtime) CheckTargets() []connectcheck.Target {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	return r.checks
}

// valkeyCheck is the check of a valkey exporter: it dials with the dialer of the exporter and sends MULTI and DISCARD,
// the two commands that every flush sends first and that the documented ACL of the exporter user grants. It changes no
// key. The client is its own and is closed.
func valkeyCheck(dial func() (valkey.Client, error)) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		client, err := dial()
		if errors.Is(err, dialkit.ErrCredentials) {
			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
		}

		if err != nil {
			return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOf(err), err))
		}

		defer client.Close()

		replies := client.DoMulti(ctx, client.B().Multi().Build(), client.B().Discard().Build())

		for i := range replies {
			replyErr := valkeyReplyClass(ctx, replies[i].Error())
			if replyErr != nil {
				return replyErr
			}
		}

		return nil
	}
}

// valkeyReadCheck is the check of the readConnection of a valkey usage exporter: it dials with the dialer of the reader
// and sends PING. The user of a reader needs no write command, and none for PING: a refused PING still shows that the
// store is reached and the login taken.
func valkeyReadCheck(dial func() (valkey.Client, error)) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		client, err := dial()
		if errors.Is(err, dialkit.ErrCredentials) {
			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
		}

		if err != nil {
			return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOf(err), err))
		}

		defer client.Close()

		return allowRefused(valkeyReplyClass(ctx, client.Do(ctx, client.B().Ping().Build()).Error()))
	}
}

// allowRefused is nil for a command that the ACL of the user refuses: the store answered a user that is logged in.
func allowRefused(err error) error {
	if connectcheck.ClassOf(err) == connectcheck.ClassPermission {
		return nil
	}

	return err
}

// redisReadCheck is [redisCheck] for the readConnection of a redis usage exporter, with the rule of [allowRefused].
func redisReadCheck(dial func() (redis.UniversalClient, error)) func(ctx context.Context) error {
	check := redisCheck(dial)

	return func(ctx context.Context) error { return allowRefused(check(ctx)) }
}

func valkeyReplyClass(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}

	if reply, ok := valkeyerr.Reply(err); ok {
		return fmt.Errorf(
			"connection check: %w",
			connectcheck.FailBecause(connectcheck.OfReplyCode(replycode.Of(reply.Error())), err),
		)
	}

	if ctx.Err() != nil {
		return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassTimeout))
	}

	return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.Classify(err), err))
}

// redisCheck is the check of a redis exporter: it dials with the dialer of the exporter and sends PING, which proves
// the connection and the login; the write commands are proven by the first flush.
func redisCheck(dial func() (redis.UniversalClient, error)) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		reader, err := newRedisReader(dial())
		if errors.Is(err, dialkit.ErrCredentials) {
			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassAuth))
		}

		if err != nil {
			return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.ClassOf(err), err))
		}

		defer reader.Close()

		res := reader.ping(ctx)

		switch {
		case res.err == nil:
			return nil
		case res.replied:
			return fmt.Errorf(
				"connection check: %w",
				connectcheck.FailBecause(connectcheck.OfReplyCode(replycode.Of(res.replyText)), res.err),
			)
		case ctx.Err() != nil:
			return fmt.Errorf("connection check: %w", connectcheck.Fail(connectcheck.ClassTimeout))
		}

		return fmt.Errorf("connection check: %w", connectcheck.FailBecause(connectcheck.Classify(res.err), res.err))
	}
}

// failureClass is the class of the error of a failed flush, for the log: the class the dial attached, the code word of
// a reply of the store, else the class of the standard library errors. It reads no text.
func failureClass(err error) connectcheck.Class {
	if errors.Is(err, dialkit.ErrCredentials) {
		return connectcheck.ClassAuth
	}

	return connectcheck.ClassOf(err)
}

// checkBound is the bound of a check: the connect timeout of the connection plus the default bound, the default when
// the connection sets none.
func checkBound(connect *bootstrap.Duration) time.Duration {
	if connect == nil {
		return 0
	}

	return time.Duration(*connect) + connectcheck.DefaultBound
}

func valkeyConnect(t *bootstrap.ValkeyTimeouts) *bootstrap.Duration {
	if t == nil {
		return nil
	}

	return t.Connect
}

func redisConnect(t *bootstrap.RedisTimeouts) *bootstrap.Duration {
	if t == nil {
		return nil
	}

	return t.Connect
}

// endpointOf is the address text of a connection: the sentinels when it has them, else its nodes.
func endpointOf(sentinel, nodes []string) string {
	if len(sentinel) > 0 {
		return connectcheck.Join(sentinel)
	}

	return connectcheck.Join(nodes)
}
